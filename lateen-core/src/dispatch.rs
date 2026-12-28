use crate::{
    BoxFuture, Format, Shutdownable, WireResponse,
    transport::{
        Dispatch, ErasedDispatcher, Progress, ReadRequest, RequestOf, ServiceDispatcher,
        ServiceRequest,
    },
};
use futures_util::FutureExt;
use std::{
    any::Any,
    collections::HashMap,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

/// Registered [`ServiceDispatcher`]s, answering requests encoded in format
/// `F` by service name.
///
/// The TCP `Server` and [`InMemoryTransport`](crate::InMemoryTransport) hold
/// one each. Use one directly to serve requests over a channel of your
/// own: pass each request's service name, method index and body to
/// [`admit`](Self::admit) or [`answer`](Self::answer), and send a call's
/// [`WireResponse`] back to its caller.
///
/// # Example
///
/// ```rust
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/greeter.rs"));
/// use lateen_core::{Direct, Dispatchers, EncodedReply, WireResponse, codec};
///
/// # #[tokio::main]
/// # async fn main() {
/// let dispatchers = Dispatchers::<Direct>::new().register(Greeter);
///
/// // What a server reads from its channel...
/// let req = GreeterRequest::Greet("ferris".into());
/// let method = req.method_index();
/// let body = codec::encode_request::<Direct, _>(req).unwrap();
/// // ...and what it sends back.
/// let reply: WireResponse<_> = dispatchers.answer("Greeter", method, body).await;
///
/// let mut reply = EncodedReply::<Direct>::from_wire(method, reply).unwrap();
/// let GreeterResponse::Greet(reply) = reply.read::<GreeterRequest>().unwrap();
/// assert_eq!(reply, "hello, ferris");
/// # }
/// ```
pub struct Dispatchers<F: Format> {
    // Shared, so a request being run can hold its dispatcher.
    by_service: HashMap<String, Arc<dyn ErasedDispatcher<F>>>,
}

// Clones share the dispatchers.
impl<F: Format> Clone for Dispatchers<F> {
    fn clone(&self) -> Self {
        Self {
            by_service: self.by_service.clone(),
        }
    }
}

/// Shuts down every registered service (see [`ServiceDispatcher::shutdown`]),
/// concurrently. One whose shutdown panics doesn't stop the others.
impl<F: Format> Shutdownable for Dispatchers<F> {
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        shut_down_all(self.by_service.values().cloned().collect())
    }
}

/// Shuts down each of `dispatchers`, concurrently, catching panics, and drops
/// each once its shutdown is done.
pub(crate) fn shut_down_all<F: Format>(
    dispatchers: Vec<Arc<dyn ErasedDispatcher<F>>>,
) -> impl Future<Output = ()> + Send + use<F> {
    let hooks: Vec<_> = dispatchers
        .into_iter()
        .map(|dispatcher| async move {
            // As in admitting, the future goes straight into `CatchUnwind`.
            if let Ok(hook) = panic::catch_unwind(AssertUnwindSafe(|| dispatcher.shutdown())) {
                let _ = CatchUnwind::new(hook).await;
            }
        })
        .collect();
    futures_util::future::join_all(hooks).map(drop)
}

impl<F: Format> Default for Dispatchers<F> {
    fn default() -> Self {
        Self {
            by_service: HashMap::new(),
        }
    }
}

impl<F: Format> Dispatchers<F> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `dispatcher`, replacing any already registered for its service.
    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self
    where
        for<'a> D::Request<'a>: ReadRequest<'a, F>,
    {
        self.by_service.insert(
            RequestOf::<'static, D>::SERVICE.to_string(),
            Arc::new(dispatcher),
        );
        self
    }

    /// Admits the request to method `method` of `service`, whose argument is
    /// encoded in `body`, and returns the future that runs it to its encoded
    /// reply.
    ///
    /// Dispatchers rely on a connection's requests to one service being
    /// admitted one at a time, in the order they were sent (see
    /// [`ServiceDispatcher::dispatch`]): await each admission before starting
    /// the next for that service. The returned futures can run concurrently.
    /// A fire-and-forget request runs the same way; drop its reply.
    ///
    /// Every failure is a [`WireResponse::ProtocolError`] for the caller: an
    /// unknown service or method, a body that does not decode, a reply that
    /// cannot be encoded, or a panic in the dispatcher or its futures.
    pub async fn admit(
        &self,
        service: &str,
        method: u32,
        body: F::Body,
    ) -> impl Future<Output = WireResponse<F::Body>> + Send + use<F> {
        admit(self.get(service).cloned(), service, method, body).await
    }

    /// Admits the request and runs it, returning its encoded reply:
    /// [`admit`](Self::admit) for a channel that handles one request at a
    /// time.
    pub async fn answer(&self, service: &str, method: u32, body: F::Body) -> WireResponse<F::Body> {
        self.admit(service, method, body).await.await
    }

    /// Each registered service's name and dispatcher.
    pub(crate) fn into_services(
        self,
    ) -> impl Iterator<Item = (String, Arc<dyn ErasedDispatcher<F>>)> {
        self.by_service.into_iter()
    }

    pub(crate) fn get(&self, service: &str) -> Option<&Arc<dyn ErasedDispatcher<F>>> {
        self.by_service.get(service)
    }
}

/// Admits a request to `dispatcher`, `service`'s if it has one, as
/// [`Dispatchers::admit`] does.
pub(crate) async fn admit<F: Format>(
    dispatcher: Option<Arc<dyn ErasedDispatcher<F>>>,
    service: &str,
    method: u32,
    body: F::Body,
) -> impl Future<Output = WireResponse<F::Body>> + Send + use<F> {
    let (name, reply) = admit_catching(dispatcher, service, method, body).await;
    let service = service.to_string();
    async move {
        // A panicking handler must still produce a reply, or its caller
        // waits forever.
        CatchUnwind(Some(reply))
            .await
            .unwrap_or_else(|_panic| panicked(&service, name))
    }
}

/// Admits one request to `dispatcher`, `service`'s if it has one, turning
/// a panic in reading the request, the dispatcher or its admission into a
/// protocol error. Returns the method, if the request was read, and the
/// future that runs it.
async fn admit_catching<F: Format>(
    dispatcher: Option<Arc<dyn ErasedDispatcher<F>>>,
    service: &str,
    method: u32,
    body: F::Body,
) -> (
    Option<&'static str>,
    BoxFuture<'static, WireResponse<F::Body>>,
) {
    let now = |response| -> BoxFuture<'static, WireResponse<F::Body>> {
        Box::pin(std::future::ready(response))
    };
    let Some(dispatcher) = dispatcher else {
        let unknown = WireResponse::ProtocolError(format!("unknown service: {service}"));
        return (None, now(unknown));
    };

    // The dispatcher's future goes straight into `CatchUnwind`, not behind
    // an `.await` in this function: if it were awaited here, a panic in its
    // `poll` would drop it while unwinding, and a second panic from its
    // destructor would abort the process.
    match panic::catch_unwind(AssertUnwindSafe(|| dispatcher.dispatch(method, body))) {
        Ok(Ok(Dispatch {
            method,
            progress,
            run,
        })) => match CatchUnwind(Some(Admit::new(run, Arc::clone(&progress)))).await {
            Ok(reply) => (Some(method), reply),
            // Reading the argument panicked: no handler has run.
            Err(_panic) if !progress.read() => (None, now(panicked(service, None))),
            Err(_panic) => (Some(method), now(panicked(service, Some(method)))),
        },
        Ok(Err(refusal)) => (None, now(refusal)),
        Err(_panic) => (None, now(panicked(service, None))),
    }
}

/// Runs a [`Dispatch`] until its request has been admitted, yielding the
/// future that runs the rest of it.
pub(crate) struct Admit<B> {
    run: Option<BoxFuture<'static, WireResponse<B>>>,
    progress: Arc<Progress>,
}

impl<B> Admit<B> {
    pub(crate) fn new(run: BoxFuture<'static, WireResponse<B>>, progress: Arc<Progress>) -> Self {
        Self {
            run: Some(run),
            progress,
        }
    }
}

impl<B: Send + 'static> Future for Admit<B> {
    type Output = BoxFuture<'static, WireResponse<B>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let Some(run) = &mut this.run else {
            panic!("Admit polled after completion");
        };
        match run.as_mut().poll(cx) {
            Poll::Ready(reply) => Poll::Ready(Box::pin(std::future::ready(reply))),
            // `run` pauses once on being admitted, before the reply first runs.
            Poll::Pending if this.progress.admitted() => match this.run.take() {
                Some(rest) => Poll::Ready(rest),
                None => Poll::Pending,
            },
            Poll::Pending => Poll::Pending,
        }
    }
}

fn panicked<B>(service: &str, method: Option<&str>) -> WireResponse<B> {
    WireResponse::ProtocolError(match method {
        Some(method) => format!("handler panicked: {service}.{method}"),
        None => format!("decoding a request for {service} panicked"),
    })
}

/// Polls a future, turning a panic during any poll into `Err` with the panic
/// payload, as `std::panic::catch_unwind` does for a closure.
///
/// Once the future finishes or panics, it is dropped inside `catch_unwind`
/// too, so a destructor that panics is caught rather than taking down the
/// task (or, during an unwind, the process). A finished future's output is
/// kept even if its destructor then panics.
///
/// The future is not polled again after it panics. Whatever state the panic
/// left behind (a handler's half-updated data, say) is not repaired, which is
/// what `AssertUnwindSafe` accepts.
pub(crate) struct CatchUnwind<F>(Option<F>);

impl<F> CatchUnwind<F> {
    pub(crate) fn new(future: F) -> Self {
        Self(Some(future))
    }
}

impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let slot = &mut self.get_mut().0;
        let Some(inner) = slot.as_mut() else {
            panic!("CatchUnwind polled after completion");
        };
        let output = match panic::catch_unwind(AssertUnwindSafe(|| Pin::new(inner).poll(cx))) {
            Ok(Poll::Pending) => return Poll::Pending,
            Ok(Poll::Ready(output)) => Ok(output),
            Err(payload) => Err(payload),
        };
        let finished = slot.take();
        // The panic hook has already reported a destructor's panic.
        let _ = panic::catch_unwind(AssertUnwindSafe(move || drop(finished)));
        Poll::Ready(output)
    }
}
