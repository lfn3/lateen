use crate::{
    BoxFuture, Format, WireResponse,
    transport::{CarryRequest, Decoded, ErasedDispatcher, ServiceDispatcher, ServiceRequest},
};
use std::{
    any::Any,
    collections::HashMap,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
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
/// use rpc_core::{Direct, Dispatchers, WireResponse, codec};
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
/// let GreeterResponse::Greet(reply) =
///     codec::decode_reply::<Direct, GreeterRequest>(method, reply).unwrap();
/// assert_eq!(reply, "hello, ferris");
/// # }
/// ```
pub struct Dispatchers<F: Format> {
    by_service: HashMap<String, Box<dyn ErasedDispatcher<F>>>,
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
        D::Request: CarryRequest<F>,
    {
        self.by_service
            .insert(D::Request::SERVICE.to_string(), Box::new(dispatcher));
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
        let (name, reply) = self.admit_catching(service, method, body).await;
        let service = service.to_string();
        async move {
            // A panicking handler must still produce a reply, or its caller
            // waits forever.
            CatchUnwind(Some(reply))
                .await
                .unwrap_or_else(|_panic| panicked(&service, name))
        }
    }

    /// Admits the request and runs it, returning its encoded reply:
    /// [`admit`](Self::admit) for a channel that handles one request at a
    /// time.
    pub async fn answer(&self, service: &str, method: u32, body: F::Body) -> WireResponse<F::Body> {
        self.admit(service, method, body).await.await
    }

    /// The names of the registered services.
    pub(crate) fn services(&self) -> impl Iterator<Item = &str> {
        self.by_service.keys().map(String::as_str)
    }

    pub(crate) fn get(&self, service: &str) -> Option<&dyn ErasedDispatcher<F>> {
        self.by_service.get(service).map(|d| &**d)
    }

    /// Routes one request to its service's dispatcher and admits it, turning
    /// a panic in the dispatcher or its admission into a protocol error.
    /// Returns the method, if the request decoded, and the future that runs
    /// it.
    async fn admit_catching(
        &self,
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
        let Some(dispatcher) = self.get(service) else {
            let unknown = WireResponse::ProtocolError(format!("unknown service: {service}"));
            return (None, now(unknown));
        };

        // The dispatcher's future goes straight into `CatchUnwind`, not behind
        // an `.await` in this function: if it were awaited here, a panic in its
        // `poll` would drop it while unwinding, and a second panic from its
        // destructor would abort the process.
        match panic::catch_unwind(AssertUnwindSafe(|| dispatcher.dispatch(method, body))) {
            Ok(Ok(Decoded { method, admit })) => match CatchUnwind(Some(admit)).await {
                Ok(reply) => (Some(method), reply),
                Err(_panic) => (Some(method), now(panicked(service, Some(method)))),
            },
            Ok(Err(refusal)) => (None, now(refusal)),
            // Decoding the argument panicked: no handler has run.
            Err(_panic) => (None, now(panicked(service, None))),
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
struct CatchUnwind<F>(Option<F>);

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
