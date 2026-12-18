use crate::{
    BoxFuture, WireResponse,
    transport::{Decoded, ErasedDispatcher, ServiceDispatcher, ServiceRequest},
};
use std::{
    any::Any,
    collections::HashMap,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
    task::{Context, Poll},
};

/// Registered [`ServiceDispatcher`]s, answering encoded requests by service
/// name.
///
/// [`Server`](crate::Server) and [`InMemoryTransport`](crate::InMemoryTransport)
/// hold one each. Use one directly to serve requests over a channel of your
/// own: pass each request's service name and payload to
/// [`admit`](Self::admit) or [`answer`](Self::answer), and send a call's
/// [`WireResponse`] back to its caller.
///
/// # Example
///
/// ```rust
/// use rpc_core::{BoxFuture, Dispatchers, Reply, ServiceDispatcher, ServiceRequest, WireResponse, codec};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize)]
/// enum EchoRequest {
///     Echo(String),
/// }
///
/// #[derive(Serialize, Deserialize, Debug, PartialEq)]
/// enum EchoResponse {
///     Echo(String),
/// }
///
/// impl ServiceRequest for EchoRequest {
///     const SERVICE: &'static str = "Echo";
///     type Response = EchoResponse;
///
///     fn method(&self) -> &'static str {
///         "echo"
///     }
/// }
///
/// struct Echo;
///
/// impl ServiceDispatcher for Echo {
///     type Request = EchoRequest;
///
///     fn dispatch(&self, req: EchoRequest) -> BoxFuture<'_, Reply<EchoRequest>> {
///         let EchoRequest::Echo(s) = req;
///         let reply: Reply<EchoRequest> = Box::pin(async move { EchoResponse::Echo(s) });
///         Box::pin(std::future::ready(reply))
///     }
/// }
///
/// # #[tokio::main]
/// # async fn main() {
/// let dispatchers = Dispatchers::new().register(Echo);
///
/// // What a server reads from its channel...
/// let payload = codec::encode_request(&EchoRequest::Echo("hi".into())).unwrap();
/// // ...and what it sends back.
/// let reply: WireResponse = dispatchers.answer("Echo", &payload).await;
///
/// let reply: EchoResponse = codec::decode_reply(reply).unwrap();
/// assert_eq!(reply, EchoResponse::Echo("hi".into()));
/// # }
/// ```
#[derive(Default)]
pub struct Dispatchers {
    by_service: HashMap<String, Box<dyn ErasedDispatcher>>,
}

impl Dispatchers {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `dispatcher`, replacing any already registered for its service.
    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self {
        self.by_service
            .insert(D::Request::SERVICE.to_string(), Box::new(dispatcher));
        self
    }

    /// Admits the request encoded in `payload` to `service`'s dispatcher, and
    /// returns the future that runs it to its encoded reply.
    ///
    /// Dispatchers rely on a connection's requests to one service being
    /// admitted one at a time, in the order they were sent (see
    /// [`ServiceDispatcher::dispatch`]): await each admission before starting
    /// the next for that service. The returned futures can run concurrently.
    /// A fire-and-forget request runs the same way; drop its reply.
    ///
    /// Every failure is a [`WireResponse::ProtocolError`] for the caller: an
    /// unknown service, a payload that does not decode, a reply that cannot
    /// be encoded, or a panic in the dispatcher or its futures.
    pub async fn admit(
        &self,
        service: &str,
        payload: &[u8],
    ) -> impl Future<Output = WireResponse> + Send + use<> {
        let (method, reply) = self.admit_catching(service, payload).await;
        let service = service.to_string();
        async move {
            // A panicking handler must still produce a reply, or its caller
            // waits forever.
            CatchUnwind(Some(reply))
                .await
                .unwrap_or_else(|_panic| panicked(&service, method))
        }
    }

    /// Admits the request encoded in `payload` and runs it, returning its
    /// encoded reply: [`admit`](Self::admit) for a channel that handles one
    /// request at a time.
    pub async fn answer(&self, service: &str, payload: &[u8]) -> WireResponse {
        self.admit(service, payload).await.await
    }

    pub(crate) fn get(&self, service: &str) -> Option<&dyn ErasedDispatcher> {
        self.by_service.get(service).map(|d| &**d)
    }

    /// Routes one request to its service's dispatcher and admits it, turning
    /// a panic in the dispatcher or its admission into a protocol error.
    /// Returns the method, if the request decoded, and the future that runs
    /// it.
    async fn admit_catching(
        &self,
        service: &str,
        payload: &[u8],
    ) -> (Option<&'static str>, BoxFuture<'static, WireResponse>) {
        let now = |response| -> BoxFuture<'static, WireResponse> {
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
        match panic::catch_unwind(AssertUnwindSafe(|| dispatcher.dispatch(payload))) {
            Ok(Ok(Decoded { method, admit })) => match CatchUnwind(Some(admit)).await {
                Ok(reply) => (Some(method), reply),
                Err(_panic) => (Some(method), now(panicked(service, Some(method)))),
            },
            Ok(Err(refusal)) => (None, now(refusal)),
            // The request type's own `Deserialize`, or its `method`, panicked:
            // no handler has run.
            Err(_panic) => (None, now(panicked(service, None))),
        }
    }
}

fn panicked(service: &str, method: Option<&str>) -> WireResponse {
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
