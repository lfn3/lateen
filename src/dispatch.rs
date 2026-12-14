use crate::{
    WireResponse,
    transport::{ErasedDispatcher, ServiceDispatcher, ServiceRequest},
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
/// hold one each. Use one directly to serve calls over a channel of your own:
/// hand each request's service name and payload to
/// [`answer`](Self::answer), and send back the [`WireResponse`] it returns.
///
/// # Example
///
/// ```rust
/// use rpc::{BoxFuture, Dispatchers, ServiceDispatcher, ServiceRequest, WireResponse, codec};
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
///     fn dispatch(&self, req: EchoRequest) -> BoxFuture<'_, EchoResponse> {
///         let EchoRequest::Echo(s) = req;
///         Box::pin(async move { EchoResponse::Echo(s) })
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

    /// Runs the request encoded in `payload` on `service`'s dispatcher and
    /// returns its encoded reply.
    ///
    /// Every failure is a [`WireResponse::ProtocolError`] for the caller: an
    /// unknown service, a payload that does not decode, a reply that cannot
    /// be encoded, or a panic in the dispatcher or its future.
    pub async fn answer(&self, service: &str, payload: &[u8]) -> WireResponse {
        let Some(dispatcher) = self.get(service) else {
            return WireResponse::ProtocolError(format!("unknown service: {service}"));
        };
        let panicked = |method: Option<&str>| {
            WireResponse::ProtocolError(match method {
                Some(method) => format!("handler panicked: {service}.{method}"),
                None => format!("decoding a request for {service} panicked"),
            })
        };

        // The dispatcher's future goes straight into `CatchUnwind`, not behind
        // an `.await` in this function: if it were awaited here, a panic in its
        // `poll` would drop it while unwinding, and a second panic from its
        // destructor would abort the process.
        match panic::catch_unwind(AssertUnwindSafe(|| dispatcher.dispatch(payload))) {
            Ok(Ok(call)) => CatchUnwind(Some(call.reply))
                .await
                .unwrap_or_else(|_panic| panicked(Some(call.method))),
            Ok(Err(refusal)) => refusal,
            // The request type's own `Deserialize`, or its `method`, panicked:
            // no handler has run.
            Err(_panic) => panicked(None),
        }
    }

    pub(crate) fn get(&self, service: &str) -> Option<&dyn ErasedDispatcher> {
        self.by_service.get(service).map(|d| &**d)
    }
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
