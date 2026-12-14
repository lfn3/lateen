use crate::{
    BoxFuture, CallError, WireResponse, codec,
    error::TransportError,
    frame::{RequestFrame, ResponseFrame},
};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// A call to one of a service's methods: usually an enum with one variant per
/// method, holding that method's argument.
///
/// `#[rpc]` generates one, `XxxRequest`, with its reply type `XxxResponse`.
///
/// # Writing one by hand
///
/// ```rust
/// use rpc::{BoxFuture, InMemoryTransport, ServiceDispatcher, ServiceRequest, Transport};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Serialize, Deserialize)]
/// enum GreeterRequest {
///     Greet(String),
/// }
///
/// #[derive(Serialize, Deserialize)]
/// enum GreeterResponse {
///     Greet(String),
/// }
///
/// impl ServiceRequest for GreeterRequest {
///     const SERVICE: &'static str = "Greeter";
///     type Response = GreeterResponse;
///
///     fn method(&self) -> &'static str {
///         match self {
///             Self::Greet(_) => "greet",
///         }
///     }
/// }
///
/// struct Greeter;
///
/// impl ServiceDispatcher for Greeter {
///     type Request = GreeterRequest;
///
///     fn dispatch(&self, req: GreeterRequest) -> BoxFuture<'_, GreeterResponse> {
///         Box::pin(async move {
///             match req {
///                 GreeterRequest::Greet(name) => GreeterResponse::Greet(format!("hello, {name}")),
///             }
///         })
///     }
/// }
///
/// # #[tokio::main]
/// # async fn main() {
/// let transport = InMemoryTransport::builder().register(Greeter).build();
/// let Ok(GreeterResponse::Greet(reply)) =
///     transport.call(GreeterRequest::Greet("ferris".into())).await
/// else {
///     panic!("the call failed");
/// };
/// assert_eq!(reply, "hello, ferris");
/// # }
/// ```
pub trait ServiceRequest: Serialize + DeserializeOwned + Send + 'static {
    /// The service's name on the wire.
    const SERVICE: &'static str;

    /// The service's reply to any of its requests.
    type Response: Serialize + DeserializeOwned + 'static;

    /// The name of the method this request calls, for messages and logs.
    fn method(&self) -> &'static str;
}

/// Sends a single RPC call and returns the service's reply.
///
/// Implementations are responsible for framing, routing, and (for TCP)
/// multiplexing concurrent in-flight requests.
pub trait Transport: Clone + Send + Sync + 'static {
    /// Sends `req` to its service and waits for the reply.
    ///
    /// The error is never `CallError::Service`: a handler's own error is part
    /// of the reply.
    fn call<R: ServiceRequest>(
        &self,
        req: R,
    ) -> impl Future<Output = Result<R::Response, CallError<!>>> + Send + '_;
}

/// Sends a call already encoded with [`codec::encode_request`] to the named
/// service and returns its reply, still encoded.
///
/// Every `EncodedTransport` is a [`Transport`]: its `call` encodes the
/// request, sends it with [`call_encoded`](Self::call_encoded) and decodes the
/// reply with [`codec::decode_reply`]. Implement this, rather than
/// `Transport`, to wrap a transport whose calls go over the wire, such as
/// [`MultiplexedTransport`](crate::MultiplexedTransport): a wrapper can then
/// send the same bytes more than once, which it cannot do with a request it
/// was given by value.
///
/// A call that fails with [`TransportError::ShuttingDown`], or is answered
/// with [`WireResponse::ShuttingDown`], was not run. Any other failure, such
/// as [`TransportError::ConnectionClosed`], may come after the server
/// received the call, so it may have run.
///
/// The crate docs' [Wrapping a transport](crate#wrapping-a-transport)
/// section has a wrapper that retries calls that did not run.
pub trait EncodedTransport: Clone + Send + Sync + 'static {
    /// Sends `payload` to `service` and waits for its reply.
    fn call_encoded(
        &self,
        service: &str,
        payload: Vec<u8>,
    ) -> impl Future<Output = Result<WireResponse, TransportError>> + Send;
}

impl<T: EncodedTransport> Transport for T {
    async fn call<R: ServiceRequest>(&self, req: R) -> Result<R::Response, CallError<!>> {
        let payload = codec::encode_request(&req)?;
        let wire = self.call_encoded(R::SERVICE, payload).await?;
        codec::decode_reply(wire)
    }
}

/// Serializes and sends a single [`RequestFrame`] over some underlying channel.
///
/// Implementations handle framing and I/O; the correlation/multiplexing layer
/// lives in [`MultiplexedTransport`](crate::mux::MultiplexedTransport).
pub trait RpcSink: Send + Sync + 'static {
    fn send(
        &self,
        frame: RequestFrame,
    ) -> impl Future<Output = Result<(), TransportError>> + Send + '_;

    /// Closes the sending side once the frames already sent have gone, so the
    /// server sees that no more requests are coming.
    ///
    /// [`MultiplexedTransport`](crate::mux::MultiplexedTransport) calls this
    /// at most once, when the server is shutting down, after its last `send`
    /// has returned. A sink that does nothing here keeps the connection open
    /// until the server gives up waiting.
    fn close(&self) {}
}

/// Receives and deserializes a single [`ResponseFrame`] from some underlying channel.
///
/// Only the driver of a
/// [`MultiplexedTransport`](crate::mux::MultiplexedTransport) calls this, one
/// call at a time, so no external synchronization is needed.
pub trait RpcSource: Send + 'static {
    fn recv(&mut self) -> impl Future<Output = Result<ResponseFrame, TransportError>> + Send + '_;
}

/// Answers the requests of one service.
///
/// `#[rpc]` generates one, `XxxDispatcher<H>`, which calls your handler `H`.
/// Register it with a [`Server`](crate::Server) or an
/// [`InMemoryTransport`](crate::InMemoryTransport). See [`ServiceRequest`] for
/// one written by hand.
pub trait ServiceDispatcher: Send + Sync + 'static {
    type Request: ServiceRequest;

    fn dispatch(&self, req: Self::Request) -> BoxFuture<'_, Response<Self::Request>>;
}

/// The reply type of request `R`.
pub type Response<R> = <R as ServiceRequest>::Response;

/// A dispatched call whose request has been decoded.
pub(crate) struct Call<'a> {
    pub method: &'static str,
    pub reply: BoxFuture<'a, WireResponse>,
}

/// A [`ServiceDispatcher`] that takes and returns encoded messages, so
/// dispatchers of different services can be stored together.
pub(crate) trait ErasedDispatcher: Send + Sync + 'static {
    /// Decodes `payload` as a request, or returns the reply saying it could
    /// not.
    fn dispatch(&self, payload: &[u8]) -> Result<Call<'_>, WireResponse>;
}

impl<D: ServiceDispatcher> ErasedDispatcher for D {
    fn dispatch(&self, payload: &[u8]) -> Result<Call<'_>, WireResponse> {
        let req: D::Request = codec::decode_whole(payload)
            .map_err(|e| WireResponse::ProtocolError(undecodable::<D::Request>(payload, e)))?;
        let method = req.method();
        let reply = Box::pin(EncodedReply {
            dispatcher: self,
            req: Some(req),
            running: None,
        });
        Ok(Call { method, reply })
    }
}

/// Says why `payload` is not a request of type `R`.
fn undecodable<R: ServiceRequest>(payload: &[u8], e: codec::Undecodable) -> String {
    let service = R::SERVICE;
    let e = match e {
        codec::Undecodable::Invalid(e) => e,
        codec::Undecodable::LeftOver(n) => {
            return format!("could not decode a request for {service}: {n} bytes left over");
        }
    };
    // Postcard drops serde's own messages, so an unknown method and bad
    // arguments fail alike. For an enum, the leading variant index tells them
    // apart.
    let (Some(variants), Ok((index, _))) = (
        codec::enum_variants::<R>(),
        postcard::take_from_bytes::<u32>(payload),
    ) else {
        return format!("could not decode a request for {service}: {e}");
    };
    match usize::try_from(index).ok().and_then(|i| variants.get(i)) {
        Some(name) => {
            format!("could not decode the arguments of {service} method #{index} ({name}): {e}")
        }
        None => format!(
            "{service} has no method #{index}; it has {}",
            variants.len()
        ),
    }
}

/// Dispatches a request on its first poll and encodes the reply.
//
// Not an `async` block: that would drop the dispatcher's future as soon as it
// finished, inside `poll`, so a panic from its destructor would lose the
// reply. Holding it until this is dropped lets the server catch that panic
// and keep the reply. Dispatching on the first poll means a panic in
// `dispatch` itself is caught the same way, with the method known.
struct EncodedReply<'a, D: ServiceDispatcher> {
    dispatcher: &'a D,
    req: Option<D::Request>,
    running: Option<BoxFuture<'a, Response<D::Request>>>,
}

// Nothing is pinned structurally: `req` is moved out, and the running future
// is already boxed.
impl<D: ServiceDispatcher> Unpin for EncodedReply<'_, D> {}

impl<D: ServiceDispatcher> Future for EncodedReply<'_, D> {
    type Output = WireResponse;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<WireResponse> {
        let this = self.get_mut();
        if let Some(req) = this.req.take() {
            this.running = Some(ServiceDispatcher::dispatch(this.dispatcher, req));
        }
        // Unset only if `dispatch` panicked on an earlier poll.
        let Some(running) = &mut this.running else {
            panic!("EncodedReply polled after its dispatch panicked");
        };
        running
            .as_mut()
            .poll(cx)
            .map(|resp| codec::encode_reply(&resp))
    }
}
