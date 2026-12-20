use crate::{
    BoxFuture, CallError, Format, WireResponse, codec,
    error::TransportError,
    frame::{Batch, OutputItem, RequestItem},
};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// A call to one of a service's methods: usually an enum with one variant per
/// method, holding that method's argument.
///
/// `#[rpc]` generates one, `XxxRequest`, with its reply type `XxxResponse`,
/// and implements [`CarryRequest`] for it, which says how its argument and
/// reply are written in each format.
///
/// # Writing one by hand
///
/// ```rust
#[doc = include_str!("../tests/doc_support/greeter.rs")]
/// use rpc_core::{Direct, InMemoryTransport, Transport};
///
/// # #[tokio::main]
/// # async fn main() {
/// let transport = InMemoryTransport::<Direct>::builder().register(Greeter).build();
/// let Ok(GreeterResponse::Greet(reply)) =
///     transport.call(GreeterRequest::Greet("ferris".into())).await
/// else {
///     panic!("the call failed");
/// };
/// assert_eq!(reply, "hello, ferris");
/// # }
/// ```
pub trait ServiceRequest: Sized + Send + 'static {
    /// The service's name on the wire.
    const SERVICE: &'static str;

    /// The names of the service's methods. A method is sent as its index in
    /// this list.
    const METHODS: &'static [&'static str];

    /// The service's reply to any of its requests.
    type Response: 'static;

    /// The index in [`METHODS`](Self::METHODS) of the method this request
    /// calls.
    fn method_index(&self) -> u32;

    /// The name of the method this request calls, for messages and logs.
    fn method(&self) -> &'static str {
        method_name::<Self>(self.method_index())
    }
}

/// The name of method `index` of `R`, or `"?"` if it has none.
pub(crate) fn method_name<R: ServiceRequest>(index: u32) -> &'static str {
    usize::try_from(index)
        .ok()
        .and_then(|i| R::METHODS.get(i))
        .copied()
        .unwrap_or("?")
}

/// How a service's requests and replies are written in format `F`.
///
/// A frame carries one value: a request carries its method's argument, with
/// the method's index in the frame's header, and a reply carries the
/// handler's `Ok` value or its `Err`. The request and response enums are
/// never encoded whole.
///
/// `#[rpc]` implements this for every format that carries the service's
/// argument, result and error types (see [`Carry`](crate::Carry)). See [`ServiceRequest`]
/// for an implementation written by hand.
pub trait CarryRequest<F: Format>: ServiceRequest {
    /// Writes this request's argument. A method without one writes `()`.
    fn write_request(self) -> Result<F::Body, F::Error>;

    /// Reads the argument of method `method` from `body`.
    fn read_request(method: u32, body: F::Body) -> Result<Self, CarryError<F::Error>>;

    /// Writes the reply to method `method`: `Ok` holds the handler's `Ok`
    /// value, or the whole value of a method that cannot fail, and `Err`
    /// holds its error.
    #[allow(clippy::type_complexity)]
    fn write_reply(
        method: u32,
        reply: Self::Response,
    ) -> Result<Result<F::Body, F::Body>, CarryError<F::Error>>;

    /// Reads the reply to method `method`, as [`write_reply`](Self::write_reply)
    /// wrote it.
    fn read_reply(
        method: u32,
        reply: Result<F::Body, F::Body>,
    ) -> Result<Self::Response, CarryError<F::Error>>;
}

/// Why a [`CarryRequest`] could not write or read a message.
#[derive(Debug)]
#[non_exhaustive]
pub enum CarryError<E> {
    /// The service has no method with that index.
    UnknownMethod,
    /// The reply is not one the method gives: another method's, or an error
    /// from a method that cannot fail.
    WrongReply,
    /// The format could not write or read the value.
    Format(E),
}

/// Sends RPC calls, with or without a reply.
///
/// Implementations are responsible for framing, routing, and (for TCP)
/// multiplexing concurrent in-flight requests.
pub trait Transport: Clone + Send + Sync + 'static {
    /// How this transport writes messages. A service runs over it if its
    /// requests [`CarryRequest`] this format.
    type Format: Format;

    /// Sends `req` to its service and waits for the reply.
    ///
    /// The error is never `CallError::Service`: a handler's own error is part
    /// of the reply.
    fn call<R: CarryRequest<Self::Format>>(
        &self,
        req: R,
    ) -> impl Future<Output = Result<R::Response, CallError<!>>> + Send + '_;

    /// Sends `req` as a fire-and-forget request, which gets no reply. `Ok`
    /// means it was queued to be sent, not that it ran: the server drops one
    /// it cannot route. Waits while the transport's send queue is full.
    fn fire_and_forget<R: CarryRequest<Self::Format>>(
        &self,
        req: R,
    ) -> impl Future<Output = Result<(), TransportError>> + Send + '_;

    /// Waits until every request queued before it has been sent, failing if
    /// the connection failed or was dropped before they all were. A wrapping
    /// transport must forward this.
    fn flush(&self) -> impl Future<Output = Result<(), TransportError>> + Send + '_;
}

/// The body of a frame in format `F`: one encoded value.
pub type Body<F> = <F as Format>::Body;

/// Sends requests already encoded, each to a named service and method, with
/// replies still encoded.
///
/// Every `EncodedTransport` is a [`Transport`]: it encodes each request's
/// argument with [`codec::encode_request`] and sends it with
/// [`call_encoded`](Self::call_encoded) or
/// [`fire_and_forget_encoded`](Self::fire_and_forget_encoded), decoding a
/// call's reply with [`codec::decode_reply`]. Implement this, rather than
/// `Transport`, to wrap a transport whose requests go over the wire, such as
/// [`MultiplexedTransport`](crate::MultiplexedTransport): a wrapper can then
/// send the same body more than once, which it cannot do with a request it
/// was given by value.
///
/// A call that fails with [`TransportError::ShuttingDown`], or is answered
/// with [`WireResponse::ShuttingDown`], was not run. Any other failure, such
/// as [`TransportError::ConnectionClosed`], may come after the server
/// received the call, so it may have run.
///
/// The `rpc` crate docs' "Wrapping a transport" section has a wrapper that
/// retries calls that did not run.
pub trait EncodedTransport: Clone + Send + Sync + 'static {
    /// The format of the bodies this transport carries.
    type Format: Format;

    /// Sends `body` to method `method` of `service` and waits for its reply,
    /// as [`Transport::call`] does.
    fn call_encoded(
        &self,
        service: &str,
        method: u32,
        body: Body<Self::Format>,
    ) -> impl Future<Output = Result<WireResponse<Body<Self::Format>>, TransportError>> + Send;

    /// Sends `body` to method `method` of `service` as a fire-and-forget
    /// request, as [`Transport::fire_and_forget`] does.
    fn fire_and_forget_encoded(
        &self,
        service: &str,
        method: u32,
        body: Body<Self::Format>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send;

    /// Waits until every request queued before it has been sent, as
    /// [`Transport::flush`] does. A wrapping transport must forward this.
    fn flush_encoded(&self) -> impl Future<Output = Result<(), TransportError>> + Send;
}

impl<T: EncodedTransport> Transport for T {
    type Format = T::Format;

    async fn call<R: CarryRequest<Self::Format>>(
        &self,
        req: R,
    ) -> Result<R::Response, CallError<!>> {
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        let wire = self.call_encoded(R::SERVICE, method, body).await?;
        codec::decode_reply::<T::Format, R>(method, wire)
    }

    async fn fire_and_forget<R: CarryRequest<Self::Format>>(
        &self,
        req: R,
    ) -> Result<(), TransportError> {
        let method = req.method_index();
        let body = req
            .write_request()
            .map_err(|e| TransportError::Serialization(Box::new(e)))?;
        self.fire_and_forget_encoded(R::SERVICE, method, body).await
    }

    async fn flush(&self) -> Result<(), TransportError> {
        self.flush_encoded().await
    }
}

/// Sends [`Batch`]es of requests over some underlying channel.
///
/// Implementations handle framing and I/O; the correlation/multiplexing layer
/// lives in [`MultiplexedTransport`](crate::mux::MultiplexedTransport).
pub trait RpcSink: Send + Sync + 'static {
    /// The format of the bodies this sink sends.
    type Format: Format;

    /// Sends one batch. Returns once it is written, or at least once there is
    /// room for it, so a caller sending in a loop keeps to the connection's
    /// pace.
    fn send(
        &self,
        batch: Batch<RequestItem<Body<Self::Format>>>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send + '_;

    /// Waits until every batch sent before it has been written. A sink whose
    /// `send` returns once the batch is written needs nothing here.
    fn flush(&self) -> impl Future<Output = Result<(), TransportError>> + Send + '_ {
        std::future::ready(Ok(()))
    }

    /// Closes the sending side once the batches already sent have gone, so the
    /// server sees that no more requests are coming.
    ///
    /// [`MultiplexedTransport`](crate::mux::MultiplexedTransport) calls this
    /// at most once, when the server is shutting down, after its last `send`
    /// has returned. A sink that does nothing here keeps the connection open
    /// until the server gives up waiting.
    fn close(&self) {}
}

/// Receives [`Batch`]es of replies, events and control items from some
/// underlying channel.
///
/// Only the driver of a
/// [`MultiplexedTransport`](crate::mux::MultiplexedTransport) calls this, one
/// call at a time, so no external synchronization is needed.
///
/// For a batch that arrived whole but would not decode, return
/// [`TransportError::UndecodableResponse`] with the call ids that can still be
/// read: only those calls fail. Any other error ends the connection. To end
/// it because nothing has arrived for too long, return
/// [`TransportError::Unresponsive`], which the calls waiting are given.
pub trait RpcSource: Send + 'static {
    /// The format of the bodies this source receives.
    type Format: Format;

    fn recv(
        &mut self,
    ) -> impl Future<Output = Result<Batch<OutputItem<Body<Self::Format>>>, TransportError>> + Send + '_;
}

/// Answers the requests of one service.
///
/// `#[rpc]` generates one, `XxxDispatcher<H>`, which calls your handler `H`.
/// Register it with a server, such as the TCP `Server`, or with a
/// [`DirectTransport`](crate::DirectTransport) or an
/// [`InMemoryTransport`](crate::InMemoryTransport). See [`ServiceRequest`] for
/// one written by hand.
pub trait ServiceDispatcher: Send + Sync + 'static {
    type Request: ServiceRequest;

    /// Dispatches a request in two steps. The returned future *admits* it,
    /// and the [`Reply`] it yields runs it.
    ///
    /// A connection's requests to this service are admitted one at a time,
    /// in the order they were sent; their replies then run concurrently. A
    /// dispatcher that needs per-connection order, such as one that queues
    /// requests for a single worker, enqueues them while admitting. One that
    /// doesn't can return its `Reply` at once. While admission waits, later
    /// requests to this service on the connection wait too, but requests to
    /// other services don't, up to a limit.
    ///
    /// The server sends the reply to a call, and discards it for a
    /// fire-and-forget request.
    fn dispatch(&self, req: Self::Request) -> BoxFuture<'_, Reply<Self::Request>>;
}

/// The reply type of request `R`.
pub type Response<R> = <R as ServiceRequest>::Response;

/// Runs request `R` to completion, producing its reply.
pub type Reply<R> = BoxFuture<'static, Response<R>>;

/// A request that has been decoded, ready to admit.
pub(crate) struct Decoded<'a, B> {
    pub method: &'static str,
    /// Admits the request, yielding the future that runs it to its encoded
    /// reply.
    pub admit: BoxFuture<'a, BoxFuture<'static, WireResponse<B>>>,
}

/// A [`ServiceDispatcher`] that takes and returns encoded messages, so
/// dispatchers of different services can be stored together.
pub(crate) trait ErasedDispatcher<F: Format>: Send + Sync + 'static {
    /// Decodes `body` as the argument of method `method`, or returns the
    /// reply saying it could not.
    #[allow(clippy::type_complexity)]
    fn dispatch(
        &self,
        method: u32,
        body: F::Body,
    ) -> Result<Decoded<'_, F::Body>, WireResponse<F::Body>>;
}

impl<F: Format, D: ServiceDispatcher> ErasedDispatcher<F> for D
where
    D::Request: CarryRequest<F>,
{
    fn dispatch(
        &self,
        method: u32,
        body: F::Body,
    ) -> Result<Decoded<'_, F::Body>, WireResponse<F::Body>> {
        let req = codec::decode_request::<F, D::Request>(method, body)?;
        let admit = Box::pin(EncodedAdmit::<D, F> {
            dispatcher: self,
            method,
            req: Some(req),
            admitting: None,
            format: std::marker::PhantomData,
        });
        Ok(Decoded {
            method: method_name::<D::Request>(method),
            admit,
        })
    }
}

/// Dispatches a request on its first poll, yielding its reply, encoded.
//
// Not an `async` block: that would drop the dispatcher's future as soon as it
// finished, inside `poll`, so a panic from its destructor would lose the
// reply. Holding it until this is dropped lets the server catch that panic
// and keep the reply. Dispatching on the first poll means a panic in
// `dispatch` itself is caught the same way, with the method known.
struct EncodedAdmit<'a, D: ServiceDispatcher, F> {
    dispatcher: &'a D,
    method: u32,
    req: Option<D::Request>,
    admitting: Option<BoxFuture<'a, Reply<D::Request>>>,
    format: std::marker::PhantomData<fn() -> F>,
}

// Nothing is pinned structurally: `req` is moved out, and the admitting
// future is already boxed.
impl<D: ServiceDispatcher, F> Unpin for EncodedAdmit<'_, D, F> {}

impl<D: ServiceDispatcher, F: Format> Future for EncodedAdmit<'_, D, F>
where
    D::Request: CarryRequest<F>,
{
    type Output = BoxFuture<'static, WireResponse<F::Body>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(req) = this.req.take() {
            this.admitting = Some(ServiceDispatcher::dispatch(this.dispatcher, req));
        }
        // Unset only if `dispatch` panicked on an earlier poll.
        let Some(admitting) = &mut this.admitting else {
            panic!("EncodedAdmit polled after its dispatch panicked");
        };
        let method = this.method;
        admitting.as_mut().poll(cx).map(|reply| -> Self::Output {
            Box::pin(EncodedReply::<D::Request, F> {
                method,
                reply,
                format: std::marker::PhantomData,
            })
        })
    }
}

/// Runs a reply and encodes it.
// Not an `async` block, for the same reason as `EncodedAdmit`.
struct EncodedReply<R: ServiceRequest, F> {
    method: u32,
    reply: Reply<R>,
    format: std::marker::PhantomData<fn() -> F>,
}

impl<R: CarryRequest<F>, F: Format> Future for EncodedReply<R, F> {
    type Output = WireResponse<F::Body>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let method = this.method;
        this.reply
            .as_mut()
            .poll(cx)
            .map(|resp| codec::encode_reply::<F, R>(method, resp))
    }
}
