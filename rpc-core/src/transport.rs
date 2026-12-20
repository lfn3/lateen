use crate::{
    BoxFuture, CallError, CancelOn, Carry, CarryFrom, Format, Shutdown, WireResponse, codec,
    dispatch::CatchUnwind,
    error::TransportError,
    frame::{Batch, OutputItem, RequestItem},
};
use std::{
    convert::Infallible,
    future::Future,
    marker::PhantomData,
    panic,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    task::Poll,
};

/// One method of a service: where it is sent, what it takes and what it
/// returns. Each method has a type of its own that implements this and is
/// never made: `#[rpc]` generates them in a module named after the trait,
/// such as `greeter::Greet` for the `greet` method of `Greeter`.
///
/// A [`Call`](crate::Call), and a [`Transport`] call, is to one method, so
/// its argument and reply are that method's. On the server, a request carries
/// a [`ReplyTo`] for its method, the only way to make its reply.
pub trait Method: 'static {
    /// The name of the method's service on the wire.
    const SERVICE: &'static str;

    /// The method's name, for messages and logs.
    const NAME: &'static str;

    /// The method's index in its service's
    /// [`METHODS`](ServiceRequest::METHODS): what is sent to call it.
    const INDEX: u32;

    /// The argument, which may borrow for `'a`. A method without one takes
    /// `()`.
    type Arg<'a>: Send;

    /// What the handler returns: [`CanFail`] or [`CannotFail`].
    type Returns: Returns;

    /// The replies of the method's service, which its dispatcher returns.
    type Response;

    /// The reply to this method, as one of its service's replies.
    fn wrap(reply: Outcome<Self>) -> Self::Response;
}

/// What a method's handler returns: `Ok` on success, `Err` on failure.
///
/// Implemented by [`CanFail`] and [`CannotFail`], which say whether the
/// handler's error is sent.
pub trait Returns {
    /// The handler's value on success.
    type Ok;
    /// The handler's error: `!` for a method that cannot fail.
    type Err;
}

/// [`Method::Returns`] for a method whose handler returns `Result<T, E>`.
/// The reply is `T` or `E`.
pub struct CanFail<T, E>(Infallible, PhantomData<fn() -> (T, E)>);

/// [`Method::Returns`] for a method whose handler cannot fail. The reply is
/// always `T`, and an error in its place is a protocol error.
pub struct CannotFail<T>(Infallible, PhantomData<fn() -> T>);

impl<T, E> Returns for CanFail<T, E> {
    type Ok = T;
    type Err = E;
}

impl<T> Returns for CannotFail<T> {
    type Ok = T;
    type Err = !;
}

/// The value of method `M`'s handler: its `Ok` or its `Err`.
pub type Outcome<M> = Result<OkOf<M>, ErrOf<M>>;

/// What a successful call to method `M` returns.
pub type OkOf<M> = <<M as Method>::Returns as Returns>::Ok;

/// The error of method `M`'s handler, which a call returns as
/// [`CallError::Service`]: `!` if it cannot fail.
pub type ErrOf<M> = <<M as Method>::Returns as Returns>::Err;

/// How format `F` writes and reads a reply of shape `Self`.
///
/// A frame carries one value: `Ok` holds the handler's `Ok` value, and `Err`
/// its error.
pub trait CarryReturns<F: Format>: Returns {
    /// Writes `reply` as a reply body.
    #[allow(clippy::type_complexity)]
    fn write(reply: Result<Self::Ok, Self::Err>) -> Result<Result<F::Body, F::Body>, F::Error>;

    /// Reads a reply body, as [`write`](Self::write) wrote it.
    #[allow(clippy::type_complexity)]
    fn read(
        reply: Result<F::Body, F::Body>,
    ) -> Result<Result<Self::Ok, Self::Err>, CarryError<F::Error>>;
}

impl<F: Format, T: Carry<F>, E: Carry<F>> CarryReturns<F> for CanFail<T, E> {
    fn write(reply: Result<T, E>) -> Result<Result<F::Body, F::Body>, F::Error> {
        match reply {
            Ok(value) => F::encode(value).map(Ok),
            Err(error) => F::encode(error).map(Err),
        }
    }

    fn read(reply: Result<F::Body, F::Body>) -> Result<Result<T, E>, CarryError<F::Error>> {
        match reply {
            Ok(body) => F::decode(body).map(Ok),
            Err(body) => F::decode(body).map(Err),
        }
        .map_err(CarryError::Format)
    }
}

impl<F: Format, T: Carry<F>> CarryReturns<F> for CannotFail<T> {
    fn write(reply: Result<T, !>) -> Result<Result<F::Body, F::Body>, F::Error> {
        let Ok(value) = reply;
        F::encode(value).map(Ok)
    }

    fn read(reply: Result<F::Body, F::Body>) -> Result<Result<T, !>, CarryError<F::Error>> {
        match reply {
            Ok(body) => F::decode(body).map(Ok).map_err(CarryError::Format),
            Err(_) => Err(CarryError::WrongReply),
        }
    }
}

/// A method whose replies format `F` carries: every [`Method`] whose
/// [`Returns`] is [`CarryReturns<F>`](CarryReturns).
pub trait CarryReply<F: Format>: Method {
    /// Writes the handler's value as a reply body.
    #[allow(clippy::type_complexity)]
    fn write_reply(reply: Outcome<Self>) -> Result<Result<F::Body, F::Body>, F::Error>;

    /// Reads a reply body, as [`write_reply`](Self::write_reply) wrote it.
    fn read_reply(reply: Result<F::Body, F::Body>) -> Result<Outcome<Self>, CarryError<F::Error>>;
}

impl<F: Format, M: Method<Returns: CarryReturns<F>>> CarryReply<F> for M {
    fn write_reply(reply: Outcome<Self>) -> Result<Result<F::Body, F::Body>, F::Error> {
        <M::Returns as CarryReturns<F>>::write(reply)
    }

    fn read_reply(reply: Result<F::Body, F::Body>) -> Result<Outcome<Self>, CarryError<F::Error>> {
        <M::Returns as CarryReturns<F>>::read(reply)
    }
}

/// A method whose arguments and replies format `F` carries: what a client
/// needs to call it. Every [`CarryReply<F>`] whose argument is
/// [`CarryFrom<'a, F>`](CarryFrom) for every `'a` is one.
// Not generic over the argument's lifetime: futures holding a bound on one
// trip rust-lang/rust#100013 when checked for `Send`.
pub trait CarryMethod<F: Format>: CarryReply<F> {
    /// Writes the argument as a request body.
    fn write_arg(arg: Self::Arg<'_>) -> Result<F::Body, F::Error>;
}

impl<F: Format, M: CarryReply<F>> CarryMethod<F> for M
where
    for<'a> M::Arg<'a>: CarryFrom<'a, F>,
{
    fn write_arg(arg: Self::Arg<'_>) -> Result<F::Body, F::Error> {
        F::encode(arg)
    }
}

/// The right to reply to one request to method `M`. A request read on the
/// server carries one, and [`send`](Self::send) is the only way to make a
/// [`Replied`], so a dispatcher cannot answer with another method's reply.
///
/// [`codec::read_call`] makes one, with the request's argument.
#[must_use = "a request is answered by sending its reply"]
pub struct ReplyTo<M>(PhantomData<fn() -> M>);

impl<M: Method> ReplyTo<M> {
    // Crate-private: only reading a request to `M` makes one.
    pub(crate) fn new() -> Self {
        Self(PhantomData)
    }

    /// The reply holding the handler's value.
    pub fn send(self, reply: Outcome<M>) -> Replied<M::Response> {
        Replied(M::wrap(reply))
    }
}

impl<M> std::fmt::Debug for ReplyTo<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplyTo")
    }
}

/// A dispatcher's reply to a request: one of its service's replies `Resp`,
/// made by the request's [`ReplyTo`].
pub struct Replied<Resp>(Resp);

impl<Resp> Replied<Resp> {
    /// The reply it holds.
    pub fn into_inner(self) -> Resp {
        self.0
    }
}

/// The requests a service's server reads: usually an enum with one variant
/// per method, holding that method's argument and its [`ReplyTo`].
///
/// `#[rpc]` generates one, `XxxRequest`, with its reply type `XxxResponse`
/// and a [`Method`] per method, and implements [`WriteReply`] and
/// [`ReadRequest`] for it. A client calls one method at a time, with
/// [`Transport::call`] or a [`Call`](crate::Call), and never makes one.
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
/// let reply = transport.call::<Greet>("ferris".into()).await.unwrap();
/// assert_eq!(reply, "hello, ferris");
/// # }
/// ```
pub trait ServiceRequest: Sized + Send {
    /// The service's name on the wire.
    const SERVICE: &'static str;

    /// The names of the service's methods. A method is sent as its index in
    /// this list, its [`Method::INDEX`].
    const METHODS: &'static [&'static str];

    /// The service's replies: usually an enum with one variant per method,
    /// holding its [`Outcome`].
    type Response: 'static;
}

/// The name of method `index` of `R`, or `"?"` if it has none.
pub(crate) fn method_name<R: ServiceRequest>(index: u32) -> &'static str {
    usize::try_from(index)
        .ok()
        .and_then(|i| R::METHODS.get(i))
        .copied()
        .unwrap_or("?")
}

/// How a service's replies are written in format `F`.
///
/// A frame carries one value: a reply carries the handler's `Ok` value or
/// its `Err`, as its method's [`CarryReply::write_reply`] writes it. The
/// response enum is never encoded whole.
///
/// `#[rpc]` implements this for every format that carries the service's
/// argument, result and error types (see [`CarryFrom`]), along with
/// [`ReadRequest`]. See [`ServiceRequest`] for an implementation written by
/// hand.
pub trait WriteReply<F: Format>: ServiceRequest {
    /// Writes `reply`: `Ok` holds the handler's `Ok` value, and `Err` its
    /// error.
    #[allow(clippy::type_complexity)]
    fn write_reply(reply: Self::Response) -> Result<Result<F::Body, F::Body>, F::Error>;
}

/// How a service's requests are read from messages in format `F` borrowed
/// for `'a`, so that an argument such as `Order<'a>` can borrow from the
/// frame it arrived in.
///
/// A request that borrows nothing implements this for every `'a`.
pub trait ReadRequest<'a, F: Format>: WriteReply<F> {
    /// Reads the request to method `method` from `msg`, with
    /// [`codec::read_call`] for that method.
    fn read_request(method: u32, msg: F::Incoming<'a>) -> Result<Self, CarryError<F::Error>>;
}

/// Why a reply or request could not be written or read.
#[derive(Debug)]
#[non_exhaustive]
pub enum CarryError<E> {
    /// The service has no method with that index.
    UnknownMethod,
    /// The reply is not one the method gives: an error from a method that
    /// cannot fail.
    WrongReply,
    /// The format could not write or read the value.
    Format(E),
}

/// Sends RPC calls, with or without a reply.
///
/// Implementations are responsible for framing, routing, and (for TCP)
/// multiplexing concurrent in-flight requests.
pub trait Transport: Clone + Send + Sync + 'static {
    /// How this transport writes messages. A method can be called over it if
    /// it is a [`CarryMethod`] of this format.
    type Format: Format;

    /// Calls method `M` with `arg` and waits for the reply. The handler's
    /// error is [`CallError::Service`].
    fn call<'a, M: CarryMethod<Self::Format>>(
        &self,
        arg: M::Arg<'a>,
    ) -> impl Future<Output = Result<OkOf<M>, CallError<ErrOf<M>>>> + Send;

    /// Sends a request to method `M` with `arg` as a fire-and-forget request,
    /// which gets no reply. `Ok` means it was queued to be sent, not that it
    /// ran: the server drops one it cannot route. Waits while the transport's
    /// send queue is full.
    fn fire_and_forget<'a, M: CarryMethod<Self::Format>>(
        &self,
        arg: M::Arg<'a>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send;

    /// Waits until every request queued before it has been sent, failing if
    /// the connection failed or was dropped before they all were. A wrapping
    /// transport must forward this.
    fn flush(&self) -> impl Future<Output = Result<(), TransportError>> + Send + '_;

    /// This transport, with every request through it stopped when `shutdown`
    /// is triggered (see [`CancelOn`]).
    fn cancel_on(self, shutdown: Shutdown) -> CancelOn<Self>
    where
        Self: Sized,
    {
        CancelOn::new(self, shutdown)
    }
}

/// The body of a frame in format `F`: one encoded value.
pub type Body<F> = <F as Format>::Body;

/// Sends requests already encoded, each to a named service and method, with
/// replies still encoded.
///
/// Every `EncodedTransport` is a [`Transport`]: it encodes each call's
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

    async fn call<'a, M: CarryMethod<Self::Format>>(
        &self,
        arg: M::Arg<'a>,
    ) -> Result<OkOf<M>, CallError<ErrOf<M>>> {
        let body = codec::encode_request::<T::Format, M>(arg)?;
        let wire = self.call_encoded(M::SERVICE, M::INDEX, body).await?;
        codec::decode_reply::<T::Format, M>(wire)
    }

    async fn fire_and_forget<'a, M: CarryMethod<Self::Format>>(
        &self,
        arg: M::Arg<'a>,
    ) -> Result<(), TransportError> {
        let body = M::write_arg(arg).map_err(|e| TransportError::Serialization(Box::new(e)))?;
        self.fire_and_forget_encoded(M::SERVICE, M::INDEX, body)
            .await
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
    /// The requests it answers. They may borrow, for `'a`, from the frame
    /// they were read from; one that borrows nothing is the same type for
    /// every `'a`: `type Request<'a> = GreeterRequest;`. Each carries the
    /// [`ReplyTo`] that makes its reply.
    type Request<'a>: ServiceRequest;

    /// Dispatches a request in two steps. The returned future *admits* it,
    /// and the [`Reply`] it yields runs it. Both may borrow the request until
    /// the reply completes.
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
    fn dispatch<'a>(
        &'a self,
        req: Self::Request<'a>,
    ) -> BoxFuture<'a, Reply<'a, Self::Request<'a>>>;
}

/// The reply type of request `R`.
pub type Response<R> = <R as ServiceRequest>::Response;

/// Runs request `R` to completion, producing its reply, which the request's
/// [`ReplyTo`] made. It may borrow for `'a`, as the request may.
pub type Reply<'a, R> = BoxFuture<'a, Replied<Response<R>>>;

/// The request of dispatcher `D` that borrows for `'a`.
pub(crate) type RequestOf<'a, D> = <D as ServiceDispatcher>::Request<'a>;

/// A request routed to its dispatcher, not yet read.
pub(crate) struct Dispatch<B> {
    /// The name of the method it calls.
    pub method: &'static str,
    /// How far `run` has got.
    pub progress: Arc<Progress>,
    /// Reads the request, admits it and runs it, to its encoded reply.
    pub run: BoxFuture<'static, WireResponse<B>>,
}

/// How far a [`Dispatch`] has run: reading its request, admitting it, or
/// running it once admitted.
#[derive(Default)]
pub(crate) struct Progress(AtomicU8);

impl Progress {
    const ADMITTING: u8 = 1;
    const ADMITTED: u8 = 2;

    fn set(&self, stage: u8) {
        // Read by whoever polls the dispatch, after a poll returns.
        self.0.store(stage, Ordering::Relaxed);
    }

    /// Whether the request has been read.
    pub fn read(&self) -> bool {
        self.0.load(Ordering::Relaxed) >= Self::ADMITTING
    }

    /// Whether the request has been admitted.
    pub fn admitted(&self) -> bool {
        self.0.load(Ordering::Relaxed) == Self::ADMITTED
    }
}

/// A [`ServiceDispatcher`] that takes and returns encoded messages, so
/// dispatchers of different services can be stored together.
pub(crate) trait ErasedDispatcher<F: Format>: Send + Sync + 'static {
    /// Routes the request to method `method`, whose argument is encoded in
    /// `body`, or returns the reply saying the service has no such method.
    #[allow(clippy::type_complexity)]
    fn dispatch(
        self: Arc<Self>,
        method: u32,
        body: F::Body,
    ) -> Result<Dispatch<F::Body>, WireResponse<F::Body>>;
}

impl<F: Format, D: ServiceDispatcher> ErasedDispatcher<F> for D
where
    for<'a> RequestOf<'a, D>: ReadRequest<'a, F>,
{
    fn dispatch(
        self: Arc<Self>,
        method: u32,
        body: F::Body,
    ) -> Result<Dispatch<F::Body>, WireResponse<F::Body>> {
        let name = codec::check_method::<RequestOf<'static, D>, _>(method)?;
        let progress = Arc::new(Progress::default());
        let run = Box::pin(run::<F, D>(self, method, body, Arc::clone(&progress)));
        Ok(Dispatch {
            method: name,
            progress,
            run,
        })
    }
}

/// Reads a request from `body`, admits it and runs it, and encodes its
/// reply.
// One future, so that the request, and the dispatcher's futures that borrow
// it, can borrow `body` and `scratch`. The dispatcher's futures are polled
// and dropped inside `catch_unwind` (see `caught`).
async fn run<F: Format, D: ServiceDispatcher>(
    dispatcher: Arc<D>,
    method: u32,
    mut body: F::Body,
    progress: Arc<Progress>,
) -> WireResponse<F::Body>
where
    for<'a> RequestOf<'a, D>: ReadRequest<'a, F>,
{
    let scratch = F::Scratch::default();
    let msg = F::incoming(&mut body, &scratch);
    let req = match codec::decode_request::<F, RequestOf<'_, D>>(method, msg) {
        Ok(req) => req,
        Err(refusal) => return refusal,
    };
    progress.set(Progress::ADMITTING);
    let reply = caught(ServiceDispatcher::dispatch(&*dispatcher, req)).await;
    progress.set(Progress::ADMITTED);
    // Whoever admitted the request takes the rest from here, so the reply
    // first runs where they run it, not as part of admitting.
    handover().await;
    let resp = caught(reply).await;
    codec::encode_reply::<F, RequestOf<'_, D>>(resp.into_inner())
}

/// Returns `Pending` once, then `Ready`.
// It wakes the admitting task, which may never poll again: the wake only
// keeps `run` from stalling if it is polled without being handed over.
fn handover() -> impl Future<Output = ()> {
    let mut handed = false;
    std::future::poll_fn(move |cx| {
        if handed {
            Poll::Ready(())
        } else {
            handed = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
}

/// Runs `future`, dropping it as soon as it finishes or panics.
// A panic unwinding out of an `async` block drops the futures it holds, and a
// second panic from one's destructor would abort the process. `CatchUnwind`
// drops it inside `catch_unwind` instead, keeping its output, and the panic
// resumes with only `run`'s own state left to drop.
async fn caught<T: Future + Unpin>(future: T) -> T::Output {
    match CatchUnwind::new(future).await {
        Ok(output) => output,
        Err(payload) => panic::resume_unwind(payload),
    }
}
