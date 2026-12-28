use crate::{
    BoxFuture, CallError, CancelOn, EncodedReply, Format, Shutdown, WireResponse, codec,
    dispatch::CatchUnwind,
    error::{SourceError, TransportError},
    frame::{Batch, OutputItem, RequestItem},
    reply::ReadReply,
};
use std::{
    future::Future,
    panic,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    task::Poll,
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
/// use lateen_core::{Direct, InMemoryTransport, Transport};
///
/// # #[tokio::main]
/// # async fn main() {
/// let transport = InMemoryTransport::<Direct>::builder().register(Greeter).build();
/// let mut reply = transport
///     .call(GreeterRequest::Greet("ferris".into()))
///     .await
///     .unwrap();
/// let GreeterResponse::Greet(reply) = reply.read::<GreeterRequest>().unwrap();
/// assert_eq!(reply, "hello, ferris");
/// # }
/// ```
pub trait ServiceRequest: Sized + Send {
    /// The service's name on the wire.
    const SERVICE: &'static str;

    /// The names of the service's methods. A method is sent as its index in
    /// this list.
    const METHODS: &'static [&'static str];

    /// The service's reply to any of its requests. It may borrow, for `'r`,
    /// from the frame it is read from, or on the server from the handler and
    /// the request; one that borrows nothing is the same type for every
    /// `'r`: `type Response<'r> = GreeterResponse;`.
    type Response<'r>;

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
/// argument, result and error types (see [`CarryFrom`](crate::CarryFrom)),
/// along with [`ReadRequest`]. See [`ServiceRequest`] for an implementation
/// written by hand.
pub trait CarryRequest<F: Format>: ServiceRequest {
    /// Writes this request's argument. A method without one writes `()`.
    fn write_request(self) -> Result<F::Body, F::Error>;

    /// Writes the reply to method `method`: `Ok` holds the handler's `Ok`
    /// value, or the whole value of a method that cannot fail, and `Err`
    /// holds its error.
    #[allow(clippy::type_complexity)]
    fn write_reply(
        method: u32,
        reply: Self::Response<'_>,
    ) -> Result<Result<F::Body, F::Body>, CarryError<F::Error>>;

    /// Reads the reply to method `method` from `reply`, as
    /// [`write_reply`](Self::write_reply) wrote it. It may borrow from the
    /// message for `'r`.
    ///
    /// Write the `where` clause in an implementation too: it holds for any
    /// request that borrows nothing.
    // The bound makes `'r` early-bound, as it already is in the trait, where
    // it appears only in projections, so implementations can name it.
    #[allow(clippy::type_complexity)]
    fn read_reply<'r>(
        method: u32,
        reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
    ) -> Result<Self::Response<'r>, CarryError<F::Error>>
    where
        Self: 'r;
}

/// How a service's requests are read from messages in format `F` borrowed
/// for `'a`, so that an argument such as `Order<'a>` can borrow from the
/// frame it arrived in.
///
/// A request that borrows nothing implements this for every `'a`.
pub trait ReadRequest<'a, F: Format>: CarryRequest<F> {
    /// Reads the argument of method `method` from `msg`.
    fn read_request(method: u32, msg: F::Incoming<'a>) -> Result<Self, ReadRequestError<F::Error>>;
}

/// Why a [`ReadRequest`] could not read a request.
#[derive(Debug)]
#[non_exhaustive]
pub enum ReadRequestError<E> {
    /// The service has no method with that index.
    UnknownMethod,
    /// The format could not read the argument.
    Format(E),
}

/// Why a [`CarryRequest`] could not write or read a reply.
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

/// A request sent with no reply wanted, such as
/// `Tell(KvStoreRequest::Put(..))`.
///
/// A [`Transport<Tell<R>>`](Transport) sends it. `Ok` means it was queued to
/// be sent, not that it ran: the server drops one it cannot route. Sending
/// waits while the transport's send queue is full.
pub struct Tell<R>(pub R);

/// The names of what a request calls, for a wrapper that is generic over the
/// request: implemented for every [`ServiceRequest`] and every [`Tell`].
pub trait Request {
    /// The service's name on the wire.
    fn service_name(&self) -> &'static str;

    /// The name of the method this request calls.
    fn method_name(&self) -> &'static str;

    /// Whether this is a [`Tell`], which gets no reply.
    fn is_tell(&self) -> bool;
}

impl<R: ServiceRequest> Request for R {
    fn service_name(&self) -> &'static str {
        R::SERVICE
    }

    fn method_name(&self) -> &'static str {
        self.method()
    }

    fn is_tell(&self) -> bool {
        false
    }
}

// Disjoint from the impl above: core never makes `Tell<_>` a
// `ServiceRequest`, and the orphan rule stops every other crate from doing so.
impl<R: ServiceRequest> Request for Tell<R> {
    fn service_name(&self) -> &'static str {
        R::SERVICE
    }

    fn method_name(&self) -> &'static str {
        self.0.method()
    }

    fn is_tell(&self) -> bool {
        true
    }
}

/// Sends requests of type `R`: [`ServiceRequest`]s, which get a reply, and
/// [`Tell`]s, which don't.
///
/// A transport implements this for every request its format carries. A
/// sender for one service, such as a reference to one actor, implements it
/// for that service's requests only, so a client for another service can't
/// be built on it. A generated client takes any `T` that [`Calls`] its
/// service.
///
/// Implementations are responsible for framing, routing, and (for TCP)
/// multiplexing concurrent in-flight requests. The `rpc` crate docs'
/// "Wrapping a transport" section shows a wrapper written once for every
/// request.
pub trait Transport<R>: Clone + Send + Sync + 'static {
    /// What a request gets back: for a [`ServiceRequest`], the reply, which
    /// [`ReadReply`] reads as `R`'s response, such as an
    /// [`EncodedReply`] that holds its body; `()` for a [`Tell`].
    type Response;

    /// Why a request failed: [`CallError<!>`] for a [`ServiceRequest`], which
    /// is never `CallError::Service` since a handler's own error is part of
    /// the reply, or [`TransportError`] for a [`Tell`].
    type Error;

    /// Sends `req` and waits for its reply; a [`Tell`] waits only until it
    /// is queued.
    fn call(&self, req: R) -> impl Future<Output = Result<Self::Response, Self::Error>> + Send;
}

/// Waits for requests already queued to be sent.
pub trait Flush: Clone + Send + Sync + 'static {
    /// Waits until every request queued before it has been sent, failing if
    /// the connection failed or was dropped before they all were. A wrapping
    /// transport must forward this.
    fn flush(&self) -> impl Future<Output = Result<(), TransportError>> + Send;
}

/// Everything a generated client needs from its transport to call service
/// `R`: its requests, their [`Tell`]s, and [`Flush`].
///
/// Implemented for every type that has all three, so it is never implemented
/// by hand. Name it in a bound to take any sender for one service:
///
/// ```rust
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/greeter.rs"));
/// use lateen_core::{CallError, Calls, ReadReply, Transport};
///
/// async fn greet<T: Calls<GreeterRequest>>(transport: &T) -> Result<String, CallError<!>> {
///     let mut reply = transport.call(GreeterRequest::Greet("ferris".into())).await?;
///     let GreeterResponse::Greet(greeting) = reply.read()?;
///     Ok(greeting)
/// }
/// # fn main() {}
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot send `{R}` requests",
    label = "not a transport for this service",
    note = "a transport for `{R}` implements `Transport<{R}>`, `Transport<Tell<{R}>>` and `Flush`; a wrapper must forward all three"
)]
pub trait Calls<R: ServiceRequest>:
    Transport<R, Response: ReadReply<R>, Error = CallError<!>>
    + Transport<Tell<R>, Response = (), Error = TransportError>
    + Flush
{
}

impl<T, R: ServiceRequest> Calls<R> for T where
    T: Transport<R, Response: ReadReply<R>, Error = CallError<!>>
        + Transport<Tell<R>, Response = (), Error = TransportError>
        + Flush
{
}

/// Methods for every transport.
// An extension trait: as a method of `Transport<R>`, a call on a transport
// for many services couldn't tell which `R` it meant.
pub trait TransportExt: Flush {
    /// This transport, with every request through it stopped when `shutdown`
    /// is triggered (see [`CancelOn`]).
    fn cancel_on(self, shutdown: Shutdown) -> CancelOn<Self> {
        CancelOn::new(self, shutdown)
    }
}

impl<T: Flush> TransportExt for T {}

/// The body of a frame in format `F`: one encoded value.
pub type Body<F> = <F as Format>::Body;

/// Sends requests already encoded, each to a named service and method, with
/// replies still encoded.
///
/// Every `EncodedTransport` is a [`Transport`] for each request its format
/// carries, and for that request's [`Tell`], and is [`Flush`]: it encodes
/// each request's argument with [`codec::encode_request`] and sends it with
/// [`call_encoded`](Self::call_encoded) or
/// [`fire_and_forget_encoded`](Self::fire_and_forget_encoded), returning a
/// call's reply as an [`EncodedReply`] that holds its body. Implement this,
/// rather than `Transport`, to wrap a transport whose requests go over the
/// wire, such as
/// [`MultiplexedTransport`](crate::MultiplexedTransport): a wrapper can then
/// send the same body more than once, which it cannot do with a request it
/// was given by value.
///
/// A call that fails with [`TransportError::ShuttingDown`], or is answered
/// with [`WireResponse::ShuttingDown`], was not run. Any other failure, such
/// as [`TransportError::ConnectionClosed`], may come after the server
/// received the call, so it may have run.
///
/// The `lateen` crate docs' "Wrapping a transport" section has a wrapper that
/// retries calls that did not run.
pub trait EncodedTransport: Clone + Send + Sync + 'static {
    /// The format of the bodies this transport carries.
    type Format: Format;

    /// Sends `body` to method `method` of `service` and waits for its reply,
    /// as [`Transport::call`] does for a request.
    fn call_encoded(
        &self,
        service: &str,
        method: u32,
        body: Body<Self::Format>,
    ) -> impl Future<Output = Result<WireResponse<Body<Self::Format>>, TransportError>> + Send;

    /// Sends `body` to method `method` of `service` as a fire-and-forget
    /// request, as [`Transport::call`] does for a [`Tell`].
    fn fire_and_forget_encoded(
        &self,
        service: &str,
        method: u32,
        body: Body<Self::Format>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send;

    /// Waits until every request queued before it has been sent, as
    /// [`Flush::flush`] does. A wrapping transport must forward this.
    fn flush_encoded(&self) -> impl Future<Output = Result<(), TransportError>> + Send;
}

impl<T: EncodedTransport, R: CarryRequest<T::Format>> Transport<R> for T {
    type Response = EncodedReply<T::Format>;
    type Error = CallError<!>;

    async fn call(&self, req: R) -> Result<EncodedReply<T::Format>, CallError<!>> {
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        let wire = self.call_encoded(R::SERVICE, method, body).await?;
        EncodedReply::from_wire(method, wire)
    }
}

// Disjoint from the impl above, as `Tell<_>` is never a `CarryRequest`.
impl<T: EncodedTransport, R: CarryRequest<T::Format>> Transport<Tell<R>> for T {
    type Response = ();
    type Error = TransportError;

    async fn call(&self, Tell(req): Tell<R>) -> Result<(), TransportError> {
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        self.fire_and_forget_encoded(R::SERVICE, method, body).await
    }
}

impl<T: EncodedTransport> Flush for T {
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
/// [`SourceError::UndecodableResponse`] with the call ids that can still be
/// read: only those calls fail. Any other error ends the connection. To end
/// it because nothing has arrived for too long, return
/// [`SourceError::Unresponsive`].
pub trait RpcSource: Send + 'static {
    /// The format of the bodies this source receives.
    type Format: Format;

    fn recv(
        &mut self,
    ) -> impl Future<Output = Result<Batch<OutputItem<Body<Self::Format>>>, SourceError>> + Send + '_;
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
    /// every `'a`: `type Request<'a> = GreeterRequest;`.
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

    /// Shuts the service down: what hosts it, a server or an in-process
    /// transport, calls this once it has settled the requests in flight,
    /// as part of its own [`Shutdownable::shutdown`](crate::Shutdownable).
    /// Requests that arrive meanwhile are refused.
    ///
    /// The default does nothing. A dispatcher generated by `#[rpc]` passes it
    /// on to its handler if it was made with `on_shutdown`.
    fn shutdown(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}

/// The reply type of request `R`, borrowing for `'r`.
pub type Response<'r, R> = <R as ServiceRequest>::Response<'r>;

/// Runs request `R` to completion, producing its reply. Both may borrow for
/// `'a`: the reply may borrow the handler and the request.
pub type Reply<'a, R> = BoxFuture<'a, Response<'a, R>>;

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
pub(crate) struct Progress(AtomicU8);

/// The stages of a [`Progress`], in the order `run` reaches them.
#[derive(Clone, Copy)]
#[repr(u8)]
enum Stage {
    Reading = 0,
    Admitting = 1,
    Admitted = 2,
}

impl Default for Progress {
    fn default() -> Self {
        Self(AtomicU8::new(Stage::Reading as u8))
    }
}

impl Progress {
    fn set(&self, stage: Stage) {
        // Read by whoever polls the dispatch, after a poll returns.
        self.0.store(stage as u8, Ordering::Relaxed);
    }

    /// Whether the request has been read.
    pub fn read(&self) -> bool {
        self.0.load(Ordering::Relaxed) >= Stage::Admitting as u8
    }

    /// Whether the request has been admitted.
    pub fn admitted(&self) -> bool {
        self.0.load(Ordering::Relaxed) == Stage::Admitted as u8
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

    /// [`ServiceDispatcher::shutdown`].
    fn shutdown(&self) -> BoxFuture<'_, ()>;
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

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        ServiceDispatcher::shutdown(self)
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
    progress.set(Stage::Admitting);
    let reply = caught(ServiceDispatcher::dispatch(&*dispatcher, req)).await;
    progress.set(Stage::Admitted);
    // Whoever admitted the request takes the rest from here, so the reply
    // first runs where they run it, not as part of admitting.
    handover().await;
    let resp = caught(reply).await;
    codec::encode_reply::<F, RequestOf<'_, D>>(method, resp)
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
