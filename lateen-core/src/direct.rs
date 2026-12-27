use crate::{
    BoxFuture, CallError, Direct, Dispatchers, EncodedReply, Shutdown, Shutdownable,
    TransportError, codec,
    dispatch::shut_down_all,
    local::Local,
    queue,
    shutdown::{self, Closed, Closer, InFlight},
    transport::{
        CarryRequest, ErasedDispatcher, Flush, ReadRequest, ServiceDispatcher, Tell, Transport,
    },
};
use futures_util::{FutureExt, Stream, StreamExt, stream::FuturesUnordered};
use std::{
    future::{Future, poll_fn},
    sync::{Arc, Weak},
    task::{Context, Poll},
};

/// The default for [`DirectBuilder::queue_len`].
pub const DEFAULT_QUEUE_LEN: usize = 1024;

/// An in-process [`Transport`] that moves requests and replies to their
/// handlers without encoding them, and queues fire-and-forget requests
/// rather than running them.
///
/// It serves local services (`#[rpc(local)]`) and portable ones alike, over
/// the [`Direct`] format. Use it in production, between tasks of one
/// process; to test a service with the encoding a server uses, use
/// [`InMemoryTransport`](crate::InMemoryTransport) instead.
///
/// A fire-and-forget request returns once there is room for it in the
/// transport's queue and its service has admitted it, and its handler runs on
/// the transport's driver (see [`DirectBuilder::build`]). So a handler can
/// send to itself, or to a service that sends back to it, without waiting
/// for itself. The requests to one service are admitted one at a time (see
/// [`ServiceDispatcher::dispatch`]), so those from one task are admitted in
/// the order it sent them; clones share one queue per service.
///
/// A handler that sends to its own transport should hold a
/// [`WeakDirectTransport`] (see [`downgrade`](Self::downgrade)): a
/// `DirectTransport` held by one of its own handlers keeps the transport,
/// and its driver, running until it is shut down (see
/// [`DirectBuilder::shutdown`] and [`Shutdownable`]).
///
/// A call runs its handler on the caller's task, and dropping the call
/// cancels it, so a call stops when the task that made it stops. Its errors
/// are those a TCP server gives: a panicking handler, say, fails the call
/// with [`CallError::Protocol`].
///
/// # Example
/// ```rust
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/greeter.rs"));
/// use lateen_core::{DirectTransport, Transport};
///
/// # #[tokio::main]
/// # async fn main() {
/// let (transport, driver) = DirectTransport::builder().register(Greeter).build();
/// tokio::spawn(driver);
///
/// let mut reply = transport
///     .call(GreeterRequest::Greet("ferris".into()))
///     .await
///     .unwrap();
/// let GreeterResponse::Greet(reply) = reply.read::<GreeterRequest>().unwrap();
/// assert_eq!(reply, "hello, ferris");
/// # }
/// ```
#[derive(Clone)]
pub struct DirectTransport {
    inner: Arc<Inner>,
}

/// A [`DirectTransport`] that does not keep it alive, for a handler to send
/// to its own transport.
///
/// Once every `DirectTransport` clone has been dropped, its requests fail
/// with [`TransportError::ConnectionClosed`].
#[derive(Clone)]
pub struct WeakDirectTransport {
    inner: Weak<Inner>,
}

type Run = BoxFuture<'static, ()>;

struct Inner {
    // Shared with the driver, which takes the dispatchers away on shutdown
    // even once every clone is gone.
    local: Arc<Local<Direct>>,
    // Fire-and-forget requests admitted and waiting to run on the driver. A
    // sender takes its place before admitting, and the driver frees it as it
    // takes the request.
    runs: queue::Sender<Run>,
    // Checked by senders, so a request made after the trigger is refused
    // even before the driver has seen it. Its own, so shutting it down
    // leaves alone the `Shutdown` it was given.
    shutdown: Shutdown,
    // Completes once the driver has completed or been dropped.
    closed: Closed,
}

/// Builder for [`DirectTransport`].
pub struct DirectBuilder {
    dispatchers: Dispatchers<Direct>,
    queue_len: usize,
    shutdown: Option<(Shutdown, InFlight)>,
}

impl Default for DirectBuilder {
    fn default() -> Self {
        Self {
            dispatchers: Dispatchers::default(),
            queue_len: DEFAULT_QUEUE_LEN,
            shutdown: None,
        }
    }
}

impl DirectBuilder {
    /// Adds `dispatcher`, replacing any already registered for its service.
    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self
    where
        for<'a> D::Request<'a>: ReadRequest<'a, Direct>,
    {
        self.dispatchers = self.dispatchers.register(dispatcher);
        self
    }

    /// Sets how many fire-and-forget requests can wait for the driver at
    /// once, at least one. Once that many are waiting, sending one waits for
    /// room. Defaults to [`DEFAULT_QUEUE_LEN`].
    pub fn queue_len(mut self, len: usize) -> Self {
        self.queue_len = len;
        self
    }

    /// Shuts the transport down when `shutdown` is triggered, whoever still
    /// holds it, settling the fire-and-forget requests it is running as
    /// `in_flight` says.
    ///
    /// Once it is triggered, new requests, and fire-and-forget requests
    /// waiting for room, are refused with [`TransportError::ShuttingDown`].
    /// The driver takes each service's dispatcher away once the admission in
    /// progress for it has finished. Queued requests are run or dropped with
    /// the running ones. Once none is left, the driver shuts each service
    /// down (see [`ServiceDispatcher::shutdown`]), then completes. A
    /// dispatcher, and the handler it holds, is dropped once its shutdown and
    /// the requests it is running have finished.
    ///
    /// Calls already admitted run on their callers' tasks, so they are left
    /// to finish or be dropped there, and the services may be shut down
    /// before they have. To stop them on shutdown too, use
    /// [`TransportExt::cancel_on`](crate::TransportExt::cancel_on).
    ///
    /// The transport listens to a [child](Shutdown::child) of `shutdown`, so
    /// shutting it down through [`Shutdownable`] leaves `shutdown` alone.
    /// Without this, `Shutdownable` shuts it down with
    /// [`InFlight::Continue`].
    pub fn shutdown(mut self, shutdown: Shutdown, in_flight: InFlight) -> Self {
        self.shutdown = Some((shutdown, in_flight));
        self
    }

    /// Creates the transport and the future that drives it, without
    /// spawning anything.
    ///
    /// The driver runs the handlers of fire-and-forget requests, all on
    /// whichever task polls it: spawn it, or poll it alongside the senders.
    /// It carries out the shutdown, shutting the services down at the end.
    /// It completes once every clone of the transport has been dropped or the
    /// transport has shut down, and the handlers it was running have
    /// finished or been dropped.
    /// Once it completes or is dropped, fire-and-forget requests fail with
    /// [`TransportError::ConnectionClosed`], or `ShuttingDown` after a
    /// shutdown; calls don't need it.
    pub fn build(self) -> (DirectTransport, impl Future<Output = ()> + Send + 'static) {
        let len = self.queue_len.max(1);
        let (runs, queued) = queue::bounded(len);
        let (shutdown, in_flight) = match self.shutdown {
            Some((shutdown, in_flight)) => (shutdown.child(), in_flight),
            None => (Shutdown::new(), InFlight::Continue),
        };
        let (closer, closed) = shutdown::closed();
        let local = Arc::new(Local::from(self.dispatchers));
        let inner = Arc::new(Inner {
            local: Arc::clone(&local),
            runs,
            shutdown: shutdown.clone(),
            closed,
        });
        let closing = Closing {
            triggered: Box::pin(shutdown.triggered()),
            shutdown,
            in_flight,
            inner: Arc::downgrade(&inner),
            local,
        };
        (
            DirectTransport { inner },
            drive(queued, len, closing, closer),
        )
    }
}

impl DirectTransport {
    pub fn builder() -> DirectBuilder {
        DirectBuilder::default()
    }

    /// A handle to this transport that does not keep it alive.
    pub fn downgrade(&self) -> WeakDirectTransport {
        WeakDirectTransport {
            inner: Arc::downgrade(&self.inner),
        }
    }

    /// Triggers the shutdown, returning the future that waits for the driver.
    fn shut(&self) -> impl Future<Output = ()> + Send + use<> {
        self.inner.shutdown.trigger();
        self.inner.closed.wait()
    }
}

/// Refuses later requests, then settles the fire-and-forget requests running
/// and queued, and shuts each service down, as when the [`Shutdown`] given to
/// [`DirectBuilder::shutdown`] is triggered, but leaves that `Shutdown`
/// alone. Completes once the driver has.
///
/// The driver does the work, so this completes only while the driver is
/// polled. A handler running on the driver must not await this: call it and
/// drop the future.
impl Shutdownable for DirectTransport {
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        self.shut()
    }
}

/// As for [`DirectTransport`], if it is still alive.
impl Shutdownable for WeakDirectTransport {
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        let closed = self.upgrade().map(|transport| transport.shut());
        async move {
            if let Some(closed) = closed {
                closed.await;
            }
        }
    }
}

impl WeakDirectTransport {
    /// The transport, if any clone of it is still alive.
    pub fn upgrade(&self) -> Option<DirectTransport> {
        self.inner.upgrade().map(|inner| DirectTransport { inner })
    }
}

impl Inner {
    fn is_shutting_down(&self) -> bool {
        self.shutdown.is_triggered()
    }

    /// Why a fire-and-forget request found the queue closed.
    fn refusal(&self) -> TransportError {
        if self.is_shutting_down() {
            TransportError::ShuttingDown
        } else {
            TransportError::ConnectionClosed
        }
    }
}

/// The driver's shutdown, until it is triggered.
struct Closing {
    triggered: BoxFuture<'static, ()>,
    // The transport's own `Shutdown`, whose parent holds it only weakly:
    // held here so the parent's trigger still reaches the driver once every
    // clone of the transport is gone.
    #[allow(dead_code)]
    shutdown: Shutdown,
    in_flight: InFlight,
    // Weak, so the driver doesn't keep the transport open.
    inner: Weak<Inner>,
    // Strong, so the services are still shut down if every clone is
    // dropped before the driver sees the trigger.
    local: Arc<Local<Direct>>,
}

type Taken = Vec<Arc<dyn ErasedDispatcher<Direct>>>;

/// Closes the queue and wakes every sender waiting for room, so new
/// fire-and-forget requests are refused, and returns the future that takes
/// the dispatchers away.
fn close(closing: &Closing) -> BoxFuture<'static, Taken> {
    // Gone already if every clone was dropped, which closed the queue.
    if let Some(inner) = closing.inner.upgrade() {
        inner.runs.close();
    }
    let local = Arc::clone(&closing.local);
    Box::pin(async move { local.close().await })
}

/// Where the driver is in shutting down.
enum Phase {
    /// The shutdown has not been triggered.
    Running(Closing),
    /// Triggered: the running handlers have until the deadline.
    Draining {
        // Taking the dispatchers away; `None` once done.
        local: Option<BoxFuture<'static, Taken>>,
        deadline: BoxFuture<'static, ()>,
    },
    /// Past the deadline: handlers, running or taken from the queue, are
    /// dropped.
    Cancelled {
        local: Option<BoxFuture<'static, Taken>>,
    },
}

impl Phase {
    /// Moves on as far as the trigger and the deadline allow.
    fn advance(&mut self, cx: &mut Context<'_>) {
        if let Self::Running(closing) = self
            && closing.triggered.poll_unpin(cx).is_ready()
        {
            *self = Self::Draining {
                local: Some(close(closing)),
                deadline: closing.in_flight.until_cancelled(),
            };
        }
        // In the same pass as the trigger, so `InFlight::Cancel` cancels at
        // once.
        if let Self::Draining { local, deadline } = self
            && deadline.poll_unpin(cx).is_ready()
        {
            *self = Self::Cancelled {
                local: local.take(),
            };
        }
    }

    fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled { .. })
    }

    /// Polls the taking away of the dispatchers, adding those taken to
    /// `taken`, and returns whether it is still under way.
    fn poll_local(&mut self, cx: &mut Context<'_>, taken: &mut Taken) -> bool {
        let (Self::Draining { local, .. } | Self::Cancelled { local }) = self else {
            return false;
        };
        if let Some(closing) = local
            && let Poll::Ready(dispatchers) = closing.poll_unpin(cx)
        {
            *local = None;
            taken.extend(dispatchers);
        }
        local.is_some()
    }
}

/// Runs each queued handler to completion, concurrently, until the queue
/// closes and none is left. Takes at most `batch` from the queue per poll.
/// Once `closing` is triggered, shuts the transport down, shutting the
/// services down once no handler is left. Holds `closer` until it completes.
async fn drive(
    queued: impl Stream<Item = Run> + Unpin,
    batch: usize,
    closing: Closing,
    closer: Closer,
) {
    let mut running = FuturesUnordered::new();
    // `None` once the queue has closed and run dry.
    let mut queued = Some(queued);
    let mut phase = Phase::Running(closing);
    // The dispatchers taken away on shutdown.
    let mut services = Vec::new();
    poll_fn(|cx| {
        // Before taking from the queue, so senders waiting for room are
        // refused rather than let in.
        phase.advance(cx);
        if phase.is_cancelled() {
            running.clear();
        }

        // Take what is queued before running any, so a burst runs together,
        // but no more than `batch`: senders that keep the queue full must
        // not keep the handlers from running.
        let mut taken = 0;
        while taken < batch
            && let Some(queue) = &mut queued
        {
            match queue.poll_next_unpin(cx) {
                Poll::Ready(Some(run)) => {
                    if !phase.is_cancelled() {
                        running.push(run);
                    }
                    taken += 1;
                }
                Poll::Ready(None) => queued = None,
                Poll::Pending => break,
            }
        }
        while let Poll::Ready(Some(())) = running.poll_next_unpin(cx) {}
        let closing_local = phase.poll_local(cx, &mut services);
        if taken == batch {
            // The queue may hold more, and nothing else will wake us for it.
            cx.waker().wake_by_ref();
        }
        if queued.is_some() || !running.is_empty() || closing_local {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    shut_down_all(services).await;
    drop(closer);
}

impl<R: CarryRequest<Direct>> Transport<R> for DirectTransport {
    type Response = EncodedReply<Direct>;
    type Error = CallError<!>;

    async fn call(&self, req: R) -> Result<EncodedReply<Direct>, CallError<!>> {
        // `Direct` moves the value into its body, so this costs no encoding.
        if self.inner.is_shutting_down() {
            return Err(CallError::Transport(TransportError::ShuttingDown));
        }
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        let Ok(reply) = self.inner.local.admit(R::SERVICE, method, body).await else {
            return Err(CallError::Transport(TransportError::ShuttingDown));
        };
        EncodedReply::from_wire(method, reply.await)
    }
}

impl<R: CarryRequest<Direct>> Transport<Tell<R>> for DirectTransport {
    type Response = ();
    type Error = TransportError;

    /// Returns once there is room in the queue and the request is admitted.
    /// One the server would drop, to an unknown service or method, is dropped
    /// here too.
    async fn call(&self, Tell(req): Tell<R>) -> Result<(), TransportError> {
        if self.inner.runs.is_closed() || self.inner.is_shutting_down() {
            return Err(self.inner.refusal());
        }
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        // Room is taken before admitting, so an admitted request is queued
        // unless the driver has gone.
        let Ok(place) = self.inner.runs.reserve().await else {
            return Err(self.inner.refusal());
        };
        // Admitting catches a handler's panic, so one can't stop the driver
        // running the others.
        let Ok(reply) = self.inner.local.admit(R::SERVICE, method, body).await else {
            return Err(TransportError::ShuttingDown);
        };
        let run: Run = Box::pin(async move {
            reply.await;
        });
        // Fails only if the driver went, or shut down, while this was
        // admitted, so it may have run.
        place.put(run).map_err(|_| TransportError::ConnectionClosed)
    }
}

impl Flush for DirectTransport {
    /// Requests are sent once admitted, so this returns at once.
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}

impl<R: Send> Transport<R> for WeakDirectTransport
where
    DirectTransport: Transport<R, Error: From<TransportError>>,
{
    type Response = <DirectTransport as Transport<R>>::Response;
    type Error = <DirectTransport as Transport<R>>::Error;

    async fn call(&self, req: R) -> Result<Self::Response, Self::Error> {
        let transport = self.upgrade().ok_or(TransportError::ConnectionClosed)?;
        transport.call(req).await
    }
}

impl Flush for WeakDirectTransport {
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Waker},
    };

    #[test]
    fn a_queue_that_never_runs_dry_still_runs_handlers() {
        let ran = Arc::new(AtomicUsize::new(0));
        let runs = {
            let ran = Arc::clone(&ran);
            futures_util::stream::repeat_with(move || -> Run {
                let ran = Arc::clone(&ran);
                Box::pin(async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                })
            })
        };
        let closing = Closing {
            triggered: Box::pin(std::future::pending()),
            shutdown: Shutdown::new(),
            in_flight: InFlight::Continue,
            inner: Weak::new(),
            local: Arc::new(Dispatchers::default().into()),
        };
        let (closer, _closed) = shutdown::closed();
        let mut driver = std::pin::pin!(drive(runs, 8, closing, closer));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(driver.as_mut().poll(&mut cx).is_pending());
        assert_eq!(ran.load(Ordering::SeqCst), 8);
    }
}
