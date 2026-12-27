use crate::{
    InFlight, Shutdown, Shutdownable, WireResponse,
    error::{SourceError, TransportError},
    frame::{Batch, CallId, ControlItem, OutputItem, RequestItem},
    hello::Incompatible,
    shutdown::{self, Closed, Closer},
    transport::{Body, EncodedTransport, RpcSink, RpcSource},
};
use futures_channel::oneshot;
use futures_util::future::{Either, select};
use std::{
    collections::HashMap,
    error::Error,
    fmt,
    hash::{BuildHasher, RandomState},
    pin::pin,
    sync::{
        Arc, Mutex, MutexGuard, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::SystemTime,
};

type Reply<B> = Result<WireResponse<B>, TransportError>;
type Waiter<B> = oneshot::Sender<Reply<B>>;

/// In-flight calls awaiting a response, plus whether the driver has stopped.
/// Both live under one lock so a call can never register after the driver's
/// final drain.
struct Pending<B> {
    /// Keyed by call number; the session is the transport's own.
    waiters: HashMap<u64, Waiter<B>>,
    /// Set when the driver finishes or is dropped. Once set, no response will
    /// ever arrive, so new calls fail immediately.
    closed: bool,
    /// Set when the server says it is going away. New calls fail unsent.
    going_away: bool,
    /// Calls registered whose `send` has not returned. The sink closes only
    /// once this is zero, so no admitted call is cut off.
    sending: usize,
    sink_closed: bool,
}

impl<B> Default for Pending<B> {
    fn default() -> Self {
        Self {
            waiters: HashMap::new(),
            closed: false,
            going_away: false,
            sending: 0,
            sink_closed: false,
        }
    }
}

impl<B> Pending<B> {
    /// Refuses later requests, and returns whether to close the sink now.
    fn go_away(&mut self) -> bool {
        self.going_away = true;
        self.take_sink_close()
    }

    /// Whether to close the sink now; true at most once.
    fn take_sink_close(&mut self) -> bool {
        let close = self.going_away && self.sending == 0 && !self.sink_closed;
        self.sink_closed |= close;
        close
    }
}

type PendingMap<B> = Arc<Mutex<Pending<B>>>;

/// Locks the pending map, failing with [`TransportError::LockPoisoned`] if
/// another thread panicked while holding it.
fn lock<B>(pending: &Mutex<Pending<B>>) -> Result<MutexGuard<'_, Pending<B>>, TransportError> {
    pending.lock().map_err(|_| TransportError::LockPoisoned)
}

/// An [`EncodedTransport`], and so a [`Transport`](crate::Transport), that
/// handles request multiplexing over any [`RpcSink`] + [`RpcSource`] pair.
///
/// Gives each call a [`CallId`] and routes replies back to their caller from
/// a driver future that reads `source`. The sink and source can use different
/// framing strategies — only the multiplexing logic is shared here.
///
/// Each transport takes a new session, so replies carrying another session's
/// ids, such as those meant for an earlier run of the client, are dropped.
pub struct MultiplexedTransport<Si: RpcSink> {
    inner: Arc<Inner<Si>>,
}

struct Inner<Si: RpcSink> {
    sink: Si,
    pending: PendingMap<Body<Si::Format>>,
    session: u64,
    next_call: AtomicU64,
    // Checked by senders, so a request made after the trigger is refused
    // even before the driver has seen it. Its own, so shutting it down
    // leaves alone the `Shutdown` it was given.
    shutdown: Shutdown,
    // Completes once the driver has completed or been dropped.
    closed: Closed,
}

impl<Si: RpcSink> MultiplexedTransport<Si> {
    /// Creates a transport and the future that drives it, without spawning
    /// anything.
    ///
    /// The driver reads responses from `source` and hands each to the call
    /// waiting for it, so calls only complete while it is being polled. Run it
    /// however suits your runtime: spawn it, or poll it alongside the calls
    /// on one task. It completes when `source` fails or closes; a reply that
    /// arrives but will not decode fails only its own call.
    ///
    /// Once the driver completes or is dropped, every call still waiting
    /// fails with [`TransportError::ConnectionClosed`], and so does every
    /// later call. A source that gives up on a silent connection returns
    /// [`TransportError::Unresponsive`], and one that refuses its peer
    /// returns [`TransportError::Incompatible`]: the calls waiting fail with
    /// that instead.
    ///
    /// When the server says it is shutting down, calls already sent still get
    /// their answers, but later calls fail with
    /// [`TransportError::ShuttingDown`] without being sent, and the sink is
    /// [closed](RpcSink::close) once the calls already sending have sent.
    pub fn with_driver<So: RpcSource<Format = Si::Format>>(
        sink: Si,
        source: So,
    ) -> (Self, impl Future<Output = ()>) {
        Self::build(sink, source, None)
    }

    /// As [`with_driver`](Self::with_driver), and shuts the transport down
    /// when `shutdown` is triggered, whoever still holds it, settling the
    /// calls waiting for replies as `in_flight` says.
    ///
    /// Once it is triggered, later calls and fire-and-forget requests fail
    /// with [`TransportError::ShuttingDown`] without being sent, and the sink
    /// is [closed](RpcSink::close) once the calls already sending have sent,
    /// as when the server goes away. Then:
    ///
    /// - [`InFlight::Continue`]: the calls waiting get their replies. The
    ///   driver completes once the source closes, which a server of this
    ///   crate does once it has answered every request it read.
    /// - [`InFlight::Cancel`]: the driver completes at once, failing the
    ///   calls waiting with [`TransportError::ConnectionClosed`], and drops
    ///   the source.
    /// - [`InFlight::Grace`]: as `Continue` until the deadline, then as
    ///   `Cancel`.
    ///
    /// The transport listens to a [child](Shutdown::child) of `shutdown`, so
    /// shutting it down through [`Shutdownable`] leaves `shutdown` alone.
    pub fn with_shutdown<So: RpcSource<Format = Si::Format>>(
        sink: Si,
        source: So,
        shutdown: Shutdown,
        in_flight: InFlight,
    ) -> (Self, impl Future<Output = ()>) {
        Self::build(sink, source, Some((shutdown, in_flight)))
    }

    fn build<So: RpcSource<Format = Si::Format>>(
        sink: Si,
        source: So,
        shutdown: Option<(Shutdown, InFlight)>,
    ) -> (Self, impl Future<Output = ()>) {
        let pending: PendingMap<Body<Si::Format>> = Arc::default();
        let session = new_session();
        let (shutdown, in_flight) = match shutdown {
            Some((shutdown, in_flight)) => (shutdown.child(), in_flight),
            None => (Shutdown::new(), InFlight::Continue),
        };
        let (closer, closed) = shutdown::closed();
        let triggered = shutdown.triggered();
        // The parent holds the transport's `Shutdown` only weakly: held by the
        // driver so the parent's trigger still reaches it once every
        // transport is gone.
        let own_shutdown = shutdown.clone();
        let inner = Arc::new(Inner {
            sink,
            pending: Arc::clone(&pending),
            session,
            next_call: AtomicU64::new(1),
            shutdown,
            closed,
        });
        // Weak, so that dropping every transport still drops the sink.
        let sink = Arc::downgrade(&inner);
        let mut close = CloseOnDrop {
            pending,
            ended: Ended::Closed,
            _closer: closer,
        };
        let driver = async move {
            let _own_shutdown = own_shutdown;
            let read = read_responses(source, session, &close.pending, &sink);
            let closing = async {
                triggered.await;
                go_away(&close.pending, &sink);
                in_flight.until_cancelled().await;
            };
            close.ended = match select(pin!(read), pin!(closing)).await {
                Either::Left((ended, _)) => ended,
                Either::Right(((), _)) => Ended::Closed,
            };
            drop(close);
        };
        (Self { inner }, driver)
    }

    /// The session in the [`CallId`] of every call this transport makes.
    pub fn session(&self) -> u64 {
        self.inner.session
    }
}

/// Refuses later calls, closes the sink once the calls already sending have
/// sent, and settles the calls waiting for replies as the [`InFlight`]
/// given to [`with_shutdown`](MultiplexedTransport::with_shutdown) says,
/// [`Continue`](InFlight::Continue) without one. Leaves alone the
/// [`Shutdown`] given there, and with it the server. Completes once the
/// driver has.
///
/// The driver does the work, so this completes only while the driver is
/// polled.
impl<Si: RpcSink> Shutdownable for MultiplexedTransport<Si> {
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        self.inner.shutdown.trigger();
        self.inner.closed.wait()
    }
}

/// A session id that another client, or another run of this one, is
/// unlikely to pick.
fn new_session() -> u64 {
    // Each `RandomState` is keyed differently, from a per-process random seed.
    RandomState::new().hash_one(SystemTime::now())
}

impl<Si: RpcSink> Clone for MultiplexedTransport<Si> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<Si: RpcSink> EncodedTransport for MultiplexedTransport<Si> {
    type Format = Si::Format;

    async fn call_encoded(
        &self,
        service: &str,
        method: u32,
        body: Body<Si::Format>,
    ) -> Result<WireResponse<Body<Si::Format>>, TransportError> {
        let (reply_tx, reply) = oneshot::channel();
        let call = {
            let mut pending = self.inner.start_sending()?;
            let number = self.inner.next_call.fetch_add(1, Ordering::Relaxed);
            pending.waiters.insert(number, reply_tx);
            CallId {
                session: self.inner.session,
                number,
            }
        };
        let mut waiting = Waiting {
            pending: &self.inner.pending,
            number: call.number,
            reply,
        };

        let sent = self.inner.send(Some(call), service, method, body).await;
        if let Err(e) = sent {
            // A missing waiter means the driver stopped while this call was
            // sending, which is likely why the send failed, and has already
            // failed the call. Report what it said (`ConnectionClosed`), as
            // every other call waiting at that moment sees. `waiting` removes
            // the waiter otherwise.
            if lock(&self.inner.pending)?
                .waiters
                .contains_key(&call.number)
            {
                return Err(e);
            }
        }

        (&mut waiting.reply)
            .await
            .map_err(|_| TransportError::ConnectionClosed)?
    }

    /// Fails at once if no reply could arrive, as a call would: the
    /// connection is closed, or the server is going away.
    async fn fire_and_forget_encoded(
        &self,
        service: &str,
        method: u32,
        body: Body<Si::Format>,
    ) -> Result<(), TransportError> {
        drop(self.inner.start_sending()?);
        self.inner.send(None, service, method, body).await
    }

    async fn flush_encoded(&self) -> Result<(), TransportError> {
        self.inner.sink.flush().await
    }
}

impl<Si: RpcSink> Inner<Si> {
    /// Admits a request for sending, returning the still-held lock so a call
    /// can register its waiter. Each admitted request must then go through
    /// [`send`](Self::send).
    fn start_sending(&self) -> Result<MutexGuard<'_, Pending<Body<Si::Format>>>, TransportError> {
        let mut pending = lock(&self.pending)?;
        if pending.going_away || self.shutdown.is_triggered() {
            return Err(TransportError::ShuttingDown);
        }
        if pending.closed {
            return Err(TransportError::ConnectionClosed);
        }
        pending.sending += 1;
        Ok(pending)
    }

    async fn send(
        &self,
        call: Option<CallId>,
        service: &str,
        method: u32,
        body: Body<Si::Format>,
    ) -> Result<(), TransportError> {
        let batch = Batch::of(RequestItem {
            call,
            service: service.to_string(),
            method,
            body,
        });
        let _sending = Sending(self);
        self.sink.send(batch).await
    }
}

/// Removes a call's waiter if the call ends without its reply.
struct Waiting<'a, B> {
    pending: &'a Mutex<Pending<B>>,
    number: u64,
    reply: oneshot::Receiver<Reply<B>>,
}

impl<B> Drop for Waiting<'_, B> {
    fn drop(&mut self) {
        if let Ok(mut pending) = lock(self.pending) {
            pending.waiters.remove(&self.number);
        }
    }
}

/// Marks a call's `send` as finished, even if the call is dropped mid-send.
struct Sending<'a, Si: RpcSink>(&'a Inner<Si>);

impl<Si: RpcSink> Drop for Sending<'_, Si> {
    fn drop(&mut self) {
        // A poisoned lock fails every call anyway; the sink no longer matters.
        let Ok(mut pending) = lock(&self.0.pending) else {
            return;
        };
        pending.sending -= 1;
        let close = pending.take_sink_close();
        drop(pending);
        if close {
            self.0.sink.close();
        }
    }
}

enum Ended {
    Closed,
    /// The source gave up on a silent connection.
    Unresponsive,
    /// The source refused its peer.
    Incompatible(Incompatible),
}

/// Hands each reply from `source` to the call waiting for it, until the
/// source fails or closes. Replies for another session, or for no waiting
/// call, are dropped, and so are events and heartbeats.
async fn read_responses<Si: RpcSink, So: RpcSource<Format = Si::Format>>(
    mut source: So,
    session: u64,
    pending: &Mutex<Pending<Body<Si::Format>>>,
    transport: &Weak<Inner<Si>>,
) -> Ended {
    loop {
        let batch = match source.recv().await {
            Ok(batch) => batch,
            Err(SourceError::UndecodableResponse { calls, source }) => {
                let Ok(mut guard) = lock(pending) else {
                    return Ended::Closed;
                };
                let source = SharedError(Arc::from(source));
                for call in calls.iter().filter(|call| call.session == session) {
                    if let Some(tx) = guard.waiters.remove(&call.number) {
                        let _ = tx.send(Err(TransportError::UndecodableResponse {
                            calls: calls.clone(),
                            source: Box::new(source.clone()),
                        }));
                    }
                }
                continue;
            }
            Err(SourceError::Unresponsive) => return Ended::Unresponsive,
            Err(SourceError::Incompatible(why)) => return Ended::Incompatible(why),
            Err(SourceError::Closed | SourceError::Failed(_)) => return Ended::Closed,
        };
        // A poisoned lock stops the driver; `CloseOnDrop` reports it.
        let Ok(mut guard) = lock(pending) else {
            return Ended::Closed;
        };
        let mut close = false;
        for item in batch.items {
            match item {
                OutputItem::Reply(reply) if reply.call.session == session => {
                    if let Some(tx) = guard.waiters.remove(&reply.call.number) {
                        let reply = match reply.payload {
                            WireResponse::ShuttingDown => Err(TransportError::ShuttingDown),
                            payload => Ok(payload),
                        };
                        let _ = tx.send(reply);
                    }
                }
                OutputItem::Control(ControlItem::GoingAway) => {
                    close |= guard.go_away();
                }
                OutputItem::Reply(_)
                | OutputItem::Event(_)
                | OutputItem::Control(ControlItem::Heartbeat) => {}
            }
        }
        drop(guard);
        if let Some(inner) = transport.upgrade().filter(|_| close) {
            inner.sink.close();
        }
    }
}

/// Refuses later requests, as when the server goes away, closing the sink
/// if nothing is sending.
fn go_away<Si: RpcSink>(pending: &Mutex<Pending<Body<Si::Format>>>, transport: &Weak<Inner<Si>>) {
    // A poisoned lock has stopped the driver, which fails every call anyway.
    let Ok(mut guard) = lock(pending) else {
        return;
    };
    let close = guard.go_away();
    drop(guard);
    if let Some(inner) = transport.upgrade().filter(|_| close) {
        inner.sink.close();
    }
}

/// One undecodable batch's error, given to each call the batch held.
#[derive(Clone, Debug)]
struct SharedError(Arc<dyn Error + Send + Sync>);

impl fmt::Display for SharedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl Error for SharedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.0.source()
    }
}

/// Closes the transport when the driver completes or is dropped, whether or
/// not it was ever polled: no response can arrive after that.
struct CloseOnDrop<B> {
    pending: PendingMap<B>,
    /// Why the driver stopped, which the calls waiting are told.
    ended: Ended,
    /// Dropped after `drop` has failed the calls waiting, so a shutdown
    /// completes once they have been told.
    _closer: Closer,
}

impl<B> Drop for CloseOnDrop<B> {
    /// Fails every in-flight call. If the lock is poisoned, the waiters are
    /// still taken out of it, solely to hand each one `LockPoisoned`; there is
    /// no other way to reach them, and they would otherwise wait forever. New
    /// calls see the poison themselves and fail in `call`.
    fn drop(&mut self) {
        let (waiters, poisoned): (Vec<Waiter<B>>, bool) = match self.pending.lock() {
            Ok(mut guard) => {
                guard.closed = true;
                (guard.waiters.drain().map(|(_, tx)| tx).collect(), false)
            }
            Err(poisoned) => {
                let mut guard = poisoned.into_inner();
                (guard.waiters.drain().map(|(_, tx)| tx).collect(), true)
            }
        };
        for tx in waiters {
            let err = match &self.ended {
                _ if poisoned => TransportError::LockPoisoned,
                Ended::Unresponsive => TransportError::Unresponsive,
                Ended::Incompatible(why) => TransportError::Incompatible(why.clone()),
                Ended::Closed => TransportError::ConnectionClosed,
            };
            let _ = tx.send(Err(err));
        }
    }
}

#[cfg(test)]
mod model_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::Bytes;
    use std::time::Duration;
    use tokio::sync::mpsc;

    use crate::frame::{EventItem, ReplyItem};

    type Requests = Batch<RequestItem<Vec<u8>>>;
    type Outputs = Batch<OutputItem<Vec<u8>>>;
    type WireResponse = crate::WireResponse<Vec<u8>>;

    struct ChannelSink(mpsc::UnboundedSender<Requests>);

    impl RpcSink for ChannelSink {
        type Format = Bytes;

        async fn send(&self, batch: Requests) -> Result<(), TransportError> {
            self.0.send(batch).map_err(|_| TransportError::SendError)
        }
    }

    struct ChannelSource(mpsc::UnboundedReceiver<Outputs>);

    impl RpcSource for ChannelSource {
        type Format = Bytes;

        async fn recv(&mut self) -> Result<Outputs, SourceError> {
            self.0.recv().await.ok_or(SourceError::Closed)
        }
    }

    /// A transport over `sink` and `source`, with its driver spawned.
    fn spawned<Si: RpcSink, So: RpcSource<Format = Si::Format>>(
        sink: Si,
        source: So,
    ) -> MultiplexedTransport<Si> {
        let (transport, driver) = MultiplexedTransport::with_driver(sink, source);
        tokio::spawn(driver);
        transport
    }

    /// The call id of the only request in `batch`.
    fn call_of(batch: Requests) -> CallId {
        batch.items[0].call.unwrap()
    }

    fn reply(call: CallId, payload: WireResponse) -> Outputs {
        Batch::of(OutputItem::Reply(ReplyItem { call, payload }))
    }

    fn going_away() -> Outputs {
        Batch::of(OutputItem::Control(ControlItem::GoingAway))
    }

    fn transport() -> (
        MultiplexedTransport<ChannelSink>,
        mpsc::UnboundedReceiver<Requests>,
        mpsc::UnboundedSender<Outputs>,
    ) {
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let (resp_tx, resp_rx) = mpsc::unbounded_channel();
        let t = spawned(ChannelSink(req_tx), ChannelSource(resp_rx));
        (t, req_rx, resp_tx)
    }

    /// Poisons the pending-map mutex by panicking on another thread while
    /// holding it.
    fn poison(pending: &PendingMap<Vec<u8>>) {
        let held = Arc::clone(pending);
        let result = std::thread::spawn(move || {
            let _guard = held.lock().unwrap();
            panic!("poisoning the pending map on purpose");
        })
        .join();
        assert!(result.is_err());
        assert!(pending.is_poisoned());
    }

    /// A call made once the lock is poisoned fails with `LockPoisoned`.
    #[tokio::test]
    async fn call_fails_when_lock_is_poisoned() {
        let (t, _requests, _responses) = transport();
        poison(&t.inner.pending);

        let err = t.call_encoded("Svc", 0, vec![]).await.unwrap_err();
        assert!(matches!(err, TransportError::LockPoisoned), "got {err:?}");
    }

    /// A call already waiting for its response when the lock is poisoned is
    /// failed with `LockPoisoned` once the driver stops, rather than hanging.
    #[tokio::test]
    async fn in_flight_call_fails_when_lock_is_poisoned() {
        let (t, mut requests, responses) = transport();
        let call = tokio::spawn({
            let t = t.clone();
            async move { t.call_encoded("Svc", 0, vec![]).await }
        });
        requests.recv().await.unwrap();

        poison(&t.inner.pending);
        drop(responses);

        let err = tokio::time::timeout(Duration::from_secs(1), call)
            .await
            .expect("in-flight call hung after the lock was poisoned")
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, TransportError::LockPoisoned), "got {err:?}");
    }

    /// Dropping the driver, even one that was never polled, fails the call
    /// waiting on it and every later call instead of leaving them hanging.
    #[tokio::test]
    async fn dropping_the_driver_closes_the_transport() {
        let (req_tx, mut requests) = mpsc::unbounded_channel();
        let (_responses, resp_rx) = mpsc::unbounded_channel();
        let (t, driver) =
            MultiplexedTransport::with_driver(ChannelSink(req_tx), ChannelSource(resp_rx));

        let call = tokio::spawn({
            let t = t.clone();
            async move { t.call_encoded("Svc", 0, vec![]).await }
        });
        requests.recv().await.unwrap();
        drop(driver);

        let err = tokio::time::timeout(Duration::from_secs(1), call)
            .await
            .expect("waiting call hung after the driver was dropped")
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(err, TransportError::ConnectionClosed),
            "got {err:?}"
        );

        let err = t.call_encoded("Svc", 0, vec![]).await.unwrap_err();
        assert!(
            matches!(err, TransportError::ConnectionClosed),
            "got {err:?}"
        );
    }

    /// Drops the transport's driver from inside `send`, then fails the send,
    /// as a TCP send does when the driver stops mid-call.
    struct DropDriverSink(Arc<Mutex<Option<crate::BoxFuture<'static, ()>>>>);

    impl RpcSink for DropDriverSink {
        type Format = Bytes;

        async fn send(&self, _batch: Requests) -> Result<(), TransportError> {
            let driver = self.0.lock().unwrap().take();
            drop(driver);
            Err(TransportError::SendError)
        }
    }

    /// A call whose send fails because the driver stopped meanwhile reports
    /// `ConnectionClosed`, like the other calls the driver failed, rather
    /// than the `SendError` the closed connection caused.
    #[tokio::test]
    async fn send_failing_because_the_driver_stopped_is_connection_closed() {
        let slot = Arc::new(Mutex::new(None));
        let (_responses, resp_rx) = mpsc::unbounded_channel();
        let (t, driver) = MultiplexedTransport::with_driver(
            DropDriverSink(Arc::clone(&slot)),
            ChannelSource(resp_rx),
        );
        *slot.lock().unwrap() = Some(Box::pin(driver));

        let err = t.call_encoded("Svc", 0, vec![]).await.unwrap_err();
        assert!(
            matches!(err, TransportError::ConnectionClosed),
            "got {err:?}"
        );
    }

    #[derive(Debug, PartialEq)]
    enum SinkEvent {
        Sent(u64),
        Closed,
    }

    /// Holds each `send` until the gate opens, and records sends and closes.
    struct GatedSink {
        gate: tokio::sync::watch::Receiver<bool>,
        events: Arc<Mutex<Vec<SinkEvent>>>,
    }

    impl RpcSink for GatedSink {
        type Format = Bytes;

        async fn send(&self, batch: Requests) -> Result<(), TransportError> {
            let _ = self.gate.clone().wait_for(|&open| open).await;
            self.events
                .lock()
                .unwrap()
                .push(SinkEvent::Sent(call_of(batch).number));
            Ok(())
        }

        fn close(&self) {
            self.events.lock().unwrap().push(SinkEvent::Closed);
        }
    }

    async fn until(mut done: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while !done() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("timed out");
    }

    /// Once the server is going away, new calls fail unsent, and the sink
    /// closes only after a call that was already sending has sent.
    #[tokio::test]
    async fn going_away_closes_the_sink_after_calls_already_sending() {
        let (gate, gate_rx) = tokio::sync::watch::channel(false);
        let events = Arc::<Mutex<Vec<SinkEvent>>>::default();
        let (responses, resp_rx) = mpsc::unbounded_channel();
        let sink = GatedSink {
            gate: gate_rx,
            events: Arc::clone(&events),
        };
        let t = spawned(sink, ChannelSource(resp_rx));
        let pending = Arc::clone(&t.inner.pending);

        let sending = tokio::spawn({
            let t = t.clone();
            async move { t.call_encoded("Svc", 0, vec![]).await }
        });
        until(|| pending.lock().unwrap().sending == 1).await;
        responses.send(going_away()).unwrap();
        until(|| pending.lock().unwrap().going_away).await;

        let err = t.call_encoded("Svc", 0, vec![]).await.unwrap_err();
        assert!(matches!(err, TransportError::ShuttingDown), "got {err:?}");
        assert!(events.lock().unwrap().is_empty());

        gate.send_replace(true);
        until(|| events.lock().unwrap().len() == 2).await;
        assert_eq!(
            *events.lock().unwrap(),
            [SinkEvent::Sent(1), SinkEvent::Closed]
        );

        let call = CallId {
            session: t.session(),
            number: 1,
        };
        responses
            .send(reply(call, WireResponse::ShuttingDown))
            .unwrap();
        let err = sending.await.unwrap().unwrap_err();
        assert!(matches!(err, TransportError::ShuttingDown), "got {err:?}");
    }

    fn spawn_call<Si: RpcSink<Format = Bytes>>(
        t: &MultiplexedTransport<Si>,
    ) -> tokio::task::JoinHandle<Result<WireResponse, TransportError>> {
        let t = t.clone();
        tokio::spawn(async move { t.call_encoded("Svc", 0, vec![]).await })
    }

    fn waiter_count<Si: RpcSink>(t: &MultiplexedTransport<Si>) -> usize {
        t.inner.pending.lock().unwrap().waiters.len()
    }

    /// Heartbeats are dropped. A source that gives up on a silent connection
    /// fails the waiting call with `Unresponsive`, and later calls with
    /// `ConnectionClosed`.
    #[tokio::test]
    async fn an_unresponsive_source_fails_the_waiting_calls() {
        let (req_tx, mut requests) = mpsc::unbounded_channel();
        let (responses, resp_rx) = mpsc::unbounded_channel();
        let t = spawned(ChannelSink(req_tx), ResultSource(resp_rx));
        let call = spawn_call(&t);
        requests.recv().await.unwrap();

        let heartbeat = Batch::of(OutputItem::Control(ControlItem::Heartbeat));
        responses.send(Ok(heartbeat)).unwrap();
        responses.send(Err(SourceError::Unresponsive)).unwrap();
        let err = call.await.unwrap().unwrap_err();
        assert!(matches!(err, TransportError::Unresponsive), "got {err:?}");

        let err = t.call_encoded("Svc", 0, vec![]).await.unwrap_err();
        assert!(
            matches!(err, TransportError::ConnectionClosed),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn dropped_call_removes_its_waiter() {
        let (t, mut requests, _responses) = transport();
        let call = spawn_call(&t);
        requests.recv().await.unwrap();
        assert_eq!(waiter_count(&t), 1);

        call.abort();
        let _ = call.await;
        assert_eq!(waiter_count(&t), 0);
    }

    #[tokio::test]
    async fn call_dropped_mid_send_removes_its_waiter() {
        let (_gate, gate_rx) = tokio::sync::watch::channel(false);
        let (_responses, resp_rx) = mpsc::unbounded_channel();
        let sink = GatedSink {
            gate: gate_rx,
            events: Arc::default(),
        };
        let t = spawned(sink, ChannelSource(resp_rx));
        let call = spawn_call(&t);
        until(|| t.inner.pending.lock().unwrap().sending == 1).await;

        call.abort();
        let _ = call.await;
        let pending = t.inner.pending.lock().unwrap();
        assert!(pending.waiters.is_empty());
        assert_eq!(pending.sending, 0);
    }

    #[tokio::test]
    async fn calls_are_numbered_within_the_session() {
        let (t, mut requests, _responses) = transport();
        for number in 1..4 {
            let _call = spawn_call(&t);
            let call = call_of(requests.recv().await.unwrap());
            assert_eq!(call.session, t.session());
            assert_eq!(call.number, number);
        }
        assert_ne!(transport().0.session(), t.session());
    }

    /// Replies for another session, or for a call nobody is waiting for, and
    /// events, are dropped; the call gets only its own reply.
    #[tokio::test]
    async fn stray_replies_and_events_are_dropped() {
        let (t, mut requests, responses) = transport();
        let waiting = spawn_call(&t);
        let call = call_of(requests.recv().await.unwrap());

        let other_session = CallId {
            session: call.session.wrapping_add(1),
            ..call
        };
        let unknown = CallId {
            number: call.number + 100,
            ..call
        };
        let event = Batch::of(OutputItem::Event(EventItem {
            method: 0,
            body: b"event".to_vec(),
        }));
        responses
            .send(reply(other_session, WireResponse::Ok(b"theirs".to_vec())))
            .unwrap();
        responses
            .send(reply(unknown, WireResponse::Ok(b"nobody's".to_vec())))
            .unwrap();
        responses.send(event).unwrap();
        responses
            .send(reply(call, WireResponse::Ok(b"mine".to_vec())))
            .unwrap();

        let got = waiting.await.unwrap().unwrap();
        assert!(
            matches!(got, WireResponse::Ok(ref b) if b == b"mine"),
            "got {got:?}"
        );
    }

    struct ResultSource(mpsc::UnboundedReceiver<Result<Outputs, SourceError>>);

    impl RpcSource for ResultSource {
        type Format = Bytes;

        async fn recv(&mut self) -> Result<Outputs, SourceError> {
            self.0.recv().await.unwrap_or(Err(SourceError::Closed))
        }
    }

    #[tokio::test]
    async fn undecodable_response_fails_only_its_call() {
        let (req_tx, mut requests) = mpsc::unbounded_channel();
        let (responses, resp_rx) = mpsc::unbounded_channel();
        let t = spawned(ChannelSink(req_tx), ResultSource(resp_rx));
        let bad = spawn_call(&t);
        let bad_id = call_of(requests.recv().await.unwrap());
        let good = spawn_call(&t);
        let good_id = call_of(requests.recv().await.unwrap());

        responses
            .send(Err(SourceError::UndecodableResponse {
                calls: vec![bad_id],
                source: "garbled".into(),
            }))
            .unwrap();
        responses
            .send(Ok(reply(good_id, WireResponse::Ok(vec![]))))
            .unwrap();

        let err = bad.await.unwrap().unwrap_err();
        assert!(
            matches!(err, TransportError::UndecodableResponse { ref calls, .. } if calls == &[bad_id]),
            "got {err:?}"
        );
        assert_eq!(err.source().unwrap().to_string(), "garbled");
        let got = good.await.unwrap();
        assert!(matches!(got, Ok(WireResponse::Ok(_))), "got {got:?}");
    }

    struct Shut {
        t: MultiplexedTransport<GatedSink>,
        shutdown: Shutdown,
        driver: tokio::task::JoinHandle<()>,
        events: Arc<Mutex<Vec<SinkEvent>>>,
        responses: mpsc::UnboundedSender<Outputs>,
    }

    /// A transport that shuts down on its own `Shutdown`, over a sink that
    /// sends at once, with its driver spawned.
    fn shut(in_flight: InFlight) -> Shut {
        let (_gate, gate) = tokio::sync::watch::channel(true);
        let events = Arc::<Mutex<Vec<SinkEvent>>>::default();
        let (responses, resp_rx) = mpsc::unbounded_channel();
        let sink = GatedSink {
            gate,
            events: Arc::clone(&events),
        };
        let shutdown = Shutdown::new();
        let (t, driver) = MultiplexedTransport::with_shutdown(
            sink,
            ChannelSource(resp_rx),
            shutdown.clone(),
            in_flight,
        );
        let driver = tokio::spawn(driver);
        Shut {
            t,
            shutdown,
            driver,
            events,
            responses,
        }
    }

    /// Whether `driver` is still running after a moment.
    async fn still_running(driver: &mut tokio::task::JoinHandle<()>) -> bool {
        tokio::time::timeout(Duration::from_millis(20), driver)
            .await
            .is_err()
    }

    fn first_call<Si: RpcSink>(t: &MultiplexedTransport<Si>) -> CallId {
        CallId {
            session: t.session(),
            number: 1,
        }
    }

    /// The transport's own `Shutdown` is held weakly by the one it was given,
    /// so the driver holds it, and still hears the trigger, once every
    /// transport is gone.
    #[tokio::test]
    async fn a_trigger_reaches_the_driver_once_every_transport_is_gone() {
        let Shut {
            t,
            shutdown,
            mut driver,
            responses: _responses,
            ..
        } = shut(InFlight::Cancel);
        drop(t);
        assert!(still_running(&mut driver).await, "the source is open");
        shutdown.trigger();
        tokio::time::timeout(Duration::from_secs(2), driver)
            .await
            .expect("the trigger didn't reach the driver")
            .unwrap();
    }

    /// A local shutdown goes away as the server's `GoingAway` does: later
    /// requests fail unsent, and the sink closes. The calls waiting still get
    /// their replies, and the driver completes once the source closes.
    #[tokio::test]
    async fn continue_lets_waiting_calls_get_their_replies() {
        let mut s = shut(InFlight::Continue);
        let waiting = spawn_call(&s.t);
        until(|| waiter_count(&s.t) == 1).await;
        s.shutdown.trigger();
        until(|| s.events.lock().unwrap().contains(&SinkEvent::Closed)).await;

        let err = s.t.call_encoded("Svc", 0, vec![]).await.unwrap_err();
        assert!(matches!(err, TransportError::ShuttingDown), "got {err:?}");
        let err = s.t.fire_and_forget_encoded("Svc", 0, vec![]).await;
        assert!(
            matches!(err, Err(TransportError::ShuttingDown)),
            "got {err:?}"
        );
        assert!(still_running(&mut s.driver).await, "a call was dropped");

        let call = first_call(&s.t);
        s.responses
            .send(reply(call, WireResponse::Ok(vec![7])))
            .unwrap();
        let got = waiting.await.unwrap();
        assert!(matches!(got, Ok(WireResponse::Ok(_))), "got {got:?}");
        drop(s.responses);
        s.driver.await.unwrap();
    }

    #[tokio::test]
    async fn cancel_fails_waiting_calls_and_completes_the_driver() {
        let s = shut(InFlight::Cancel);
        let waiting = spawn_call(&s.t);
        until(|| waiter_count(&s.t) == 1).await;
        s.shutdown.trigger();

        let got = waiting.await.unwrap();
        assert!(
            matches!(got, Err(TransportError::ConnectionClosed)),
            "got {got:?}"
        );
        // Though the source is still open and the transport still held.
        tokio::time::timeout(Duration::from_secs(1), s.driver)
            .await
            .expect("the driver kept running")
            .unwrap();
        let err = s.t.call_encoded("Svc", 0, vec![]).await.unwrap_err();
        assert!(matches!(err, TransportError::ShuttingDown), "got {err:?}");
    }

    #[tokio::test]
    async fn grace_fails_waiting_calls_at_the_deadline() {
        let (end, ended) = tokio::sync::watch::channel(false);
        let in_flight = InFlight::grace(move || {
            let mut ended = ended.clone();
            async move {
                let _ = ended.wait_for(|&ended| ended).await;
            }
        });
        let mut s = shut(in_flight);
        let waiting = spawn_call(&s.t);
        until(|| waiter_count(&s.t) == 1).await;
        s.shutdown.trigger();
        assert!(
            still_running(&mut s.driver).await,
            "cancelled before the deadline"
        );
        assert_eq!(waiter_count(&s.t), 1);

        end.send_replace(true);
        let got = waiting.await.unwrap();
        assert!(
            matches!(got, Err(TransportError::ConnectionClosed)),
            "got {got:?}"
        );
        s.driver.await.unwrap();
    }

    #[tokio::test]
    async fn grace_lets_calls_answered_in_time_finish() {
        let (_end, ended) = tokio::sync::watch::channel(false);
        let in_flight = InFlight::grace(move || {
            let mut ended = ended.clone();
            async move {
                let _ = ended.wait_for(|&ended| ended).await;
            }
        });
        let s = shut(in_flight);
        let waiting = spawn_call(&s.t);
        until(|| waiter_count(&s.t) == 1).await;
        s.shutdown.trigger();
        let call = first_call(&s.t);
        s.responses
            .send(reply(call, WireResponse::Ok(vec![7])))
            .unwrap();
        let got = waiting.await.unwrap();
        assert!(matches!(got, Ok(WireResponse::Ok(_))), "got {got:?}");
    }
}
