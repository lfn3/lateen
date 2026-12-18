use crate::{
    WireResponse,
    error::TransportError,
    frame::{CONNECTION_ID, RequestFrame},
    transport::{Body, EncodedTransport, RpcSink, RpcSource},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard, Weak,
        atomic::{AtomicU32, Ordering},
    },
};
use tokio::sync::oneshot;

type Reply<B> = Result<WireResponse<B>, TransportError>;
type Waiter<B> = oneshot::Sender<Reply<B>>;

/// In-flight calls awaiting a response, plus whether the driver has stopped.
/// Both live under one lock so a call can never register after the driver's
/// final drain.
struct Pending<B> {
    waiters: HashMap<u32, Waiter<B>>,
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
/// Assigns a correlation ID to each in-flight call and routes responses back
/// to their caller from a driver future that reads `source`. The sink and
/// source can use different framing strategies — only the multiplexing logic
/// is shared here.
pub struct MultiplexedTransport<Si: RpcSink> {
    inner: Arc<Inner<Si>>,
}

struct Inner<Si: RpcSink> {
    sink: Si,
    pending: PendingMap<Body<Si::Format>>,
    next_id: AtomicU32,
}

impl<Si: RpcSink> MultiplexedTransport<Si> {
    /// Creates a transport and spawns its driver onto the current tokio
    /// runtime. See [`with_driver`](Self::with_driver) to run the driver
    /// yourself.
    ///
    /// # Panics
    ///
    /// Panics if called outside a tokio runtime.
    pub fn new<So: RpcSource<Format = Si::Format>>(sink: Si, source: So) -> Self {
        let (transport, driver) = Self::with_driver(sink, source);
        tokio::spawn(driver);
        transport
    }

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
    /// later call.
    ///
    /// When the server says it is shutting down, calls already sent still get
    /// their answers, but later calls fail with
    /// [`TransportError::ShuttingDown`] without being sent, and the sink is
    /// [closed](RpcSink::close) once the calls already sending have sent.
    pub fn with_driver<So: RpcSource<Format = Si::Format>>(
        sink: Si,
        source: So,
    ) -> (Self, impl Future<Output = ()>) {
        let pending: PendingMap<Body<Si::Format>> = Arc::default();
        let inner = Arc::new(Inner {
            sink,
            pending: Arc::clone(&pending),
            next_id: AtomicU32::new(1),
        });
        // Weak, so that dropping every transport still drops the sink.
        let sink = Arc::downgrade(&inner);
        let close = CloseOnDrop(pending);
        let driver = async move {
            read_responses(source, &close.0, &sink).await;
            drop(close);
        };
        (Self { inner }, driver)
    }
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
        let id = {
            let mut pending = self.inner.start_sending()?;
            let id = self.inner.next_call_id(&pending.waiters);
            pending.waiters.insert(id, reply_tx);
            id
        };
        let mut waiting = Waiting {
            pending: &self.inner.pending,
            id,
            reply,
        };

        let sent = self.inner.send(Some(id), service, method, body).await;
        if let Err(e) = sent {
            // A missing waiter means the driver stopped while this call was
            // sending, which is likely why the send failed, and has already
            // failed the call. Report what it said (`ConnectionClosed`), as
            // every other call waiting at that moment sees. `waiting` removes
            // the waiter otherwise.
            if lock(&self.inner.pending)?.waiters.contains_key(&id) {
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
    /// Skips ids a waiting call still holds, which the counter reaches again
    /// once it wraps.
    fn next_call_id(&self, waiters: &HashMap<u32, Waiter<Body<Si::Format>>>) -> u32 {
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id != CONNECTION_ID && !waiters.contains_key(&id) {
                return id;
            }
        }
    }

    /// Admits a request for sending, returning the still-held lock so a call
    /// can register its waiter. Each admitted request must then go through
    /// [`send`](Self::send).
    fn start_sending(&self) -> Result<MutexGuard<'_, Pending<Body<Si::Format>>>, TransportError> {
        let mut pending = lock(&self.pending)?;
        if pending.going_away {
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
        id: Option<u32>,
        service: &str,
        method: u32,
        body: Body<Si::Format>,
    ) -> Result<(), TransportError> {
        let frame = RequestFrame {
            id,
            service: service.to_string(),
            method,
            body,
        };
        let _sending = Sending(self);
        self.sink.send(frame).await
    }
}

/// Removes a call's waiter if the call ends without its reply.
struct Waiting<'a, B> {
    pending: &'a Mutex<Pending<B>>,
    id: u32,
    reply: oneshot::Receiver<Reply<B>>,
}

impl<B> Drop for Waiting<'_, B> {
    fn drop(&mut self) {
        self.reply.close();
        let Ok(mut pending) = lock(self.pending) else {
            return;
        };
        // Once answered, the id may belong to a newer call; only a closed
        // waiter is this one.
        if pending.waiters.get(&self.id).is_some_and(Waiter::is_closed) {
            pending.waiters.remove(&self.id);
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

/// Hands each response from `source` to the call waiting for it, until the
/// source fails or closes.
async fn read_responses<Si: RpcSink, So: RpcSource<Format = Si::Format>>(
    mut source: So,
    pending: &Mutex<Pending<Body<Si::Format>>>,
    transport: &Weak<Inner<Si>>,
) {
    loop {
        let frame = match source.recv().await {
            Ok(frame) => frame,
            Err(TransportError::UndecodableResponse { id, source }) => {
                let Ok(mut guard) = lock(pending) else { break };
                if let Some(tx) = guard.waiters.remove(&id) {
                    let _ = tx.send(Err(TransportError::UndecodableResponse { id, source }));
                }
                continue;
            }
            Err(_) => break,
        };
        // A poisoned lock stops the driver; `CloseOnDrop` reports it.
        let Ok(mut guard) = lock(pending) else { break };
        if frame.id == CONNECTION_ID {
            if matches!(frame.payload, WireResponse::ShuttingDown) {
                guard.going_away = true;
                let close = guard.take_sink_close();
                drop(guard);
                if let Some(inner) = transport.upgrade().filter(|_| close) {
                    inner.sink.close();
                }
            }
            continue;
        }
        if let Some(tx) = guard.waiters.remove(&frame.id) {
            let reply = match frame.payload {
                WireResponse::ShuttingDown => Err(TransportError::ShuttingDown),
                payload => Ok(payload),
            };
            let _ = tx.send(reply);
        }
    }
}

/// Closes the transport when the driver completes or is dropped, whether or
/// not it was ever polled: no response can arrive after that.
struct CloseOnDrop<B>(PendingMap<B>);

impl<B> Drop for CloseOnDrop<B> {
    /// Fails every in-flight call. If the lock is poisoned, the waiters are
    /// still taken out of it, solely to hand each one `LockPoisoned`; there is
    /// no other way to reach them, and they would otherwise wait forever. New
    /// calls see the poison themselves and fail in `call`.
    fn drop(&mut self) {
        let (waiters, poisoned): (Vec<Waiter<B>>, bool) = match self.0.lock() {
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
            let err = if poisoned {
                TransportError::LockPoisoned
            } else {
                TransportError::ConnectionClosed
            };
            let _ = tx.send(Err(err));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::Bytes;
    use std::time::Duration;
    use tokio::sync::mpsc;

    type RequestFrame = crate::frame::RequestFrame<Vec<u8>>;
    type ResponseFrame = crate::frame::ResponseFrame<Vec<u8>>;
    type WireResponse = crate::WireResponse<Vec<u8>>;

    struct ChannelSink(mpsc::UnboundedSender<RequestFrame>);

    impl RpcSink for ChannelSink {
        type Format = Bytes;

        async fn send(&self, frame: RequestFrame) -> Result<(), TransportError> {
            self.0.send(frame).map_err(|_| TransportError::SendError)
        }
    }

    struct ChannelSource(mpsc::UnboundedReceiver<ResponseFrame>);

    impl RpcSource for ChannelSource {
        type Format = Bytes;

        async fn recv(&mut self) -> Result<ResponseFrame, TransportError> {
            self.0.recv().await.ok_or(TransportError::ConnectionClosed)
        }
    }

    fn transport() -> (
        MultiplexedTransport<ChannelSink>,
        mpsc::UnboundedReceiver<RequestFrame>,
        mpsc::UnboundedSender<ResponseFrame>,
    ) {
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let (resp_tx, resp_rx) = mpsc::unbounded_channel();
        let t = MultiplexedTransport::new(ChannelSink(req_tx), ChannelSource(resp_rx));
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

        async fn send(&self, _frame: RequestFrame) -> Result<(), TransportError> {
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
        Sent(u32),
        Closed,
    }

    /// Holds each `send` until the gate opens, and records sends and closes.
    struct GatedSink {
        gate: tokio::sync::watch::Receiver<bool>,
        events: Arc<Mutex<Vec<SinkEvent>>>,
    }

    impl RpcSink for GatedSink {
        type Format = Bytes;

        async fn send(&self, frame: RequestFrame) -> Result<(), TransportError> {
            let _ = self.gate.clone().wait_for(|&open| open).await;
            self.events
                .lock()
                .unwrap()
                .push(SinkEvent::Sent(frame.id.unwrap()));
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
        let t = MultiplexedTransport::new(sink, ChannelSource(resp_rx));
        let pending = Arc::clone(&t.inner.pending);

        let sending = tokio::spawn({
            let t = t.clone();
            async move { t.call_encoded("Svc", 0, vec![]).await }
        });
        until(|| pending.lock().unwrap().sending == 1).await;
        responses.send(ResponseFrame::GOING_AWAY).unwrap();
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

        let refusal = ResponseFrame {
            id: 1,
            payload: WireResponse::ShuttingDown,
        };
        responses.send(refusal).unwrap();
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
        let t = MultiplexedTransport::new(sink, ChannelSource(resp_rx));
        let call = spawn_call(&t);
        until(|| t.inner.pending.lock().unwrap().sending == 1).await;

        call.abort();
        let _ = call.await;
        let pending = t.inner.pending.lock().unwrap();
        assert!(pending.waiters.is_empty());
        assert_eq!(pending.sending, 0);
    }

    #[tokio::test]
    async fn wrapped_ids_skip_calls_still_waiting() {
        let (t, mut requests, responses) = transport();
        let first = spawn_call(&t);
        assert_eq!(requests.recv().await.unwrap().id, Some(1));

        t.inner.next_id.store(u32::MAX, Ordering::Relaxed);
        for expected in [u32::MAX, 2] {
            let _later = spawn_call(&t);
            assert_eq!(requests.recv().await.unwrap().id, Some(expected));
        }

        let reply = ResponseFrame {
            id: 1,
            payload: WireResponse::Ok(b"first".to_vec()),
        };
        responses.send(reply).unwrap();
        let got = first.await.unwrap().unwrap();
        assert!(
            matches!(got, WireResponse::Ok(ref b) if b == b"first"),
            "got {got:?}"
        );
    }

    struct ResultSource(mpsc::UnboundedReceiver<Result<ResponseFrame, TransportError>>);

    impl RpcSource for ResultSource {
        type Format = Bytes;

        async fn recv(&mut self) -> Result<ResponseFrame, TransportError> {
            self.0
                .recv()
                .await
                .unwrap_or(Err(TransportError::ConnectionClosed))
        }
    }

    #[tokio::test]
    async fn undecodable_response_fails_only_its_call() {
        let (req_tx, mut requests) = mpsc::unbounded_channel();
        let (responses, resp_rx) = mpsc::unbounded_channel();
        let t = MultiplexedTransport::new(ChannelSink(req_tx), ResultSource(resp_rx));
        let bad = spawn_call(&t);
        let bad_id = requests.recv().await.unwrap().id.unwrap();
        let good = spawn_call(&t);
        let good_id = requests.recv().await.unwrap().id.unwrap();

        responses
            .send(Err(TransportError::UndecodableResponse {
                id: bad_id,
                source: "garbled".into(),
            }))
            .unwrap();
        let reply = ResponseFrame {
            id: good_id,
            payload: WireResponse::Ok(vec![]),
        };
        responses.send(Ok(reply)).unwrap();

        let err = bad.await.unwrap().unwrap_err();
        assert!(
            matches!(err, TransportError::UndecodableResponse { id, .. } if id == bad_id),
            "got {err:?}"
        );
        let got = good.await.unwrap();
        assert!(matches!(got, Ok(WireResponse::Ok(_))), "got {got:?}");
    }
}
