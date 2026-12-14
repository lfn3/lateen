use crate::{
    CallError, WireResponse, codec,
    error::TransportError,
    frame::{RequestFrame, ResponseFrame},
    transport::{RpcSink, RpcSource, ServiceRequest, Transport},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard, Weak,
        atomic::{AtomicU32, Ordering},
    },
};
use tokio::sync::oneshot;

type Waiter = oneshot::Sender<Result<WireResponse, TransportError>>;

/// In-flight calls awaiting a response, plus whether the driver has stopped.
/// Both live under one lock so a call can never register after the driver's
/// final drain.
#[derive(Default)]
struct Pending {
    waiters: HashMap<u32, Waiter>,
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

impl Pending {
    /// Whether to close the sink now; true at most once.
    fn take_sink_close(&mut self) -> bool {
        let close = self.going_away && self.sending == 0 && !self.sink_closed;
        self.sink_closed |= close;
        close
    }
}

type PendingMap = Arc<Mutex<Pending>>;

/// Locks the pending map, failing with [`TransportError::LockPoisoned`] if
/// another thread panicked while holding it.
fn lock(pending: &Mutex<Pending>) -> Result<MutexGuard<'_, Pending>, TransportError> {
    pending.lock().map_err(|_| TransportError::LockPoisoned)
}

/// A [`Transport`] that handles request multiplexing over any [`RpcSink`] +
/// [`RpcSource`] pair.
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
    pending: PendingMap,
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
    pub fn new<So: RpcSource>(sink: Si, source: So) -> Self {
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
    /// on one task. It completes when `source` fails or closes.
    ///
    /// Once the driver completes or is dropped, every call still waiting
    /// fails with [`TransportError::ConnectionClosed`], and so does every
    /// later call.
    ///
    /// When the server says it is shutting down, calls already sent still get
    /// their answers, but later calls fail with
    /// [`TransportError::ShuttingDown`] without being sent, and the sink is
    /// [closed](RpcSink::close) once the calls already sending have sent.
    pub fn with_driver<So: RpcSource>(sink: Si, source: So) -> (Self, impl Future<Output = ()>) {
        let pending: PendingMap = Arc::default();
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

impl<Si: RpcSink> Transport for MultiplexedTransport<Si> {
    async fn call<R: ServiceRequest>(&self, req: R) -> Result<R::Response, CallError<!>> {
        let payload = codec::encode_request(&req)?;
        let wire = self.call_encoded(R::SERVICE, payload).await?;
        codec::decode_reply(wire)
    }

    /// Fails at once if no reply could arrive, as a call would: the
    /// connection is closed, or the server is going away.
    async fn fire_and_forget<R: ServiceRequest>(&self, req: R) -> Result<(), TransportError> {
        let payload = postcard::to_allocvec(&req)?;
        self.fire_and_forget_encoded(R::SERVICE, payload).await
    }

    async fn flush(&self) -> Result<(), TransportError> {
        self.inner.sink.flush().await
    }
}

impl<Si: RpcSink> MultiplexedTransport<Si> {
    /// Sends a request already encoded with
    /// [`codec::encode_request`] and returns the server's reply, still
    /// encoded.
    pub async fn call_encoded(
        &self,
        service: &str,
        payload: Vec<u8>,
    ) -> Result<WireResponse, TransportError> {
        let id = self.inner.next_call_id();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.inner.start_sending(Some((id, reply_tx)))?;

        let sent = self.inner.send(Some(id), service, payload).await;
        if let Err(e) = sent {
            // A missing waiter means the driver stopped while this call was
            // sending, which is likely why the send failed, and has already
            // failed the call. Report what it said (`ConnectionClosed`), as
            // every other call waiting at that moment sees.
            if lock(&self.inner.pending)?.waiters.remove(&id).is_some() {
                return Err(e);
            }
        }

        reply_rx
            .await
            .map_err(|_| TransportError::ConnectionClosed)?
    }

    /// Sends a fire-and-forget request already encoded with
    /// [`codec::encode_request`], as [`Transport::fire_and_forget`] does.
    pub async fn fire_and_forget_encoded(
        &self,
        service: &str,
        payload: Vec<u8>,
    ) -> Result<(), TransportError> {
        self.inner.start_sending(None)?;
        self.inner.send(None, service, payload).await
    }
}

impl<Si: RpcSink> Inner<Si> {
    fn next_call_id(&self) -> u32 {
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id != ResponseFrame::CONNECTION_ID {
                return id;
            }
        }
    }

    /// Admits a request for sending, registering its waiter if it is a call.
    /// Each admitted request must then go through [`send`](Self::send).
    fn start_sending(&self, waiter: Option<(u32, Waiter)>) -> Result<(), TransportError> {
        let mut pending = lock(&self.pending)?;
        if pending.going_away {
            return Err(TransportError::ShuttingDown);
        }
        if pending.closed {
            return Err(TransportError::ConnectionClosed);
        }
        if let Some((id, tx)) = waiter {
            pending.waiters.insert(id, tx);
        }
        pending.sending += 1;
        Ok(())
    }

    async fn send(
        &self,
        id: Option<u32>,
        service: &str,
        payload: Vec<u8>,
    ) -> Result<(), TransportError> {
        let frame = RequestFrame {
            id,
            service: service.to_string(),
            payload,
        };
        let _sending = Sending(self);
        self.sink.send(frame).await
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
async fn read_responses<Si: RpcSink, So: RpcSource>(
    mut source: So,
    pending: &Mutex<Pending>,
    transport: &Weak<Inner<Si>>,
) {
    while let Ok(frame) = source.recv().await {
        // A poisoned lock stops the driver; `CloseOnDrop` reports it.
        let Ok(mut guard) = lock(pending) else { break };
        if frame.id == ResponseFrame::CONNECTION_ID {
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
struct CloseOnDrop(PendingMap);

impl Drop for CloseOnDrop {
    /// Fails every in-flight call. If the lock is poisoned, the waiters are
    /// still taken out of it, solely to hand each one `LockPoisoned`; there is
    /// no other way to reach them, and they would otherwise wait forever. New
    /// calls see the poison themselves and fail in `call`.
    fn drop(&mut self) {
        let (waiters, poisoned): (Vec<Waiter>, bool) = match self.0.lock() {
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
    use crate::frame::ResponseFrame;
    use std::time::Duration;
    use tokio::sync::mpsc;

    struct ChannelSink(mpsc::UnboundedSender<RequestFrame>);

    impl RpcSink for ChannelSink {
        async fn send(&self, frame: RequestFrame) -> Result<(), TransportError> {
            self.0.send(frame).map_err(|_| TransportError::SendError)
        }
    }

    struct ChannelSource(mpsc::UnboundedReceiver<ResponseFrame>);

    impl RpcSource for ChannelSource {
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
    fn poison(pending: &PendingMap) {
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

        let err = t.call_encoded("Svc", vec![]).await.unwrap_err();
        assert!(matches!(err, TransportError::LockPoisoned), "got {err:?}");
    }

    /// A call already waiting for its response when the lock is poisoned is
    /// failed with `LockPoisoned` once the driver stops, rather than hanging.
    #[tokio::test]
    async fn in_flight_call_fails_when_lock_is_poisoned() {
        let (t, mut requests, responses) = transport();
        let call = tokio::spawn({
            let t = t.clone();
            async move { t.call_encoded("Svc", vec![]).await }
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
            async move { t.call_encoded("Svc", vec![]).await }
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

        let err = t.call_encoded("Svc", vec![]).await.unwrap_err();
        assert!(
            matches!(err, TransportError::ConnectionClosed),
            "got {err:?}"
        );
    }

    /// Drops the transport's driver from inside `send`, then fails the send,
    /// as a TCP send does when the driver stops mid-call.
    struct DropDriverSink(Arc<Mutex<Option<crate::BoxFuture<'static, ()>>>>);

    impl RpcSink for DropDriverSink {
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

        let err = t.call_encoded("Svc", vec![]).await.unwrap_err();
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
            async move { t.call_encoded("Svc", vec![]).await }
        });
        until(|| pending.lock().unwrap().sending == 1).await;
        responses.send(ResponseFrame::GOING_AWAY).unwrap();
        until(|| pending.lock().unwrap().going_away).await;

        let err = t.call_encoded("Svc", vec![]).await.unwrap_err();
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
}
