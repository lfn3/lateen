use crate::{
    WireResponse,
    error::TransportError,
    frame::RequestFrame,
    transport::{RpcSink, RpcSource, Transport},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU32, Ordering},
    },
};
use tokio::sync::oneshot;

type Waiter = oneshot::Sender<Result<WireResponse, TransportError>>;

/// In-flight calls awaiting a response, plus whether the reader task has
/// exited. Both live under one lock so a call can never register after the
/// reader's final drain.
#[derive(Default)]
struct Pending {
    waiters: HashMap<u32, Waiter>,
    /// Set by the reader task when the source fails. Once set, no response
    /// will ever arrive, so new calls fail immediately.
    closed: bool,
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
/// to their caller via a background reader task. The sink and source can use
/// different framing strategies — only the multiplexing logic is shared here.
pub struct MultiplexedTransport<Si: RpcSink> {
    inner: Arc<Inner<Si>>,
}

struct Inner<Si: RpcSink> {
    sink: Si,
    pending: PendingMap,
    next_id: AtomicU32,
}

impl<Si: RpcSink> MultiplexedTransport<Si> {
    pub fn new<So: RpcSource>(sink: Si, source: So) -> Self {
        let pending: PendingMap = Arc::default();
        tokio::spawn(reader_task(source, Arc::clone(&pending)));
        Self {
            inner: Arc::new(Inner {
                sink,
                pending,
                next_id: AtomicU32::new(1),
            }),
        }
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
    async fn call(
        &self,
        service: &'static str,
        method: &'static str,
        payload: Vec<u8>,
    ) -> Result<WireResponse, TransportError> {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        let (reply_tx, reply_rx) = oneshot::channel();
        {
            let mut pending = lock(&self.inner.pending)?;
            if pending.closed {
                return Err(TransportError::ConnectionClosed);
            }
            pending.waiters.insert(id, reply_tx);
        }

        let frame = RequestFrame {
            id,
            service: service.to_string(),
            method: method.to_string(),
            payload,
        };

        if let Err(e) = self.inner.sink.send(frame).await {
            lock(&self.inner.pending)?.waiters.remove(&id);
            return Err(e);
        }

        reply_rx
            .await
            .map_err(|_| TransportError::ConnectionClosed)?
    }
}

async fn reader_task<So: RpcSource>(mut source: So, pending: PendingMap) {
    while let Ok(frame) = source.recv().await {
        // A poisoned lock stops the reader; the drain below reports it.
        let Ok(mut guard) = lock(&pending) else { break };
        if let Some(tx) = guard.waiters.remove(&frame.id) {
            let _ = tx.send(Ok(frame.payload));
        }
    }

    // Fail every in-flight call. If the lock is poisoned, the waiters are
    // still taken out of it, solely to hand each one `LockPoisoned`; there is
    // no other way to reach them, and they would otherwise wait forever. New
    // calls see the poison themselves and fail in `call`.
    let (waiters, poisoned): (Vec<Waiter>, bool) = match pending.lock() {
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

        let err = t.call("Svc", "m", vec![]).await.unwrap_err();
        assert!(matches!(err, TransportError::LockPoisoned), "got {err:?}");
    }

    /// A call already waiting for its response when the lock is poisoned is
    /// failed with `LockPoisoned` once the reader stops, rather than hanging.
    #[tokio::test]
    async fn in_flight_call_fails_when_lock_is_poisoned() {
        let (t, mut requests, responses) = transport();
        let call = tokio::spawn({
            let t = t.clone();
            async move { t.call("Svc", "m", vec![]).await }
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
}
