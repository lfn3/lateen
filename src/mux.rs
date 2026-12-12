use crate::{
    WireResponse,
    error::TransportError,
    frame::RequestFrame,
    transport::{RpcSink, RpcSource, Transport},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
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

/// Locks the pending map, recovering it if the mutex is poisoned.
///
/// Every critical section is a single map insert/remove/drain or flag write,
/// so a panic while holding the lock cannot leave `Pending` half-updated; the
/// data is still consistent and safe to keep using.
fn lock(pending: &Mutex<Pending>) -> MutexGuard<'_, Pending> {
    pending.lock().unwrap_or_else(PoisonError::into_inner)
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
            let mut pending = lock(&self.inner.pending);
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
            lock(&self.inner.pending).waiters.remove(&id);
            return Err(e);
        }

        reply_rx
            .await
            .map_err(|_| TransportError::ConnectionClosed)?
    }
}

async fn reader_task<So: RpcSource>(mut source: So, pending: PendingMap) {
    while let Ok(frame) = source.recv().await {
        if let Some(tx) = lock(&pending).waiters.remove(&frame.id) {
            let _ = tx.send(Ok(frame.payload));
        }
    }
    let waiters: Vec<_> = {
        let mut pending = lock(&pending);
        pending.closed = true;
        pending.waiters.drain().map(|(_, tx)| tx).collect()
    };
    for tx in waiters {
        let _ = tx.send(Err(TransportError::ConnectionClosed));
    }
}
