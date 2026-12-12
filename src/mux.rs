use crate::{
    WireResponse,
    error::TransportError,
    frame::RequestFrame,
    transport::{RpcSink, RpcSource, Transport},
};
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
};
use tokio::sync::oneshot;

type PendingMap = Arc<Mutex<HashMap<u32, oneshot::Sender<Result<WireResponse, TransportError>>>>>;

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
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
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
    fn call(
        &self,
        service: &'static str,
        method: &'static str,
        payload: Vec<u8>,
    ) -> impl Future<Output = Result<WireResponse, TransportError>> + Send + '_ {
        async move {
            let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
            let (reply_tx, reply_rx) = oneshot::channel();
            self.inner.pending.lock().unwrap().insert(id, reply_tx);

            let frame = RequestFrame {
                id,
                service: service.to_string(),
                method: method.to_string(),
                payload,
            };

            if let Err(e) = self.inner.sink.send(frame).await {
                self.inner.pending.lock().unwrap().remove(&id);
                return Err(e);
            }

            reply_rx
                .await
                .map_err(|_| TransportError::ConnectionClosed)?
        }
    }
}

async fn reader_task<So: RpcSource>(mut source: So, pending: PendingMap) {
    loop {
        match source.recv().await {
            Ok(frame) => {
                if let Some(tx) = pending.lock().unwrap().remove(&frame.id) {
                    let _ = tx.send(Ok(frame.payload));
                }
            }
            Err(_) => break,
        }
    }
    let waiters: Vec<_> = pending.lock().unwrap().drain().map(|(_, tx)| tx).collect();
    for tx in waiters {
        let _ = tx.send(Err(TransportError::ConnectionClosed));
    }
}
