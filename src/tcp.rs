use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpStream, ToSocketAddrs},
    sync::{mpsc, oneshot},
};
use crate::{
    WireResponse,
    error::TransportError,
    frame::{RequestFrame, ResponseFrame},
    framing::read_frame,
    transport::Transport,
};

type PendingMap = Arc<Mutex<HashMap<u32, oneshot::Sender<Result<WireResponse, TransportError>>>>>;

/// A TCP-based [`Transport`] with request multiplexing.
///
/// A single persistent connection is shared across all concurrent calls.
/// Each call is assigned a unique ID and matched to its response by the
/// background reader task.
#[derive(Clone)]
pub struct TcpTransport {
    inner: Arc<TcpInner>,
}

struct TcpInner {
    /// Channel into the background writer task. Payload is a fully framed
    /// (length-prefixed) byte sequence ready to write to the socket.
    write_tx: mpsc::UnboundedSender<Vec<u8>>,
    pending: PendingMap,
    next_id: AtomicU32,
}

impl TcpTransport {
    pub async fn connect(addr: impl ToSocketAddrs) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        let (mut read_half, mut write_half) = stream.into_split();

        let (write_tx, mut write_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_for_writer = Arc::clone(&pending);
        let pending_for_reader = Arc::clone(&pending);

        // Writer task — pulls pre-framed bytes and sends them in order.
        tokio::spawn(async move {
            while let Some(frame) = write_rx.recv().await {
                if write_half.write_all(&frame).await.is_err() {
                    break;
                }
            }
            drain_pending(
                &pending_for_writer,
                Err(TransportError::ConnectionClosed),
            );
        });

        // Reader task — parses response frames and resolves pending calls.
        tokio::spawn(async move {
            loop {
                let bytes = match read_frame(&mut read_half).await {
                    Ok(b) => b,
                    Err(_) => break,
                };
                let frame: ResponseFrame = match postcard::from_bytes(&bytes) {
                    Ok(f) => f,
                    Err(_) => continue,
                };
                let tx = pending_for_reader.lock().unwrap().remove(&frame.id);
                if let Some(tx) = tx {
                    let _ = tx.send(Ok(frame.payload));
                }
            }
            drain_pending(
                &pending_for_reader,
                Err(TransportError::ConnectionClosed),
            );
        });

        Ok(TcpTransport {
            inner: Arc::new(TcpInner {
                write_tx,
                pending,
                next_id: AtomicU32::new(1),
            }),
        })
    }
}

impl Transport for TcpTransport {
    fn call(
        &self,
        service: &'static str,
        method: &'static str,
        payload: Vec<u8>,
    ) -> impl std::future::Future<Output = Result<WireResponse, TransportError>> + Send + '_ {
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
            let encoded = postcard::to_allocvec(&frame)?;

            // Pre-frame: length prefix + data so the writer task does one send.
            let mut framed = Vec::with_capacity(4 + encoded.len());
            framed.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
            framed.extend_from_slice(&encoded);

            self.inner
                .write_tx
                .send(framed)
                .map_err(|_| TransportError::SendError)?;

            reply_rx
                .await
                .map_err(|_| TransportError::ConnectionClosed)?
        }
    }
}

fn drain_pending(pending: &PendingMap, result: Result<WireResponse, TransportError>) {
    // `result` is not Clone, so we send the error to each waiter individually.
    let waiters: Vec<_> = pending.lock().unwrap().drain().map(|(_, tx)| tx).collect();
    for tx in waiters {
        // We can only send the same value if it were Clone; instead send
        // ConnectionClosed for each.
        let _ = tx.send(Err(TransportError::ConnectionClosed));
    }
    drop(result); // suppress "unused" warning
}
