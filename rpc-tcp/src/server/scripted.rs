//! A connection whose client side the test scripts: it pushes frames to the
//! server and closes its sending side when it chooses, and sees each frame
//! the server writes, with when it was written, and how the server closed.

use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::Instant,
};

/// What crossed the connection, and when, measured from when it was made.
pub(super) struct Wire {
    start: Instant,
    inbound: VecDeque<u8>,
    inbound_closed: bool,
    reader: Option<Waker>,
    outbound: Vec<u8>,
    /// Each whole frame the server wrote, without its length prefix.
    pub frames: Vec<(Duration, Vec<u8>)>,
    /// When the server shut its writing side down.
    pub shut_down: Option<Duration>,
    /// When the server dropped the connection.
    pub dropped: Option<Duration>,
}

impl Wire {
    fn now(&self) -> Duration {
        self.start.elapsed()
    }
}

/// The test's end of a [`ServerIo`]. Make both inside the runtime that will
/// run the server, whose clock they read.
#[derive(Clone)]
pub(super) struct Client(Arc<Mutex<Wire>>);

impl Client {
    pub fn new() -> (Self, ServerIo) {
        let wire = Arc::new(Mutex::new(Wire {
            start: Instant::now(),
            inbound: VecDeque::new(),
            inbound_closed: false,
            reader: None,
            outbound: Vec::new(),
            frames: Vec::new(),
            shut_down: None,
            dropped: None,
        }));
        (Self(Arc::clone(&wire)), ServerIo(wire))
    }

    /// Sends `payload` as one frame.
    pub fn send(&self, payload: &[u8]) {
        let len = u32::try_from(payload.len()).unwrap().to_be_bytes();
        self.push(|wire| wire.inbound.extend(len.iter().chain(payload)));
    }

    /// Closes the client's sending side: the server reads to the end.
    pub fn close(&self) {
        self.push(|wire| wire.inbound_closed = true);
    }

    pub fn wire(&self) -> std::sync::MutexGuard<'_, Wire> {
        self.0.lock().unwrap()
    }

    fn push(&self, change: impl FnOnce(&mut Wire)) {
        let mut wire = self.wire();
        assert!(!wire.inbound_closed, "sent after closing");
        change(&mut wire);
        if let Some(reader) = wire.reader.take() {
            reader.wake();
        }
    }
}

/// The server's end of the connection. Writes are always accepted at once.
pub(super) struct ServerIo(Arc<Mutex<Wire>>);

impl AsyncRead for ServerIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut wire = self.0.lock().unwrap();
        if wire.inbound.is_empty() && !wire.inbound_closed {
            wire.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = buf.remaining().min(wire.inbound.len());
        let bytes: Vec<u8> = wire.inbound.drain(..n).collect();
        buf.put_slice(&bytes);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for ServerIo {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut wire = self.0.lock().unwrap();
        wire.outbound.extend_from_slice(buf);
        // Frames are cut as they complete, so each carries its own time.
        while let Some(prefix) = wire.outbound.first_chunk::<4>() {
            let end = 4 + u32::from_be_bytes(*prefix) as usize;
            if wire.outbound.len() < end {
                break;
            }
            let frame = wire.outbound.drain(..end).skip(4).collect();
            let at = wire.now();
            wire.frames.push((at, frame));
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut wire = self.0.lock().unwrap();
        let at = wire.now();
        wire.shut_down.get_or_insert(at);
        Poll::Ready(Ok(()))
    }
}

impl Drop for ServerIo {
    fn drop(&mut self) {
        let mut wire = self.0.lock().unwrap();
        let at = wire.now();
        wire.dropped = Some(at);
    }
}
