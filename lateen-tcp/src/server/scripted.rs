//! The client's half of a connection, scripted by a test: it queues frames
//! and ends the stream, the server reads them only when it asks for them,
//! and what the server writes back is recorded, with when.

use crate::framing::{DEFAULT_MAX_FRAME_SIZE, encode_len_prefix};
use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::Instant,
};

/// How a [`ScriptedReader`]'s stream ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// End of file, once the bytes queued so far and later are read.
    Eof,
    /// The next read fails with [`io::ErrorKind::ConnectionReset`], and the
    /// bytes still queued are never read.
    Reset,
}

/// The read side of a scripted connection: it hands out the bytes its
/// [`Script`] has queued, as many as each read asks for, and waits while
/// there are none.
pub(crate) struct ScriptedReader(Arc<Mutex<State>>);

/// The test's end of a [`ScriptedReader`]. Clones share it.
#[derive(Clone)]
pub(crate) struct Script(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    bytes: VecDeque<u8>,
    end: Option<End>,
    /// The reader waiting for bytes or an end.
    waker: Option<Waker>,
}

/// A connected reader and its script.
pub(crate) fn scripted() -> (ScriptedReader, Script) {
    let state = Arc::<Mutex<State>>::default();
    (ScriptedReader(Arc::clone(&state)), Script(state))
}

impl Script {
    /// Queues `payload` as one length-prefixed frame.
    pub(crate) fn send_frame(&self, payload: &[u8]) {
        let prefix = encode_len_prefix(payload.len(), DEFAULT_MAX_FRAME_SIZE).unwrap();
        self.send_raw(&prefix);
        self.send_raw(payload);
    }

    /// Queues `bytes` as they are, framed or not.
    pub(crate) fn send_raw(&self, bytes: &[u8]) {
        let mut state = self.0.lock().unwrap();
        state.bytes.extend(bytes);
        wake(&mut state);
    }

    /// Ends the stream. Only the first end counts.
    pub(crate) fn end(&self, end: End) {
        let mut state = self.0.lock().unwrap();
        state.end.get_or_insert(end);
        wake(&mut state);
    }

    /// How many queued bytes the reader has not read yet.
    pub(crate) fn unread(&self) -> usize {
        self.0.lock().unwrap().bytes.len()
    }
}

fn wake(state: &mut State) {
    if let Some(waker) = state.waker.take() {
        waker.wake();
    }
}

impl AsyncRead for ScriptedReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut state = self.0.lock().unwrap();
        if state.end == Some(End::Reset) {
            return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
        }
        if state.bytes.is_empty() {
            if state.end == Some(End::Eof) {
                return Poll::Ready(Ok(()));
            }
            state.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = buf.remaining().min(state.bytes.len());
        let (front, back) = state.bytes.as_slices();
        let from_front = n.min(front.len());
        buf.put_slice(&front[..from_front]);
        buf.put_slice(&back[..n - from_front]);
        state.bytes.drain(..n);
        Poll::Ready(Ok(()))
    }
}

/// A whole scripted connection: reads come from a [`Script`], and writes,
/// which are always taken at once, go to a [`Recording`].
pub(crate) struct ScriptedIo {
    reader: ScriptedReader,
    written: Recording,
}

/// What the server wrote to a [`ScriptedIo`], with times measured from when
/// the connection was made. Clones share it.
#[derive(Clone)]
pub(crate) struct Recording(Arc<Mutex<Written>>);

pub(crate) struct Written {
    start: Instant,
    /// Bytes of a frame not yet written whole.
    partial: Vec<u8>,
    /// Each whole frame the server wrote, without its length prefix.
    pub frames: Vec<(Duration, Vec<u8>)>,
    /// When the server shut its writing side down.
    pub shut_down: Option<Duration>,
    /// When the server dropped the connection.
    pub dropped: Option<Duration>,
}

/// A connection, its script and its recording. Make them inside the runtime
/// that will run the server, whose clock the recording reads.
pub(crate) fn scripted_io() -> (ScriptedIo, Script, Recording) {
    let (reader, script) = scripted();
    let written = Recording(Arc::new(Mutex::new(Written {
        start: Instant::now(),
        partial: Vec::new(),
        frames: Vec::new(),
        shut_down: None,
        dropped: None,
    })));
    let io = ScriptedIo {
        reader,
        written: written.clone(),
    };
    (io, script, written)
}

impl Recording {
    pub(crate) fn get(&self) -> MutexGuard<'_, Written> {
        self.0.lock().unwrap()
    }
}

impl Written {
    fn now(&self) -> Duration {
        self.start.elapsed()
    }
}

impl AsyncRead for ScriptedIo {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().reader).poll_read(cx, buf)
    }
}

impl AsyncWrite for ScriptedIo {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut written = self.written.get();
        written.partial.extend_from_slice(buf);
        // Frames are cut as they complete, so each carries its own time.
        while let Some(prefix) = written.partial.first_chunk::<4>() {
            let end = 4 + u32::from_be_bytes(*prefix) as usize;
            if written.partial.len() < end {
                break;
            }
            let frame = written.partial.drain(..end).skip(4).collect();
            let at = written.now();
            written.frames.push((at, frame));
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut written = self.written.get();
        let at = written.now();
        written.shut_down.get_or_insert(at);
        Poll::Ready(Ok(()))
    }
}

impl Drop for ScriptedIo {
    fn drop(&mut self) {
        let mut written = self.written.get();
        let at = written.now();
        written.dropped = Some(at);
    }
}
