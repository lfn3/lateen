//! The client's half of a connection, scripted by a test: it queues frames
//! and ends the stream, and the server reads them only when it asks for them.

use crate::framing::{DEFAULT_MAX_FRAME_SIZE, encode_len_prefix};
use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use tokio::io::{AsyncRead, ReadBuf};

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
