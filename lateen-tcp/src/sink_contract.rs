//! The contract an [`RpcSink`](lateen_core::transport::RpcSink) keeps, as an
//! oracle a state machine feeds with what it does to a sink and what reached
//! the far end.
//!
//! Nothing here knows about TCP: a harness for another sink (Aeron,
//! iceoryx2) reports the same events and builds a [`Wire`] from whatever its
//! far end received, and gets the same checks.

use lateen_core::error::TransportError;

/// What has reached the far end of a sink so far.
#[derive(Clone, Debug, Default)]
pub(crate) struct Wire {
    /// Every byte the medium has accepted, in order.
    pub written: Vec<u8>,
    /// How many of `written` the medium has been told to flush.
    pub flushed: usize,
    /// The sending side has ended: closed or dropped.
    pub ended: bool,
    /// The medium has failed a write or a flush.
    pub failed: bool,
}

/// One `send`, by the order it was started.
pub(crate) type SendId = usize;
/// One `flush`, by the order it was started.
pub(crate) type FlushId = usize;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Waiting,
    Done,
    Cancelled,
}

struct Send {
    frame: Vec<u8>,
    progress: Progress,
}

struct Flush {
    /// The bytes of the frames queued before it.
    covers: usize,
    done: bool,
}

/// Tracks a sink's calls and checks what reached its far end against them.
///
/// Callers keep to the `RpcSink` contract: `close` at most once, with no
/// `send` in progress and none after.
pub(crate) struct Contract {
    queue_bytes: usize,
    slack: usize,
    sends: Vec<Send>,
    /// The end offset in `expected` of each frame queued, in queue order.
    ends: Vec<usize>,
    /// The frames queued, in queue order, as the far end should see them.
    expected: Vec<u8>,
    flushes: Vec<Flush>,
    /// `expected.len()` when `close` was called.
    closed_at: Option<usize>,
}

impl Contract {
    /// A sink that may hold `queue_bytes` of frames not yet taken for
    /// writing, plus `slack` bytes it has taken but not yet handed to the
    /// medium, as a write buffer does.
    pub(crate) fn new(queue_bytes: usize, slack: usize) -> Self {
        Self {
            queue_bytes,
            slack,
            sends: Vec::new(),
            ends: Vec::new(),
            expected: Vec::new(),
            flushes: Vec::new(),
            closed_at: None,
        }
    }

    /// A `send` has started, of a frame the far end should see as `frame`.
    pub(crate) fn send(&mut self, frame: Vec<u8>) -> SendId {
        assert!(self.closed_at.is_none(), "harness sent after close");
        self.sends.push(Send {
            frame,
            progress: Progress::Waiting,
        });
        self.sends.len() - 1
    }

    /// A `send` returned. `Ok` means its frame is queued.
    pub(crate) fn sent(&mut self, id: SendId, result: Result<(), TransportError>, wire: &Wire) {
        assert_eq!(self.sends[id].progress, Progress::Waiting);
        self.sends[id].progress = Progress::Done;
        if let Err(e) = result {
            assert!(
                wire.failed,
                "send {id} failed with {e:?}, but the medium is fine"
            );
            return;
        }
        // Senders are let in the order they came, so a big frame waiting for
        // an empty queue is not starved by small ones behind it.
        if let Some(ahead) = self.sends[..id]
            .iter()
            .position(|s| s.progress == Progress::Waiting)
        {
            panic!("send {id} was queued ahead of send {ahead}, which started first");
        }
        let frame = &self.sends[id].frame;
        self.expected.extend_from_slice(frame);
        self.ends.push(self.expected.len());
    }

    /// A `send` was dropped before it returned.
    pub(crate) fn cancel(&mut self, id: SendId) {
        assert_eq!(self.sends[id].progress, Progress::Waiting);
        self.sends[id].progress = Progress::Cancelled;
    }

    /// A `flush` has been started, and the sink has seen it.
    pub(crate) fn flush(&mut self) -> FlushId {
        self.flushes.push(Flush {
            covers: self.expected.len(),
            done: false,
        });
        self.flushes.len() - 1
    }

    /// A `flush` returned.
    pub(crate) fn flushed(&mut self, id: FlushId, result: Result<(), TransportError>, wire: &Wire) {
        let flush = &mut self.flushes[id];
        assert!(!flush.done);
        flush.done = true;
        match result {
            // After close too: `Ok` then means everything queued was written.
            Ok(()) => assert!(
                wire.flushed >= flush.covers,
                "flush {id} answered with {} of the {} bytes before it flushed",
                wire.flushed,
                flush.covers,
            ),
            Err(TransportError::ConnectionClosed) => assert!(
                wire.failed,
                "flush {id} failed with ConnectionClosed, but the medium is fine"
            ),
            Err(e) => panic!("flush {id} failed with {e:?}"),
        }
    }

    pub(crate) fn close(&mut self) {
        assert!(self.closed_at.is_none(), "harness closed twice");
        assert!(
            self.sends.iter().all(|s| s.progress != Progress::Waiting),
            "harness closed with a send in progress"
        );
        self.closed_at = Some(self.expected.len());
    }

    /// What holds at every step.
    pub(crate) fn check(&self, wire: &Wire) {
        assert!(
            self.expected.starts_with(&wire.written),
            "the far end got {} bytes that are not the {} queued, in order",
            wire.written.len(),
            self.expected.len(),
        );
        assert!(wire.flushed <= wire.written.len());

        // A frame bigger than the queue goes alone, so it sets the bound.
        let unwritten = self.expected.len() - wire.written.len();
        let largest = self
            .frame_lens()
            .filter(|&(end, _)| end > wire.written.len())
            .map(|(_, len)| len)
            .max()
            .unwrap_or(0);
        let bound = self.queue_bytes.max(largest) + self.slack;
        assert!(
            unwritten <= bound,
            "{unwritten} bytes queued but unwritten, over the bound of {bound}"
        );

        if wire.ended && !wire.failed {
            let closed_at = self.closed_at.expect("the sink ended without close");
            assert_eq!(wire.flushed, closed_at, "closed before its frames went");
        }
    }

    /// What holds once the sink has been driven until nothing changes, with
    /// a medium that takes everything unless it has failed.
    pub(crate) fn check_drained(&self, wire: &Wire) {
        self.check(wire);
        if let Some(id) = self
            .sends
            .iter()
            .position(|s| s.progress == Progress::Waiting)
        {
            panic!("send {id} never got room");
        }
        if let Some(id) = self.flushes.iter().position(|f| !f.done) {
            panic!("flush {id} never answered");
        }
        // A failed medium can't be shut down either.
        if self.closed_at.is_some() && !wire.failed {
            assert!(wire.ended, "close never ended the sending side");
        }
        if !wire.failed {
            assert_eq!(
                wire.written.len(),
                self.expected.len(),
                "frames left unwritten"
            );
            assert_eq!(wire.flushed, wire.written.len(), "bytes left unflushed");
        }
    }

    /// Each queued frame's end offset and length.
    fn frame_lens(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let starts = std::iter::once(0).chain(self.ends.iter().copied());
        self.ends
            .iter()
            .zip(starts)
            .map(|(&end, start)| (end, end - start))
    }
}
