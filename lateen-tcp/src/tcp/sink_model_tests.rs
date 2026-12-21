//! A state machine over [`TcpSink`] and [`write_requests`], checked against
//! the sink-agnostic [`Contract`]: hegel draws sends of various sizes from
//! several callers, flushes, a close, and a writer that takes bytes a few at
//! a time, blocks or fails.
//!
//! Everything is polled by hand with a no-op waker, and the driver only when
//! a step says so, so each run is deterministic and a writer can block with
//! the queue in any state.

use super::*;
use crate::sink_contract::{Contract, FlushId, SendId, Wire};
use crate::test_format::Bytes;
use hegel::TestCase;
use hegel::generators as gs;
use lateen_core::frame::CallId;
use std::{
    io,
    pin::Pin,
    sync::Mutex,
    task::{Context, Poll, Waker},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Takes at most `chunk` bytes a write.
    Ready { chunk: usize },
    /// Every write and flush waits.
    Blocked,
    /// Every write and flush fails; the writer never recovers.
    Failed,
}

struct WireState {
    mode: Mode,
    wire: Wire,
}

/// The write half the driver is given, scripted by the machine. Its sending
/// side ends only once shut down, as a TLS writer's does, unlike a TCP write
/// half's, which also ends when dropped.
struct ScriptedWriter(Arc<Mutex<WireState>>);

impl ScriptedWriter {
    fn fail(state: &mut WireState) -> Poll<io::Result<()>> {
        state.wire.failed = true;
        Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
    }
}

impl AsyncWrite for ScriptedWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut state = self.0.lock().unwrap();
        match state.mode {
            Mode::Ready { chunk } => {
                let n = buf.len().min(chunk);
                state.wire.written.extend_from_slice(&buf[..n]);
                Poll::Ready(Ok(n))
            }
            Mode::Blocked => Poll::Pending,
            Mode::Failed => Self::fail(&mut state).map_ok(|()| 0),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut state = self.0.lock().unwrap();
        match state.mode {
            Mode::Ready { .. } => {
                state.wire.flushed = state.wire.written.len();
                Poll::Ready(Ok(()))
            }
            Mode::Blocked => Poll::Pending,
            Mode::Failed => Self::fail(&mut state),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let flushed = self.as_mut().poll_flush(cx);
        if matches!(flushed, Poll::Ready(Ok(()))) {
            self.0.lock().unwrap().wire.ended = true;
        }
        flushed
    }
}

type Boxed<T> = Pin<Box<dyn Future<Output = T>>>;

struct SinkMachine {
    sink: Arc<TcpSink<Bytes>>,
    driver: Option<Boxed<()>>,
    writer: Arc<Mutex<WireState>>,
    contract: Contract,
    sends: Vec<(SendId, Boxed<Result<(), TransportError>>)>,
    flushes: Vec<(FlushId, Boxed<Result<(), TransportError>>)>,
    closed: bool,
    /// The number of the last frame made, so each is told apart on the wire.
    numbered: u64,
}

impl SinkMachine {
    fn new(queue_bytes: usize) -> Self {
        let (sink, queue) = TcpSink::<Bytes>::new(queue_bytes);
        let sink = Arc::new(sink);
        let writer = Arc::new(Mutex::new(WireState {
            mode: Mode::Ready { chunk: usize::MAX },
            wire: Wire::default(),
        }));
        let write_half = ScriptedWriter(Arc::clone(&writer));
        let driver = Box::pin(async move {
            write_requests(write_half, queue, None).await;
        });
        Self {
            sink,
            driver: Some(driver),
            writer,
            // Frames the driver has taken but not yet written sit in its
            // write buffer.
            contract: Contract::new(queue_bytes, WRITE_BUFFER_BYTES),
            sends: Vec::new(),
            flushes: Vec::new(),
            closed: false,
            numbered: 0,
        }
    }

    fn wire(&self) -> Wire {
        self.writer.lock().unwrap().wire.clone()
    }

    fn set_mode(&self, mode: Mode) {
        let mut state = self.writer.lock().unwrap();
        if state.mode != Mode::Failed {
            state.mode = mode;
        }
    }

    fn poll_driver(&mut self) {
        let mut cx = Context::from_waker(Waker::noop());
        if let Some(driver) = &mut self.driver
            && driver.as_mut().poll(&mut cx).is_ready()
        {
            self.driver = None;
        }
    }

    /// Polls every unfinished send, then every unfinished flush, once each,
    /// in the order they started.
    fn poll_ops(&mut self) {
        let mut cx = Context::from_waker(Waker::noop());
        let mut i = 0;
        while i < self.sends.len() {
            if let Poll::Ready(result) = self.sends[i].1.as_mut().poll(&mut cx) {
                let (id, _) = self.sends.remove(i);
                let wire = self.wire();
                self.contract.sent(id, result, &wire);
            } else {
                i += 1;
            }
        }
        let mut i = 0;
        while i < self.flushes.len() {
            if let Poll::Ready(result) = self.flushes[i].1.as_mut().poll(&mut cx) {
                let (id, _) = self.flushes.remove(i);
                let wire = self.wire();
                self.contract.flushed(id, result, &wire);
            } else {
                i += 1;
            }
        }
    }

    /// Lets the writer take everything, unless it has failed, and drives the
    /// sink until nothing changes.
    fn settle(&mut self) {
        if self.writer.lock().unwrap().mode == Mode::Blocked {
            self.set_mode(Mode::Ready { chunk: 4096 });
        }
        let progress = |m: &Self| {
            let wire = m.wire();
            (
                m.sends.len(),
                m.flushes.len(),
                m.driver.is_some(),
                wire.written.len(),
                wire.flushed,
            )
        };
        for _ in 0..1000 {
            let before = progress(self);
            self.poll_driver();
            self.poll_ops();
            if progress(self) == before {
                self.contract.check_drained(&self.wire());
                return;
            }
        }
        panic!("the sink was still changing after 1000 rounds");
    }
}

/// A frame of a body of `len` bytes, numbered `number`, and the bytes the
/// far end should see for it.
fn frame(number: u64, len: usize) -> (Batch<RequestItem<Vec<u8>>>, Vec<u8>) {
    let batch = Batch::of(RequestItem {
        call: Some(CallId { session: 0, number }),
        service: "S".into(),
        method: 0,
        body: vec![number as u8; len],
    });
    let encoded = batch.to_bytes().unwrap();
    let mut framed = encode_len_prefix(encoded.len(), DEFAULT_MAX_FRAME_SIZE)
        .unwrap()
        .to_vec();
    framed.extend_from_slice(&encoded);
    (batch, framed)
}

// Mostly small frames, so the queue holds several, and some bigger than the
// write buffer, so a blocked writer can fill the queue.
#[hegel::state_machine]
impl SinkMachine {
    #[rule(weight = 4)]
    fn send(&mut self, tc: TestCase) {
        tc.assume(!self.closed);
        let len = tc.draw(hegel::one_of!(
            gs::integers::<usize>().max_value(200),
            gs::integers::<usize>().max_value(200),
            gs::integers::<usize>().max_value(200),
            gs::integers::<usize>().max_value(WRITE_BUFFER_BYTES + 4096),
        ));
        self.numbered += 1;
        let (batch, framed) = frame(self.numbered, len);
        let id = self.contract.send(framed);
        let sink = Arc::clone(&self.sink);
        self.sends
            .push((id, Box::pin(async move { sink.send(batch).await })));
        self.poll_ops();
    }

    #[rule(weight = 2)]
    fn flush(&mut self, _: TestCase) {
        // Polled once before anything else, so it is queued behind exactly
        // the frames the contract says it covers.
        let id = self.contract.flush();
        let sink = Arc::clone(&self.sink);
        let mut flush: Boxed<_> = Box::pin(async move { sink.flush().await });
        match flush.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(result) => self.contract.flushed(id, result, &self.wire()),
            Poll::Pending => self.flushes.push((id, flush)),
        }
        self.poll_ops();
    }

    /// As `MultiplexedTransport` does: once, after its last send returned.
    #[rule(weight = 0.3)]
    fn close(&mut self, tc: TestCase) {
        tc.assume(!self.closed && self.sends.is_empty());
        self.closed = true;
        self.contract.close();
        self.sink.close();
        self.poll_ops();
    }

    /// Outside the contract, which forbids it: refused at once, and nothing
    /// reaches the wire.
    #[rule(weight = 0.3)]
    fn send_after_close(&mut self, tc: TestCase) {
        tc.assume(self.closed);
        let (batch, _) = frame(u64::MAX, 0);
        let mut send = std::pin::pin!(self.sink.send(batch));
        let sent = send.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        assert!(
            matches!(sent, Poll::Ready(Err(TransportError::ConnectionClosed))),
            "a send after close got {sent:?}"
        );
    }

    #[rule(weight = 0.5)]
    fn cancel_send(&mut self, tc: TestCase) {
        tc.assume(!self.sends.is_empty());
        let i = tc.draw(gs::integers::<usize>().max_value(self.sends.len() - 1));
        let (id, _) = self.sends.remove(i);
        self.contract.cancel(id);
        self.poll_ops();
    }

    #[rule(weight = 4)]
    fn run_driver(&mut self, _: TestCase) {
        self.poll_driver();
        self.poll_ops();
    }

    #[rule(weight = 1)]
    fn block_writer(&mut self, _: TestCase) {
        self.set_mode(Mode::Blocked);
    }

    #[rule(weight = 1)]
    fn ready_writer(&mut self, tc: TestCase) {
        let chunk = tc.draw(gs::sampled_from(vec![1, 3, 100, 4096, usize::MAX]));
        self.set_mode(Mode::Ready { chunk });
    }

    #[rule(weight = 0.2)]
    fn fail_writer(&mut self, _: TestCase) {
        self.set_mode(Mode::Failed);
    }

    #[rule(weight = 0.3)]
    fn drain(&mut self, _: TestCase) {
        self.settle();
    }

    #[invariant(always_run)]
    fn keeps_the_contract(&self, _: TestCase) {
        self.contract.check(&self.wire());
    }

    /// Sampled, and always run on the final state.
    #[invariant]
    fn drains_once_the_writer_takes_everything(&mut self, _: TestCase) {
        self.settle();
    }
}

#[hegel::test(test_cases = 500)]
fn tcp_sink_keeps_the_sink_contract(tc: TestCase) {
    // Around the frame sizes drawn, so the queue holds several, one or none.
    let queue_bytes = tc.draw(hegel::one_of!(
        gs::sampled_from(vec![0, 1, DEFAULT_SEND_QUEUE_BYTES]),
        gs::integers::<usize>().max_value(2 * WRITE_BUFFER_BYTES),
    ));
    hegel::stateful::machine(SinkMachine::new(queue_bytes))
        .steps(100)
        .run(tc);
}
