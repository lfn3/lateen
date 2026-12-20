//! Model-based tests of [`MultiplexedTransport`]: hegel draws a sequence of
//! operations, runs each against the real transport and against a model of
//! its documented contract, and checks after every step that they agree.
//!
//! Everything is polled by hand with a no-op waker, and the driver only when
//! a step says so, so each run is deterministic and the steps can interleave
//! a reply with a cancellation, or going-away with a call mid-send.
//!
//! A child of `mux` so it can count the pending map's entries: a leaked
//! waiter changes no behaviour the public API shows, since call numbers are
//! never reused.

use super::*;
use crate::format::Bytes;
use crate::frame::{EventItem, ReplyItem};
use hegel::TestCase;
use hegel::generators as gs;
use std::{
    collections::VecDeque,
    future::poll_fn,
    pin::Pin,
    task::{Context, Poll, Waker},
};

type Requests = Batch<RequestItem<Vec<u8>>>;
type Outputs = Batch<OutputItem<Vec<u8>>>;

// ── The wire ──────────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum SinkMode {
    #[default]
    Open,
    /// Every `send` waits until the sink opens or breaks.
    Held,
    /// Every `send` fails; the sink never recovers.
    Broken,
}

#[derive(Default)]
struct SinkState {
    mode: SinkMode,
    /// Each request sent, in order: the op it came from and its call id.
    sent: Vec<(usize, Option<CallId>)>,
    closes: usize,
    sent_after_close: bool,
}

struct ModelSink(Arc<Mutex<SinkState>>);

impl RpcSink for ModelSink {
    type Format = Bytes;

    async fn send(&self, batch: Requests) -> Result<(), TransportError> {
        let mut batch = Some(batch);
        poll_fn(|_| {
            let mut sink = self.0.lock().unwrap();
            match sink.mode {
                SinkMode::Held => Poll::Pending,
                SinkMode::Broken => Poll::Ready(Err(TransportError::SendError)),
                SinkMode::Open => {
                    sink.sent_after_close |= sink.closes > 0;
                    for item in batch.take().into_iter().flat_map(|b| b.items) {
                        sink.sent.push((op_of(&item.body), item.call));
                    }
                    Poll::Ready(Ok(()))
                }
            }
        })
        .await
    }

    fn close(&self) {
        self.0.lock().unwrap().closes += 1;
    }
}

/// Batches the test has queued for the driver, read only when it is polled.
#[derive(Default)]
struct SourceState {
    queue: VecDeque<Result<Outputs, TransportError>>,
    /// Once the queue drains, `recv` fails.
    closed: bool,
}

struct ModelSource(Arc<Mutex<SourceState>>);

impl RpcSource for ModelSource {
    type Format = Bytes;

    async fn recv(&mut self) -> Result<Outputs, TransportError> {
        poll_fn(|_| {
            let mut source = self.0.lock().unwrap();
            match source.queue.pop_front() {
                Some(next) => Poll::Ready(next),
                None if source.closed => Poll::Ready(Err(TransportError::ConnectionClosed)),
                None => Poll::Pending,
            }
        })
        .await
    }
}

/// A request's body names the op that sent it.
fn body_of(op: usize) -> Vec<u8> {
    u32::try_from(op).unwrap().to_le_bytes().to_vec()
}

fn op_of(body: &[u8]) -> usize {
    u32::from_le_bytes(body.try_into().unwrap()) as usize
}

// ── Outcomes ──────────────────────────────────────────────────────────────────

/// How a call or fire-and-forget ended, comparable with the model's
/// prediction.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Outcome {
    Ok(Vec<u8>),
    Err(Vec<u8>),
    Protocol(String),
    /// A fire-and-forget request was sent.
    Sent,
    /// Not run: `TransportError::ShuttingDown`, or a
    /// `WireResponse::ShuttingDown` answer, which the contract treats alike.
    ShuttingDown,
    ConnectionClosed,
    Unresponsive,
    SendError,
    Undecodable(Vec<CallId>),
    Other(String),
}

fn outcome(result: Result<WireResponse<Vec<u8>>, TransportError>) -> Outcome {
    match result {
        Ok(WireResponse::Ok(body)) => Outcome::Ok(body),
        Ok(WireResponse::Err(body)) => Outcome::Err(body),
        Ok(WireResponse::ProtocolError(msg)) => Outcome::Protocol(msg),
        Ok(WireResponse::ShuttingDown) => Outcome::ShuttingDown,
        Err(e) => failure(e),
    }
}

fn failure(e: TransportError) -> Outcome {
    match e {
        TransportError::ShuttingDown => Outcome::ShuttingDown,
        TransportError::ConnectionClosed => Outcome::ConnectionClosed,
        TransportError::Unresponsive => Outcome::Unresponsive,
        TransportError::SendError => Outcome::SendError,
        TransportError::UndecodableResponse { calls, .. } => Outcome::Undecodable(calls),
        other => Outcome::Other(format!("{other:?}")),
    }
}

// ── The machine ───────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Call,
    Fire,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    /// Admitted; its `send` has not returned.
    Sending,
    /// Sent; waiting for its reply.
    Waiting,
    Done(Outcome),
    /// Its future was dropped before it finished.
    Cancelled,
}

type Boxed<T> = Pin<Box<dyn Future<Output = T>>>;

/// One call or fire-and-forget: the real future and the model's view of it.
struct Op {
    kind: Kind,
    future: Option<Boxed<Outcome>>,
    result: Option<Outcome>,

    phase: Phase,
    /// The id the sink saw it sent with.
    call: Option<CallId>,
    /// Whether the multiplexer should be holding a waiter for it.
    waiter: bool,
    /// What the driver handed it, before it has been polled to see.
    answer: Option<Outcome>,
}

/// What the model expects the driver to make of one queued item.
#[derive(Debug)]
enum Inbound {
    Reply(CallId, Outcome),
    Ignored,
    GoingAway,
    Undecodable(Vec<CallId>),
    /// A source error other than an undecodable batch: ends the connection,
    /// failing the calls waiting with this.
    Fail(Outcome),
}

struct Mux {
    transport: MultiplexedTransport<ModelSink>,
    driver: Option<Boxed<()>>,
    sink: Arc<Mutex<SinkState>>,
    source: Arc<Mutex<SourceState>>,
    ops: Vec<Op>,
    replies: u32,

    inbound: VecDeque<Inbound>,
    source_closed: bool,
    driver_running: bool,
    going_away: bool,
    sink_closed: bool,
    sent: usize,
}

impl Mux {
    fn new() -> Self {
        let sink = Arc::<Mutex<SinkState>>::default();
        let source = Arc::<Mutex<SourceState>>::default();
        let (transport, driver) = MultiplexedTransport::with_driver(
            ModelSink(Arc::clone(&sink)),
            ModelSource(Arc::clone(&source)),
        );
        Self {
            transport,
            driver: Some(Box::pin(driver)),
            sink,
            source,
            ops: Vec::new(),
            replies: 0,
            inbound: VecDeque::new(),
            source_closed: false,
            driver_running: true,
            going_away: false,
            sink_closed: false,
            sent: 0,
        }
    }

    fn start(&mut self, kind: Kind) {
        let index = self.ops.len();
        let t = self.transport.clone();
        let body = body_of(index);
        let future: Boxed<Outcome> = match kind {
            Kind::Call => Box::pin(async move { outcome(t.call_encoded("Svc", 0, body).await) }),
            Kind::Fire => Box::pin(async move {
                match t.fire_and_forget_encoded("Svc", 0, body).await {
                    Ok(()) => Outcome::Sent,
                    Err(e) => failure(e),
                }
            }),
        };
        let phase = if self.going_away {
            Phase::Done(Outcome::ShuttingDown)
        } else if !self.driver_running {
            Phase::Done(Outcome::ConnectionClosed)
        } else {
            Phase::Sending
        };
        let waiter = kind == Kind::Call && phase == Phase::Sending;
        self.ops.push(Op {
            kind,
            future: Some(future),
            result: None,
            phase,
            call: None,
            waiter,
            answer: None,
        });
    }

    /// Ids of the calls the sink has seen, answered or not.
    fn sent_calls(&self) -> Vec<CallId> {
        self.ops.iter().filter_map(|op| op.call).collect()
    }

    /// Queues `item` for the driver, in a batch of its own or appended to the
    /// last unread one.
    fn enqueue(&mut self, tc: &TestCase, item: OutputItem<Vec<u8>>, expect: Inbound) {
        let join = tc.draw(gs::booleans());
        let mut source = self.source.lock().unwrap();
        match source.queue.back_mut() {
            Some(Ok(batch)) if join => batch.items.push(item),
            _ => source.queue.push_back(Ok(Batch::of(item))),
        }
        self.inbound.push_back(expect);
    }

    fn deliver(&mut self, call: CallId, answer: Outcome) {
        if let Some(op) = self.ops.iter_mut().find(|op| op.call == Some(call))
            && op.waiter
        {
            op.waiter = false;
            op.answer = Some(answer);
        }
    }

    /// The driver has stopped: every waiting call fails with `why`, and
    /// nothing queued will be read.
    fn stop(&mut self, why: Outcome) {
        self.driver_running = false;
        self.inbound.clear();
        for op in self.ops.iter_mut().filter(|op| op.waiter) {
            op.waiter = false;
            op.answer = Some(why.clone());
        }
    }

    /// Polls every unfinished op once, then advances the model to match.
    fn step(&mut self) {
        let mut cx = Context::from_waker(Waker::noop());
        for op in &mut self.ops {
            if let Some(future) = &mut op.future
                && let Poll::Ready(result) = future.as_mut().poll(&mut cx)
            {
                op.result = Some(result);
                op.future = None;
            }
        }

        let mode = self.sink.lock().unwrap().mode;
        for i in 0..self.ops.len() {
            self.advance(i, mode);
        }
        let sending = self.ops.iter().any(|op| op.phase == Phase::Sending);
        self.sink_closed |= self.going_away && !sending;
        self.check();
    }

    fn advance(&mut self, i: usize, mode: SinkMode) {
        let op = &self.ops[i];
        let next = match (&op.phase, mode) {
            (Phase::Sending, SinkMode::Held) => return,
            (Phase::Sending, SinkMode::Open) => {
                let sent = self.sink.lock().unwrap().sent.get(self.sent).copied();
                let (from, call) = sent.unwrap_or_else(|| panic!("op {i} was not sent"));
                assert_eq!(from, i, "sends out of order");
                assert_eq!(
                    call.is_some(),
                    op.kind == Kind::Call,
                    "op {i} sent as {call:?}"
                );
                self.sent += 1;
                let op = &mut self.ops[i];
                op.call = call;
                match (op.kind, op.answer.take()) {
                    (Kind::Fire, _) => Phase::Done(Outcome::Sent),
                    (Kind::Call, Some(answer)) => Phase::Done(answer),
                    (Kind::Call, None) => Phase::Waiting,
                }
            }
            (Phase::Sending, SinkMode::Broken) => {
                let op = &mut self.ops[i];
                // A call the driver already failed reports that; any other
                // reports its send's error.
                match op.answer.take() {
                    Some(answer) if op.kind == Kind::Call => Phase::Done(answer),
                    _ => {
                        op.waiter = false;
                        Phase::Done(Outcome::SendError)
                    }
                }
            }
            (Phase::Waiting, _) => match self.ops[i].answer.take() {
                Some(answer) => Phase::Done(answer),
                None => return,
            },
            (Phase::Done(_) | Phase::Cancelled, _) => return,
        };
        self.ops[i].phase = next;
    }

    fn check(&self) {
        let session = self.transport.session();
        for (i, op) in self.ops.iter().enumerate() {
            match &op.phase {
                Phase::Sending | Phase::Waiting => assert!(
                    op.future.is_some(),
                    "op {i} should be {:?}, but finished with {:?}",
                    op.phase,
                    op.result
                ),
                Phase::Done(expected) => {
                    assert_eq!(op.result.as_ref(), Some(expected), "op {i} ({:?})", op.kind);
                }
                Phase::Cancelled => {}
            }
        }

        let calls = self.sent_calls();
        assert!(calls.iter().all(|call| call.session == session));
        let mut numbers: Vec<u64> = calls.iter().map(|call| call.number).collect();
        numbers.sort_unstable();
        numbers.dedup();
        assert_eq!(numbers.len(), calls.len(), "call ids reused: {calls:?}");

        let sink = self.sink.lock().unwrap();
        assert_eq!(sink.sent.len(), self.sent, "unexpected sends");
        assert!(!sink.sent_after_close, "sent after the sink closed");
        assert_eq!(sink.closes, usize::from(self.sink_closed), "sink closes");
        drop(sink);

        let pending = self.transport.inner.pending.lock().unwrap();
        let waiting = self.ops.iter().filter(|op| op.waiter);
        assert_eq!(pending.waiters.len(), waiting.clone().count(), "waiters");
        for call in waiting.filter_map(|op| op.call) {
            assert!(
                pending.waiters.contains_key(&call.number),
                "no waiter for {call:?}"
            );
        }
        let sending = self.ops.iter().filter(|op| op.phase == Phase::Sending);
        assert_eq!(pending.sending, sending.count(), "sends in progress");
        assert_eq!(pending.closed, !self.driver_running, "closed");
        assert_eq!(pending.going_away, self.going_away, "going away");
    }
}

// Weighted so the steps that end the connection (closing the source, the
// source giving up as unresponsive, dropping the driver, breaking the sink)
// come late enough for calls and replies to interleave with them first.
#[hegel::state_machine]
impl Mux {
    #[rule(weight = 3)]
    fn call(&mut self, _: TestCase) {
        self.start(Kind::Call);
        self.step();
    }

    #[rule(weight = 1)]
    fn fire_and_forget(&mut self, _: TestCase) {
        self.start(Kind::Fire);
        self.step();
    }

    /// Answers a call the sink has seen, possibly one already answered,
    /// failed or cancelled.
    #[rule(weight = 3)]
    fn reply(&mut self, tc: TestCase) {
        let calls = self.sent_calls();
        tc.assume(!calls.is_empty());
        let call = tc.draw(gs::sampled_from(calls));
        self.replies += 1;
        let body = self.replies.to_le_bytes().to_vec();
        let (payload, expect) = match tc.draw(gs::integers::<u8>().max_value(3)) {
            0 => (WireResponse::Ok(body.clone()), Outcome::Ok(body)),
            1 => (WireResponse::Err(body.clone()), Outcome::Err(body)),
            2 => {
                let msg = format!("protocol {}", self.replies);
                (
                    WireResponse::ProtocolError(msg.clone()),
                    Outcome::Protocol(msg),
                )
            }
            _ => (WireResponse::ShuttingDown, Outcome::ShuttingDown),
        };
        let item = OutputItem::Reply(ReplyItem { call, payload });
        self.enqueue(&tc, item, Inbound::Reply(call, expect));
        self.step();
    }

    /// A reply for another session, or for a number no call was given.
    #[rule(weight = 1)]
    fn stray_reply(&mut self, tc: TestCase) {
        let call = self.stray(&tc);
        let item = OutputItem::Reply(ReplyItem {
            call,
            payload: WireResponse::Ok(b"stray".to_vec()),
        });
        self.enqueue(&tc, item, Inbound::Ignored);
        self.step();
    }

    #[rule(weight = 0.5)]
    fn event(&mut self, tc: TestCase) {
        let item = OutputItem::Event(EventItem {
            method: 0,
            body: b"event".to_vec(),
        });
        self.enqueue(&tc, item, Inbound::Ignored);
        self.step();
    }

    #[rule(weight = 0.5)]
    fn going_away(&mut self, tc: TestCase) {
        let item = OutputItem::Control(ControlItem::GoingAway);
        self.enqueue(&tc, item, Inbound::GoingAway);
        self.step();
    }

    /// A batch that would not decode, naming some calls the sink has seen
    /// and perhaps a stray.
    #[rule(weight = 1)]
    fn undecodable(&mut self, tc: TestCase) {
        let sent = self.sent_calls();
        let mut calls = Vec::new();
        if !sent.is_empty() {
            let picks = gs::vecs(gs::integers::<usize>().max_value(sent.len() - 1)).max_size(3);
            calls.extend(tc.draw(picks).into_iter().map(|i| sent[i]));
        }
        if tc.draw(gs::booleans()) {
            calls.push(self.stray(&tc));
        }
        self.source
            .lock()
            .unwrap()
            .queue
            .push_back(Err(TransportError::UndecodableResponse {
                calls: calls.clone(),
                source: "garbled".into(),
            }));
        self.inbound.push_back(Inbound::Undecodable(calls));
        self.step();
    }

    /// Ends the source, either at once with an error or once what is already
    /// queued has been read.
    #[rule(weight = 0.3)]
    fn close_source(&mut self, tc: TestCase) {
        if tc.draw(gs::booleans()) {
            let err = TransportError::Io(std::io::Error::other("reset"));
            self.source.lock().unwrap().queue.push_back(Err(err));
            self.inbound
                .push_back(Inbound::Fail(Outcome::ConnectionClosed));
        } else {
            self.source.lock().unwrap().closed = true;
            self.source_closed = true;
        }
        self.step();
    }

    /// The source gives up on a silent connection.
    #[rule(weight = 0.3)]
    fn unresponsive(&mut self, _: TestCase) {
        let err = TransportError::Unresponsive;
        self.source.lock().unwrap().queue.push_back(Err(err));
        self.inbound.push_back(Inbound::Fail(Outcome::Unresponsive));
        self.step();
    }

    #[rule(weight = 3)]
    fn run_driver(&mut self, _: TestCase) {
        let mut cx = Context::from_waker(Waker::noop());
        if let Some(driver) = &mut self.driver
            && driver.as_mut().poll(&mut cx).is_ready()
        {
            self.driver = None;
        }

        while self.driver_running
            && let Some(item) = self.inbound.pop_front()
        {
            match item {
                Inbound::Reply(call, answer) => self.deliver(call, answer),
                Inbound::Ignored => {}
                Inbound::GoingAway => self.going_away = true,
                Inbound::Undecodable(calls) => {
                    let session = self.transport.session();
                    for &call in calls.iter().filter(|call| call.session == session) {
                        self.deliver(call, Outcome::Undecodable(calls.clone()));
                    }
                }
                Inbound::Fail(why) => self.stop(why),
            }
        }
        if self.driver_running && self.source_closed {
            self.stop(Outcome::ConnectionClosed);
        }
        assert_eq!(self.driver.is_some(), self.driver_running, "driver running");
        self.step();
    }

    #[rule(weight = 0.2)]
    fn drop_driver(&mut self, _: TestCase) {
        self.driver = None;
        if self.driver_running {
            self.stop(Outcome::ConnectionClosed);
        }
        self.step();
    }

    /// Drops an unfinished call or fire-and-forget.
    #[rule(weight = 1)]
    fn cancel(&mut self, tc: TestCase) {
        let live: Vec<usize> = (0..self.ops.len())
            .filter(|&i| matches!(self.ops[i].phase, Phase::Sending | Phase::Waiting))
            .collect();
        tc.assume(!live.is_empty());
        let op = &mut self.ops[tc.draw(gs::sampled_from(live))];
        op.future = None;
        op.phase = Phase::Cancelled;
        op.waiter = false;
        op.answer = None;
        self.step();
    }

    #[rule(weight = 1)]
    fn hold_sends(&mut self, _: TestCase) {
        let mut sink = self.sink.lock().unwrap();
        if sink.mode == SinkMode::Open {
            sink.mode = SinkMode::Held;
        }
        drop(sink);
        self.step();
    }

    #[rule(weight = 1)]
    fn release_sends(&mut self, _: TestCase) {
        let mut sink = self.sink.lock().unwrap();
        if sink.mode == SinkMode::Held {
            sink.mode = SinkMode::Open;
        }
        drop(sink);
        self.step();
    }

    #[rule(weight = 0.3)]
    fn break_sink(&mut self, _: TestCase) {
        self.sink.lock().unwrap().mode = SinkMode::Broken;
        self.step();
    }
}

impl Mux {
    /// An id no call of this transport has: another session's, numbered like
    /// one of ours, as an earlier run's reply would be, or ours with a number
    /// never given out.
    fn stray(&self, tc: &TestCase) -> CallId {
        let session = self.transport.session();
        let n = tc.draw(gs::integers::<u64>().max_value(3));
        if tc.draw(gs::booleans()) {
            let calls = self.sent_calls();
            let number = if calls.is_empty() {
                n + 1
            } else {
                tc.draw(gs::sampled_from(calls)).number
            };
            CallId {
                session: session.wrapping_add(1),
                number,
            }
        } else {
            CallId {
                session,
                number: u64::MAX - n,
            }
        }
    }
}

#[hegel::test(test_cases = 500)]
fn multiplexer_follows_its_model(tc: TestCase) {
    hegel::stateful::machine(Mux::new()).steps(100).run(tc);
}

mod concurrent;
