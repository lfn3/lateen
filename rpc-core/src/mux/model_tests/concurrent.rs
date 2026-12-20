//! The mux model's sink and source driven from hegel's worker threads, so
//! calls, cancels, the driver and the test's replies race with real
//! preemption rather than taking turns at await points.
//!
//! The order of events is not known in advance, so the model does not predict
//! each step. Between rounds it checks what holds under any interleaving: no
//! waiter outlives its call, and the sink is closed at most once and never
//! sent to after. Once the run ends it settles the transport on one thread
//! and checks that every call finished, with the first answer queued for it.

use super::*;
use hegel::stateful::machine;
use std::{
    collections::HashMap,
    ops::Deref,
    sync::atomic::{AtomicU32, Ordering},
};

type Task<T> = Pin<Box<dyn Future<Output = T> + Send>>;

enum Slot {
    /// Unfinished, and no worker has it.
    Idle(Task<Outcome>),
    /// A worker is polling or dropping it.
    Busy,
    Done(Outcome),
    /// Its future was dropped before it finished.
    Cancelled,
}

struct ConcurrentOp {
    kind: Kind,
    slot: Slot,
}

impl ConcurrentOp {
    fn idle(&self) -> bool {
        matches!(self.slot, Slot::Idle(_))
    }

    /// Its task, if it is idle, marking it busy.
    fn take(&mut self) -> Option<Task<Outcome>> {
        match std::mem::replace(&mut self.slot, Slot::Busy) {
            Slot::Idle(task) => Some(task),
            other => {
                self.slot = other;
                None
            }
        }
    }
}

#[derive(Default)]
struct Driver {
    /// `None` while a worker polls it, and once it has finished or dropped.
    task: Option<Task<()>>,
    finished: bool,
    dropped: bool,
}

struct Shared {
    transport: MultiplexedTransport<ModelSink>,
    sink: Arc<Mutex<SinkState>>,
    source: Arc<Mutex<SourceState>>,
    ops: Mutex<Vec<ConcurrentOp>>,
    driver: Mutex<Driver>,
    /// The first answer queued for each of our call numbers. Written with
    /// `source` held, so it follows the order the driver reads in.
    answers: Mutex<HashMap<u64, Outcome>>,
    replies: AtomicU32,
}

/// The machine hegel runs; the test keeps another handle to settle it after.
struct ConcurrentMux(Arc<Shared>);

impl Deref for ConcurrentMux {
    type Target = Shared;

    fn deref(&self) -> &Shared {
        &self.0
    }
}

impl Shared {
    fn new() -> Self {
        let sink = Arc::<Mutex<SinkState>>::default();
        let source = Arc::<Mutex<SourceState>>::default();
        let (transport, driver) = MultiplexedTransport::with_driver(
            ModelSink(Arc::clone(&sink)),
            ModelSource(Arc::clone(&source)),
        );
        Self {
            transport,
            sink,
            source,
            ops: Mutex::default(),
            driver: Mutex::new(Driver {
                task: Some(Box::pin(driver)),
                ..Driver::default()
            }),
            answers: Mutex::default(),
            replies: AtomicU32::new(0),
        }
    }

    /// Starts a call or fire-and-forget and polls it once.
    fn start(&self, kind: Kind) {
        let mut ops = self.ops.lock().unwrap();
        let i = ops.len();
        let t = self.transport.clone();
        let body = body_of(i);
        let task: Task<Outcome> = match kind {
            Kind::Call => Box::pin(async move { outcome(t.call_encoded("Svc", 0, body).await) }),
            Kind::Fire => Box::pin(async move {
                match t.fire_and_forget_encoded("Svc", 0, body).await {
                    Ok(()) => Outcome::Sent,
                    Err(e) => failure(e),
                }
            }),
        };
        ops.push(ConcurrentOp {
            kind,
            slot: Slot::Busy,
        });
        drop(ops);
        // Polled at once, so admission races the other workers' rules: a
        // later `poll_op` rarely lands on a fresh op as one is dropped.
        self.poll(i, task);
    }

    /// Takes the `pick`th idle op, wrapping round, marking it busy.
    fn take(&self, pick: usize) -> Option<(usize, Task<Outcome>)> {
        let mut ops = self.ops.lock().unwrap();
        let idle: Vec<usize> = (0..ops.len()).filter(|&i| ops[i].idle()).collect();
        let i = *idle.get(pick % idle.len().max(1))?;
        Some((i, ops[i].take()?))
    }

    /// Polls a taken op once, with no lock of the model held, and puts it
    /// back.
    fn poll(&self, i: usize, mut task: Task<Outcome>) {
        let mut cx = Context::from_waker(Waker::noop());
        let slot = match task.as_mut().poll(&mut cx) {
            Poll::Ready(outcome) => Slot::Done(outcome),
            Poll::Pending => Slot::Idle(task),
        };
        self.ops.lock().unwrap()[i].slot = slot;
    }

    fn run_driver(&self) {
        let Some(mut task) = self.driver.lock().unwrap().task.take() else {
            return;
        };
        let mut cx = Context::from_waker(Waker::noop());
        let finished = task.as_mut().poll(&mut cx).is_ready();
        let mut driver = self.driver.lock().unwrap();
        if finished {
            driver.finished = true;
        } else {
            driver.task = Some(task);
        }
    }

    fn sent_calls(&self) -> Vec<CallId> {
        let sink = self.sink.lock().unwrap();
        sink.sent.iter().filter_map(|&(_, call)| call).collect()
    }

    /// Queues `batch`, noting what each of `answers` would make of its call
    /// if it is the first answer the call gets.
    fn enqueue(
        &self,
        batch: Result<Outputs, TransportError>,
        answers: impl IntoIterator<Item = (CallId, Outcome)>,
    ) {
        let session = self.transport.session();
        let mut source = self.source.lock().unwrap();
        source.queue.push_back(batch);
        let mut first = self.answers.lock().unwrap();
        for (call, answer) in answers {
            if call.session == session {
                first.entry(call.number).or_insert(answer);
            }
        }
    }

    /// Another session's id, as an earlier run's reply would carry, or ours
    /// with a number never given out.
    fn stray(&self, other_session: bool) -> CallId {
        let session = self.transport.session();
        if other_session {
            CallId {
                session: session.wrapping_add(1),
                number: 1,
            }
        } else {
            CallId {
                session,
                number: u64::MAX,
            }
        }
    }

    /// Lets every send finish, ends the source, and polls everything until
    /// it settles, then checks how each op ended.
    fn settle(&self) {
        {
            let mut sink = self.sink.lock().unwrap();
            if sink.mode == SinkMode::Held {
                sink.mode = SinkMode::Open;
            }
        }
        self.source.lock().unwrap().closed = true;
        // The driver drains in one poll and each op needs at most two (its
        // send, then its reply), so a few rounds settle everything.
        for _ in 0..4 {
            self.run_driver();
            let len = self.ops.lock().unwrap().len();
            for i in 0..len {
                let task = self.ops.lock().unwrap()[i].take();
                if let Some(task) = task {
                    self.poll(i, task);
                }
            }
        }
        self.check_settled();
    }

    fn check_settled(&self) {
        let ops = self.ops.lock().unwrap();
        let driver = self.driver.lock().unwrap();
        let answers = self.answers.lock().unwrap();
        let sink = self.sink.lock().unwrap();
        let pending = self.transport.inner.pending.lock().unwrap();
        let session = self.transport.session();

        assert!(
            driver.finished || driver.dropped,
            "the driver never finished"
        );
        let leaked: Vec<&u64> = pending.waiters.keys().collect();
        assert!(leaked.is_empty(), "waiters leaked for calls {leaked:?}");
        assert_eq!(pending.sending, 0, "sends still counted in progress");
        assert!(pending.closed, "transport not closed once the driver ended");
        assert!(!sink.sent_after_close, "sent after the sink closed");
        assert_eq!(
            sink.closes,
            usize::from(pending.going_away),
            "sink closes, with going away {}",
            pending.going_away
        );

        let mut sent = HashMap::new();
        let mut numbers = Vec::new();
        for &(from, call) in &sink.sent {
            assert!(sent.insert(from, call).is_none(), "op {from} sent twice");
            assert_eq!(
                call.is_some(),
                ops[from].kind == Kind::Call,
                "op {from} sent as {call:?}"
            );
            if let Some(call) = call {
                assert_eq!(call.session, session, "op {from} sent as {call:?}");
                numbers.push(call.number);
            }
        }
        numbers.sort_unstable();
        let count = numbers.len();
        numbers.dedup();
        assert_eq!(numbers.len(), count, "call numbers reused");

        for (i, op) in ops.iter().enumerate() {
            let got = match &op.slot {
                Slot::Done(got) => got,
                Slot::Cancelled => continue,
                Slot::Idle(_) | Slot::Busy => panic!("op {i} ({:?}) never finished", op.kind),
            };
            match (op.kind, sent.get(&i)) {
                (Kind::Call, Some(Some(call))) => {
                    let first = answers.get(&call.number);
                    let expected = first.cloned().unwrap_or(Outcome::ConnectionClosed);
                    // Dropped, the driver may not have read the answer.
                    let ok =
                        got == &expected || (driver.dropped && got == &Outcome::ConnectionClosed);
                    assert!(
                        ok,
                        "call {i} ended with {got:?}, its first answer {first:?}"
                    );
                }
                (Kind::Fire, Some(_)) => assert_eq!(got, &Outcome::Sent, "op {i}"),
                (_, _) => {
                    let ok = match got {
                        Outcome::ShuttingDown => pending.going_away,
                        Outcome::ConnectionClosed => true,
                        Outcome::SendError => sink.mode == SinkMode::Broken,
                        _ => false,
                    };
                    assert!(
                        ok,
                        "op {i} ({:?}) was not sent but ended with {got:?}",
                        op.kind
                    );
                }
            }
        }
    }
}

// Every rule draws before it locks anything: a draw that abandons the rule
// would poison a lock it held. Each takes what it works on out of the model,
// so polls and drops run with no lock of the model held and race only on
// the transport's own.
#[hegel::concurrent_state_machine]
impl ConcurrentMux {
    #[rule(weight = 3)]
    fn call(&self, _: TestCase) {
        self.start(Kind::Call);
    }

    #[rule(weight = 1)]
    fn fire_and_forget(&self, _: TestCase) {
        self.start(Kind::Fire);
    }

    #[rule(weight = 6)]
    fn poll_op(&self, tc: TestCase) {
        let pick = tc.draw(gs::integers::<usize>());
        if let Some((i, task)) = self.take(pick) {
            self.poll(i, task);
        }
    }

    /// Drops an unfinished call or fire-and-forget.
    #[rule(weight = 1)]
    fn cancel(&self, tc: TestCase) {
        let pick = tc.draw(gs::integers::<usize>());
        if let Some((i, task)) = self.take(pick) {
            self.ops.lock().unwrap()[i].slot = Slot::Cancelled;
            drop(task);
        }
    }

    /// Answers a call the sink has seen, possibly one already answered,
    /// failed or cancelled.
    #[rule(weight = 3)]
    fn reply(&self, tc: TestCase) {
        let pick = tc.draw(gs::integers::<usize>());
        let kind = tc.draw(gs::integers::<u8>().max_value(3));
        let calls = self.sent_calls();
        let Some(&call) = calls.get(pick % calls.len().max(1)) else {
            return;
        };
        let n = self.replies.fetch_add(1, Ordering::Relaxed);
        let body = n.to_le_bytes().to_vec();
        let (payload, answer) = match kind {
            0 => (WireResponse::Ok(body.clone()), Outcome::Ok(body)),
            1 => (WireResponse::Err(body.clone()), Outcome::Err(body)),
            2 => {
                let msg = format!("protocol {n}");
                (
                    WireResponse::ProtocolError(msg.clone()),
                    Outcome::Protocol(msg),
                )
            }
            _ => (WireResponse::ShuttingDown, Outcome::ShuttingDown),
        };
        let item = OutputItem::Reply(ReplyItem { call, payload });
        self.enqueue(Ok(Batch::of(item)), [(call, answer)]);
    }

    #[rule(weight = 0.5)]
    fn stray_reply(&self, tc: TestCase) {
        let call = self.stray(tc.draw(gs::booleans()));
        let item = OutputItem::Reply(ReplyItem {
            call,
            payload: WireResponse::Ok(b"stray".to_vec()),
        });
        self.enqueue(Ok(Batch::of(item)), []);
    }

    #[rule(weight = 0.5)]
    fn going_away(&self, _: TestCase) {
        let item = OutputItem::Control(ControlItem::GoingAway);
        self.enqueue(Ok(Batch::of(item)), []);
    }

    /// A batch that would not decode, naming some calls the sink has seen
    /// and perhaps a stray.
    #[rule(weight = 1)]
    fn undecodable(&self, tc: TestCase) {
        let picks = tc.draw(gs::vecs(gs::integers::<usize>()).max_size(3));
        let stray = tc.draw(gs::optional(gs::booleans()));
        let sent = self.sent_calls();
        let mut calls: Vec<CallId> = if sent.is_empty() {
            Vec::new()
        } else {
            picks.iter().map(|p| sent[p % sent.len()]).collect()
        };
        calls.extend(stray.map(|other| self.stray(other)));
        let answers = calls
            .iter()
            .map(|&call| (call, Outcome::Undecodable(calls.clone())));
        let err = TransportError::UndecodableResponse {
            calls: calls.clone(),
            source: "garbled".into(),
        };
        self.enqueue(Err(err), answers);
    }

    #[rule(weight = 3)]
    fn run_driver(&self, _: TestCase) {
        Shared::run_driver(self);
    }

    /// Drops the driver, unless a worker is polling it.
    #[rule(weight = 0.5)]
    fn drop_driver(&self, _: TestCase) {
        let task = {
            let mut driver = self.driver.lock().unwrap();
            let task = driver.task.take();
            driver.dropped |= task.is_some();
            task
        };
        drop(task);
    }

    #[rule(weight = 1)]
    fn hold_sends(&self, _: TestCase) {
        let mut sink = self.sink.lock().unwrap();
        if sink.mode == SinkMode::Open {
            sink.mode = SinkMode::Held;
        }
    }

    #[rule(weight = 1)]
    fn release_sends(&self, _: TestCase) {
        let mut sink = self.sink.lock().unwrap();
        if sink.mode == SinkMode::Held {
            sink.mode = SinkMode::Open;
        }
    }

    #[rule(weight = 0.2)]
    fn break_sink(&self, _: TestCase) {
        self.sink.lock().unwrap().mode = SinkMode::Broken;
    }

    /// Between rounds no op is busy, so every waiter and send in progress
    /// belongs to an unfinished op.
    #[invariant(always_run)]
    fn no_leaks(&self, _: TestCase) {
        let ops = self.ops.lock().unwrap();
        let sink = self.sink.lock().unwrap();
        let pending = self.transport.inner.pending.lock().unwrap();
        assert!(sink.closes <= 1, "sink closed {} times", sink.closes);
        assert!(!sink.sent_after_close, "sent after the sink closed");

        let calls = ops.iter().filter(|op| op.kind == Kind::Call && op.idle());
        assert!(pending.waiters.len() <= calls.count(), "waiters leaked");
        assert!(
            pending.sending <= ops.iter().filter(|op| op.idle()).count(),
            "sends counted in progress: {}",
            pending.sending
        );
        for &(from, call) in &sink.sent {
            if let Some(call) = call
                && pending.waiters.contains_key(&call.number)
            {
                assert!(ops[from].idle(), "op {from} ended but left its waiter");
            }
        }
    }
}

// Rare interleavings need more cases than this; set `HEGEL_TEST_CASES` for a
// soak.
#[hegel::test(
    test_cases = 200,
    nondeterminism_strictness = hegel::NondeterminismStrictness::Warn
)]
fn multiplexer_holds_its_invariants_across_threads(tc: TestCase) {
    let shared = Arc::new(Shared::new());
    machine(ConcurrentMux(Arc::clone(&shared)))
        .max_concurrency(4)
        .steps(20)
        .run_concurrent(tc);
    shared.settle();
}
