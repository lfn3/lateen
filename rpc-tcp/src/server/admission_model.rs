//! Model-based test of [`read_requests`], the admission front end of each
//! connection: hegel draws what the client sends, which services admit, when
//! shutdown comes and how the stream ends, runs each step against the real
//! function and against a model of its documented contract, and checks after
//! every step that they agree.
//!
//! The future is polled by hand, and only while something it waits on has
//! woken it, as an executor would, so each run is deterministic and a missed
//! wake-up shows as a stall.
//!
//! A child of `server` because `read_requests` is private.

use super::scripted_reader::{End, Script, scripted};
use super::*;
use hegel::TestCase;
use hegel::generators as gs;
use std::{
    collections::HashSet,
    future::poll_fn,
    sync::Mutex,
    task::{Wake, Waker},
};

const SERVICES: [&str; 3] = ["a", "b", "c"];
const SESSION: u64 = 7;

// ── Admission ─────────────────────────────────────────────────────────────────

/// Each service's admission gate, and what `admit` has been given.
#[derive(Default)]
struct Gates {
    open: HashSet<String>,
    /// Admissions waiting for their service's gate to open.
    wakers: HashMap<String, Vec<Waker>>,
    /// Each request `admit` was given, in the order given.
    started: Vec<RequestItem<Vec<u8>>>,
    /// Tags of the requests whose admission has completed.
    admitted: HashSet<u32>,
    /// Services with a request being admitted.
    admitting: HashSet<String>,
}

/// An `admit` whose futures complete once their service's gate is open.
fn admit_through(gates: Arc<Mutex<Gates>>) -> impl FnMut(RequestItem<Vec<u8>>) -> Admitting {
    move |request| {
        let service = request.service.clone();
        let tag = tag_of(&request.body);
        let mut g = gates.lock().unwrap();
        assert!(
            g.admitting.insert(service.clone()),
            "a second request to {service:?} was given to admit before the first was admitted"
        );
        g.started.push(request);
        drop(g);
        let gates = Arc::clone(&gates);
        Box::pin(poll_fn(move |cx| {
            let mut g = gates.lock().unwrap();
            if g.open.contains(&service) {
                g.admitting.remove(&service);
                g.admitted.insert(tag);
                Poll::Ready(())
            } else {
                let waker = cx.waker().clone();
                g.wakers.entry(service.clone()).or_default().push(waker);
                Poll::Pending
            }
        }))
    }
}

type Admitting = Pin<Box<dyn Future<Output = ()>>>;

/// A request's body starts with its tag, its index among the requests sent.
fn tag_of(body: &[u8]) -> u32 {
    u32::from_le_bytes(body[..4].try_into().unwrap())
}

/// Records that the future asked to be polled.
#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

// ── The model ─────────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    /// Sent, not read yet.
    Unread,
    /// Read, waiting behind an earlier request to its service.
    Queued,
    /// Given to `admit`, whose future has not completed.
    Admitting,
    Admitted,
    /// A call read after shutdown, so answered `ShuttingDown`.
    Refused,
    /// In a batch that did not decode: a call gets a protocol error, a
    /// fire-and-forget request nothing.
    Undecodable,
    /// Never read: the stream failed first.
    Lost,
}

struct Sent {
    item: RequestItem<Vec<u8>>,
    fate: Fate,
}

enum Frame {
    Heartbeat,
    Batch { tags: Vec<u32>, len: usize },
    Undecodable { tags: Vec<u32> },
}

#[derive(Debug, PartialEq, Eq)]
enum Answer {
    ShuttingDown,
    Protocol,
}

struct Admission {
    future: Option<Pin<Box<dyn Future<Output = ()>>>>,
    woken: Arc<Woken>,
    script: Script,
    shutdown: Shutdown,
    gates: Arc<Mutex<Gates>>,
    responses: UnboundedReceiver<Vec<u8>>,
    answers: HashMap<CallId, Vec<Answer>>,
    going_away: usize,

    limit: usize,
    sent: Vec<Sent>,
    /// Frames sent and not read, with their bytes on the wire.
    unread: VecDeque<(Frame, usize)>,
    unread_bytes: usize,
    /// Per service with a request being admitted: that request, then those
    /// queued behind it with the bytes each counts for.
    services: HashMap<String, (u32, VecDeque<(u32, usize)>)>,
    waiting_bytes: usize,
    open: HashSet<String>,
    end: Option<End>,
    reading: bool,
    triggered: bool,
    expect_going_away: bool,
    finished: bool,
}

impl Admission {
    fn new(limit: usize) -> Self {
        let (reader, script) = scripted();
        let shutdown = Shutdown::new();
        let gates = Arc::<Mutex<Gates>>::default();
        let (tx, responses) = mpsc::unbounded_channel();
        let future = read_requests(
            reader,
            shutdown.triggered(),
            limit,
            tx,
            admit_through(Arc::clone(&gates)),
        );
        let woken = Arc::new(Woken(AtomicBool::new(true)));
        Self {
            future: Some(Box::pin(future)),
            woken,
            script,
            shutdown,
            gates,
            responses,
            answers: HashMap::new(),
            going_away: 0,
            limit,
            sent: Vec::new(),
            unread: VecDeque::new(),
            unread_bytes: 0,
            services: HashMap::new(),
            waiting_bytes: 0,
            open: HashSet::new(),
            end: None,
            reading: true,
            triggered: false,
            expect_going_away: false,
            finished: false,
        }
    }

    fn send(&mut self, payload: &[u8], frame: Frame) {
        self.script.send_frame(payload);
        let bytes = 4 + payload.len();
        self.unread.push_back((frame, bytes));
        self.unread_bytes += bytes;
    }

    /// Polls the future while it has been woken, then advances the model to
    /// where the future should have stopped.
    fn step(&mut self) {
        let waker = Waker::from(Arc::clone(&self.woken));
        let mut cx = Context::from_waker(&waker);
        let mut polls = 0;
        while self.woken.0.swap(false, Ordering::Relaxed) {
            let Some(future) = &mut self.future else {
                break;
            };
            if future.as_mut().poll(&mut cx).is_ready() {
                self.future = None;
            }
            polls += 1;
            assert!(polls < 1000, "the future keeps waking itself");
        }
        self.settle();
        self.check();
    }

    // Admissions that can complete go before reading, as in `read_requests`,
    // which polls them first.
    fn settle(&mut self) {
        loop {
            if self.admit_open() {
                continue;
            }
            if !self.reading || self.waiting_bytes >= self.limit.max(1) {
                break;
            }
            if self.end == Some(End::Reset) {
                self.reading = false;
                for (frame, _) in self.unread.drain(..) {
                    for tag in frame.tags() {
                        self.sent[tag as usize].fate = Fate::Lost;
                    }
                }
                continue;
            }
            match self.unread.pop_front() {
                Some((frame, bytes)) => {
                    self.unread_bytes -= bytes;
                    self.read(frame);
                }
                None if self.end == Some(End::Eof) => self.reading = false,
                None => break,
            }
        }
        self.finished = !self.reading && self.services.is_empty();
    }

    /// Completes the admissions whose gates are open, starting the requests
    /// queued behind them. Returns whether any completed.
    fn admit_open(&mut self) -> bool {
        let mut any = false;
        let open: Vec<String> = self
            .services
            .keys()
            .filter(|service| self.open.contains(*service))
            .cloned()
            .collect();
        for service in open {
            while let Some((tag, queue)) = self.services.get_mut(&service) {
                any = true;
                self.sent[*tag as usize].fate = Fate::Admitted;
                match queue.pop_front() {
                    Some((next, bytes)) => {
                        *tag = next;
                        self.waiting_bytes -= bytes;
                        self.sent[next as usize].fate = Fate::Admitting;
                    }
                    None => {
                        self.services.remove(&service);
                    }
                }
            }
        }
        any
    }

    fn read(&mut self, frame: Frame) {
        match frame {
            Frame::Heartbeat => {}
            Frame::Undecodable { tags } => {
                for tag in tags {
                    self.sent[tag as usize].fate = Fate::Undecodable;
                }
            }
            Frame::Batch { tags, len } => {
                let share = len.div_ceil(tags.len().max(1));
                for tag in tags {
                    let sent = &mut self.sent[tag as usize];
                    if sent.item.call.is_some() && self.triggered {
                        sent.fate = Fate::Refused;
                    } else if let Some((_, queue)) = self.services.get_mut(&sent.item.service) {
                        sent.fate = Fate::Queued;
                        self.waiting_bytes += share;
                        queue.push_back((tag, share));
                    } else {
                        sent.fate = Fate::Admitting;
                        let entry = (tag, VecDeque::new());
                        self.services.insert(sent.item.service.clone(), entry);
                    }
                }
            }
        }
    }

    fn check(&mut self) {
        while let Ok(bytes) = self.responses.try_recv() {
            let batch = Batch::<OutputItem<Vec<u8>>>::from_bytes(bytes).unwrap();
            for item in batch.items {
                match item {
                    OutputItem::Control(ControlItem::GoingAway) => self.going_away += 1,
                    OutputItem::Reply(ReplyItem {
                        call,
                        payload: WireResponse::ShuttingDown,
                    }) => self
                        .answers
                        .entry(call)
                        .or_default()
                        .push(Answer::ShuttingDown),
                    OutputItem::Reply(ReplyItem {
                        call,
                        payload: WireResponse::ProtocolError(_),
                    }) => self.answers.entry(call).or_default().push(Answer::Protocol),
                    other => panic!("unexpected response {other:?}"),
                }
            }
        }

        let gates = self.gates.lock().unwrap();
        let mut started = HashSet::new();
        let mut last = HashMap::new();
        for request in &gates.started {
            let tag = tag_of(&request.body);
            assert!(started.insert(tag), "request {tag} admitted twice");
            let sent = &self.sent[tag as usize].item;
            assert_eq!(request.call, sent.call, "request {tag}'s call");
            assert_eq!(request.service, sent.service, "request {tag}'s service");
            assert_eq!(request.method, sent.method, "request {tag}'s method");
            assert_eq!(request.body, sent.body, "request {tag}'s body");
            if let Some(before) = last.insert(&request.service, tag) {
                assert!(
                    before < tag,
                    "{:?} admitted request {tag} after {before}",
                    request.service
                );
            }
        }

        for (tag, sent) in (0..).zip(&self.sent) {
            let fate = sent.fate;
            let starts = matches!(fate, Fate::Admitting | Fate::Admitted);
            assert_eq!(started.contains(&tag), starts, "request {tag} is {fate:?}");
            let admitted = fate == Fate::Admitted;
            assert_eq!(
                gates.admitted.contains(&tag),
                admitted,
                "request {tag} is {fate:?}"
            );
            if let Some(call) = sent.item.call {
                let expect = match fate {
                    Fate::Refused => vec![Answer::ShuttingDown],
                    Fate::Undecodable => vec![Answer::Protocol],
                    _ => vec![],
                };
                let got = self.answers.get(&call).map_or(&[][..], Vec::as_slice);
                assert_eq!(got, expect, "answers to request {tag}, which is {fate:?}");
            }
        }
        drop(gates);

        // Reading pauses exactly when the queue reaches its limit (or, for 0,
        // holds anything). Batches are read whole, so one may overshoot it.
        let unread = self.script.unread();
        assert!(
            unread >= self.unread_bytes,
            "read {} bytes too many, with {} bytes waiting and a limit of {}",
            self.unread_bytes - unread,
            self.waiting_bytes,
            self.limit
        );
        assert!(
            unread <= self.unread_bytes,
            "stopped reading with {} bytes waiting, under the limit of {}",
            self.waiting_bytes,
            self.limit
        );
        assert_eq!(
            self.going_away,
            usize::from(self.expect_going_away),
            "GoingAway sent"
        );
        assert_eq!(self.future.is_none(), self.finished, "finished");

        if self.finished {
            for (tag, sent) in self.sent.iter().enumerate() {
                assert!(
                    !matches!(sent.fate, Fate::Unread | Fate::Queued | Fate::Admitting),
                    "finished with request {tag} {:?}",
                    sent.fate
                );
            }
        }
    }
}

impl Frame {
    fn tags(&self) -> Vec<u32> {
        match self {
            Frame::Heartbeat => Vec::new(),
            Frame::Batch { tags, .. } | Frame::Undecodable { tags } => tags.clone(),
        }
    }
}

fn draw_service(tc: &TestCase) -> String {
    let i = tc.draw(gs::integers::<usize>().max_value(SERVICES.len() - 1));
    SERVICES[i].to_string()
}

// Weighted so that shutdown and the end of the stream come late enough for
// requests and gates to interleave with them first.
#[hegel::state_machine]
impl Admission {
    /// Sends a batch of up to three requests, to drawn services, as calls
    /// or fire-and-forget, sometimes with a trailing byte so it won't decode.
    #[rule(weight = 4)]
    fn deliver(&mut self, tc: TestCase) {
        tc.assume(self.end.is_none());
        let count = tc.draw(gs::integers::<usize>().max_value(3));
        let mut items = Vec::new();
        let mut tags = Vec::new();
        for _ in 0..count {
            let tag = u32::try_from(self.sent.len()).unwrap();
            let service = draw_service(&tc);
            let call = tc.draw(gs::booleans()).then_some(CallId {
                session: SESSION,
                number: tag.into(),
            });
            let mut body = tag.to_le_bytes().to_vec();
            body.resize(4 + tc.draw(gs::integers::<usize>().max_value(48)), 0xab);
            let item = |body| RequestItem {
                call,
                service: service.clone(),
                method: tag % 4,
                body,
            };
            items.push(item(body.clone()));
            self.sent.push(Sent {
                item: item(body),
                fate: Fate::Unread,
            });
            tags.push(tag);
        }
        let mut bytes = Batch {
            origin: None,
            committed: None,
            items,
        }
        .to_bytes()
        .unwrap();
        let frame = if tc.draw(gs::integers::<u8>().max_value(7)) == 0 {
            bytes.push(0);
            Frame::Undecodable { tags }
        } else {
            Frame::Batch {
                tags,
                len: bytes.len(),
            }
        };
        self.send(&bytes, frame);
        self.step();
    }

    #[rule(weight = 0.3)]
    fn heartbeat(&mut self, tc: TestCase) {
        tc.assume(self.end.is_none());
        self.send(&heartbeat_bytes(), Frame::Heartbeat);
        self.step();
    }

    #[rule(weight = 2)]
    fn open_gate(&mut self, tc: TestCase) {
        let service = draw_service(&tc);
        let mut gates = self.gates.lock().unwrap();
        gates.open.insert(service.clone());
        let wakers = gates.wakers.remove(&service).unwrap_or_default();
        drop(gates);
        wakers.into_iter().for_each(Waker::wake);
        self.open.insert(service);
        self.step();
    }

    #[rule(weight = 1.5)]
    fn close_gate(&mut self, tc: TestCase) {
        let service = draw_service(&tc);
        self.gates.lock().unwrap().open.remove(&service);
        self.open.remove(&service);
        self.step();
    }

    #[rule(weight = 0.3)]
    fn trigger_shutdown(&mut self, _: TestCase) {
        self.shutdown.trigger();
        if !self.triggered {
            self.triggered = true;
            self.expect_going_away = !self.finished;
        }
        self.step();
    }

    /// Ends the stream, at once with a reset or once what is sent is read.
    #[rule(weight = 0.2)]
    fn end_stream(&mut self, tc: TestCase) {
        tc.assume(self.end.is_none());
        let end = if tc.draw(gs::booleans()) {
            End::Eof
        } else {
            End::Reset
        };
        self.script.end(end);
        self.end = Some(end);
        self.step();
    }
}

#[hegel::test(test_cases = 500)]
fn admission_follows_its_model(tc: TestCase) {
    let limits = vec![0, 1, 30, 100, 250, DEFAULT_ADMISSION_QUEUE_BYTES];
    let limit = tc.draw(gs::sampled_from(limits));
    hegel::stateful::machine(Admission::new(limit))
        .steps(100)
        .run(tc);
}
