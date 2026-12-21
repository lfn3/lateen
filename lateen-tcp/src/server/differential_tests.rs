//! `serve_connection` and `serve_spawning` are two implementations of the
//! contract on [`Server`]: the same scripted connection must give the same
//! outcome on both.

use super::{
    DEFAULT_ADMISSION_QUEUE_BYTES, Server,
    scripted::{self, End, scripted_io},
    serve_spawning,
};
use crate::test_format::Bytes;
use hegel::{TestCase, generators as gs};
use lateen_core::{
    BoxFuture, CarryReply, Dispatchers, InFlight, Method, ReadReplyError, ReadRequest,
    ReadRequestError, Reply, ReplyTo, ServiceDispatcher, ServiceRequest, Shutdown, WriteReply,
    codec,
    frame::{Batch, CallId, OutputItem, RequestItem},
    hello::Hello,
    method,
};
use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, sleep, timeout},
};

/// Scripted steps happen on multiples of this.
const TICK: Duration = Duration::from_millis(10);
const GATES: u8 = 3;
const MAX_GRACE_TICKS: u32 = 20;
/// The services requests are drawn for: the last is not registered.
const SERVICES: [&str; 3] = ["A", "B", "Unknown"];

// ── A service whose handlers wait for gates the script opens ─────────────────

/// Waits for gate `admit` to be admitted, and for gate `run` to reply `id`.
struct GatedRequest<const S: usize> {
    id: u64,
    admit: Option<u8>,
    run: Option<u8>,
    reply: ReplyTo<Run<S>>,
}

/// The one method of service `SERVICES[S]`, whose argument and reply are
/// bytes.
struct Run<const S: usize>;

impl<const S: usize> Method for Run<S> {
    const NAME: &'static str = "run";
    const INDEX: u32 = 0;
    type Request = GatedRequest<S>;
    type Arg<'a> = Vec<u8>;
    type Ok<'r> = Vec<u8>;
    type Err = !;

    fn wrap<'r>(outcome: lateen_core::Outcome<'r, Self>) -> lateen_core::Outcome<'static, Self>
    where
        Self: 'r,
    {
        outcome
    }

    fn shorten<'a: 'b, 'b>(ok: &'b Vec<u8>) -> &'b Vec<u8> {
        ok
    }
}

impl<const S: usize> CarryReply<Bytes> for Run<S> {
    fn write_reply(
        outcome: lateen_core::Outcome<'_, Self>,
    ) -> Result<Result<Vec<u8>, Vec<u8>>, io::Error> {
        method::write_infallible::<Bytes, _>(outcome)
    }

    fn read_reply<'r>(
        reply: Result<&'r [u8], &'r [u8]>,
    ) -> Result<lateen_core::Outcome<'r, Self>, ReadReplyError<io::Error>>
    where
        Self: 'r,
    {
        method::read_infallible::<Bytes, _>(reply)
    }
}

fn gated_body(id: u64, admit: Option<u8>, run: Option<u8>) -> Vec<u8> {
    let gate = |gate: Option<u8>| gate.unwrap_or(u8::MAX);
    [&id.to_be_bytes()[..], &[gate(admit), gate(run)]].concat()
}

impl<const S: usize> ServiceRequest for GatedRequest<S> {
    const SERVICE: &'static str = SERVICES[S];
    const METHODS: &'static [&'static str] = &["run"];
    type Response<'r> = lateen_core::Outcome<'static, Run<S>>;
}

impl<const S: usize> WriteReply<Bytes> for GatedRequest<S> {
    fn write_reply(
        reply: lateen_core::Outcome<'static, Run<S>>,
    ) -> Result<Result<Vec<u8>, Vec<u8>>, io::Error> {
        <Run<S> as CarryReply<Bytes>>::write_reply(reply)
    }
}

impl<const S: usize> ReadRequest<'_, Bytes> for GatedRequest<S> {
    fn read_request(_method: u32, body: &[u8]) -> Result<Self, ReadRequestError<io::Error>> {
        let invalid = || ReadRequestError::Format(io::ErrorKind::InvalidData.into());
        let (body, reply) =
            codec::read_call::<Bytes, Run<S>>(body).map_err(ReadRequestError::Format)?;
        let (id, gates) = body.split_first_chunk::<8>().ok_or_else(invalid)?;
        let &[admit, run] = gates else {
            return Err(invalid());
        };
        let gate = |gate| (gate != u8::MAX).then_some(gate);
        Ok(Self {
            id: u64::from_be_bytes(*id),
            admit: gate(admit),
            run: gate(run),
            reply,
        })
    }
}

/// The gates, and what the handlers did when.
struct Shared {
    start: Instant,
    gates: Vec<watch::Sender<bool>>,
    log: Mutex<Vec<(Duration, u64, &'static str)>>,
}

impl Shared {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            gates: (0..GATES).map(|_| watch::channel(false).0).collect(),
            log: Mutex::default(),
        }
    }

    fn open(&self, gate: u8) {
        self.gates[usize::from(gate)].send_replace(true);
    }

    async fn pass(&self, gate: Option<u8>) {
        if let Some(gate) = gate {
            let mut open = self.gates[usize::from(gate)].subscribe();
            let _ = open.wait_for(|&open| open).await;
        }
    }

    fn log(&self, id: u64, event: &'static str) {
        let at = self.start.elapsed();
        self.log.lock().unwrap().push((at, id, event));
    }
}

/// Logs `dropped` if it is dropped before `done`.
struct Phase<'a> {
    shared: &'a Shared,
    id: u64,
    dropped: &'static str,
}

impl Phase<'_> {
    fn done(self, event: &'static str) {
        self.shared.log(self.id, event);
        std::mem::forget(self);
    }
}

impl Drop for Phase<'_> {
    fn drop(&mut self) {
        self.shared.log(self.id, self.dropped);
    }
}

struct Gated<const S: usize>(Arc<Shared>);

impl<const S: usize> ServiceDispatcher for Gated<S> {
    type Request<'a> = GatedRequest<S>;

    #[expect(clippy::async_yields_async, reason = "admitting yields the reply")]
    fn dispatch<'a>(&'a self, req: GatedRequest<S>) -> BoxFuture<'a, Reply<'a, GatedRequest<S>>> {
        let shared = &*self.0;
        Box::pin(async move {
            let admitting = Phase {
                shared,
                id: req.id,
                dropped: "dropped while admitting",
            };
            shared.pass(req.admit).await;
            admitting.done("admitted");
            let reply: Reply<'a, GatedRequest<S>> = Box::pin(async move {
                let running = Phase {
                    shared,
                    id: req.id,
                    dropped: "dropped while running",
                };
                shared.pass(req.run).await;
                running.done("finished");
                req.reply.send(Ok(req.id.to_be_bytes().to_vec()))
            });
            reply
        })
    }
}

// ── The script ───────────────────────────────────────────────────────────────

#[derive(Debug)]
enum Step {
    /// Lets this many ticks pass.
    Wait(u32),
    Send(Vec<Item>),
    /// A frame that is not a well-formed batch, most likely.
    Garbage(Vec<u8>),
    Open(u8),
    Trigger,
    /// Closes the client's sending side. Later sends are skipped.
    Close,
}

#[derive(Debug)]
struct Item {
    call: bool,
    service: usize,
    admit: Option<u8>,
    run: Option<u8>,
}

#[derive(Debug)]
struct Script {
    // Nothing the script causes (a handler finishing, the client closing)
    // may happen at the instant the connection is given up: the two paths
    // poll in different orders, so such a tie may go either way on each. So
    // a grace period ends half a tick off the steps, or is zero and `play`
    // gives the trigger an instant of its own. `None` is `Continue`, and zero
    // `Cancel` (see `in_flight`).
    grace: Option<Duration>,
    queue_bytes: usize,
    steps: Vec<Step>,
}

fn draw_script(tc: &TestCase) -> Script {
    let gate = || gs::optional(gs::integers::<u8>().max_value(GATES - 1));
    let item = hegel::compose!(|tc| {
        Item {
            call: tc.draw(gs::booleans()),
            service: tc.draw(gs::integers::<usize>().max_value(SERVICES.len() - 1)),
            admit: tc.draw(gate()),
            run: tc.draw(gate()),
        }
    });
    let items = gs::vecs(item).max_size(3);
    let step = hegel::compose!(|tc| {
        match tc.draw(gs::integers::<u8>().max_value(9)) {
            0..=2 => Step::Send(tc.draw(&items)),
            3..=4 => Step::Wait(tc.draw(gs::integers::<u32>().min_value(1).max_value(5))),
            5..=6 => Step::Open(tc.draw(gs::integers::<u8>().max_value(GATES - 1))),
            7 => Step::Trigger,
            8 => Step::Close,
            _ => Step::Garbage(tc.draw(gs::binary().max_size(16))),
        }
    });
    let ticks = gs::integers::<u32>()
        .min_value(1)
        .max_value(MAX_GRACE_TICKS);
    // Zero often: it is where a connection is given up the moment it says
    // it is going away.
    let grace = match tc.draw(gs::integers::<u8>().max_value(3)) {
        0 => None,
        1 => Some(Duration::ZERO),
        _ => Some(TICK * tc.draw(ticks) - TICK / 2),
    };
    Script {
        grace,
        queue_bytes: tc.draw(gs::sampled_from(vec![
            0,
            1,
            64,
            DEFAULT_ADMISSION_QUEUE_BYTES,
        ])),
        steps: tc.draw(gs::vecs(step).max_size(20)),
    }
}

impl Script {
    fn in_flight(&self) -> InFlight {
        match self.grace {
            None => InFlight::Continue,
            Some(Duration::ZERO) => InFlight::Cancel,
            Some(grace) => InFlight::grace(move || sleep(grace)),
        }
    }
}

/// Plays the script's steps as the client, then opens every gate and
/// closes, so that every run ends.
async fn play(script: &Script, client: &scripted::Script, shared: &Shared, shutdown: &Shutdown) {
    client.send_frame(&Hello::of::<Bytes>().to_bytes());
    let mut ids = 0..;
    let mut closed = false;
    for step in &script.steps {
        match step {
            Step::Wait(ticks) => sleep(TICK * *ticks).await,
            Step::Send(_) | Step::Garbage(_) if closed => {}
            Step::Send(items) => {
                let items = items.iter().map(|item| {
                    let id = ids.next().unwrap();
                    RequestItem {
                        call: item.call.then_some(CallId {
                            session: 1,
                            number: id,
                        }),
                        service: SERVICES[item.service].into(),
                        method: 0,
                        body: gated_body(id, item.admit, item.run),
                    }
                });
                let batch = Batch {
                    origin: None,
                    committed: None,
                    items: items.collect(),
                };
                client.send_frame(&batch.to_bytes().unwrap());
            }
            Step::Garbage(bytes) => client.send_frame(bytes),
            Step::Open(gate) => shared.open(*gate),
            // With no grace the trigger is the deadline.
            Step::Trigger if script.grace == Some(Duration::ZERO) => {
                sleep(TICK / 2).await;
                shutdown.trigger();
                sleep(TICK / 2).await;
            }
            Step::Trigger => shutdown.trigger(),
            Step::Close => {
                if !std::mem::replace(&mut closed, true) {
                    client.end(End::Eof);
                }
            }
        }
    }
    // Longer than the longest grace period, so one triggered in the script
    // runs out while handlers still wait.
    sleep(TICK * (MAX_GRACE_TICKS + 1)).await;
    (0..GATES).for_each(|gate| shared.open(gate));
    if !closed {
        client.end(End::Eof);
    }
}

// ── Running it ───────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug)]
enum Path {
    Connection,
    Spawning,
}

/// What the client and the handlers saw.
#[derive(Debug, PartialEq)]
struct Outcome {
    /// Each item the server wrote after its hello, with when, sorted: the
    /// order of items written at one instant is not part of the contract.
    written: Vec<(Duration, String)>,
    /// When the server shut its writing side down.
    shut_down: Option<Duration>,
    /// When the server let go of the connection.
    dropped: Option<Duration>,
    /// When serving completed, if it did.
    completed: Option<Duration>,
    /// Each handler's events, with when, sorted.
    handlers: Vec<(Duration, u64, &'static str)>,
}

impl Outcome {
    fn wrote(&self, text: &str) -> bool {
        self.written.iter().any(|(_, item)| item.contains(text))
    }

    fn handled(&self, text: &str) -> bool {
        self.handlers
            .iter()
            .any(|(_, _, event)| event.contains(text))
    }
}

/// Longer than any script runs, so only a server that never completes
/// reaches it.
const HANG: Duration = Duration::from_secs(3600);

fn serve(script: &Script, path: Path) -> Outcome {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let start = Instant::now();
        let (io, client, recording) = scripted_io();
        let shared = Arc::new(Shared::new());
        let shutdown = Shutdown::new();
        let dispatchers = Dispatchers::<Bytes>::new()
            .register(Gated::<0>(Arc::clone(&shared)))
            .register(Gated::<1>(Arc::clone(&shared)));

        let serving = async {
            match path {
                Path::Connection => {
                    Server::from(dispatchers)
                        .shutdown(shutdown.clone(), script.in_flight())
                        .admission_queue_bytes(script.queue_bytes)
                        .heartbeat_interval(None)
                        .liveness_timeout(None)
                        .serve_connection(io)
                        .await
                        .unwrap();
                }
                Path::Spawning => {
                    let dispatchers = Arc::new(dispatchers);
                    serve_spawning(
                        io,
                        dispatchers,
                        shutdown.clone(),
                        script.in_flight(),
                        script.queue_bytes,
                        None,
                        None,
                    )
                    .await;
                }
            }
            start.elapsed()
        };
        let (completed, ()) = tokio::join!(
            timeout(HANG, serving),
            play(script, &client, &shared, &shutdown),
        );

        let wire = recording.get();
        let mut written: Vec<_> = (wire.frames.iter().skip(1))
            .flat_map(|(at, frame)| describe(frame).into_iter().map(|item| (*at, item)))
            .collect();
        written.sort();
        let mut handlers = shared.log.lock().unwrap().clone();
        handlers.sort();
        Outcome {
            written,
            shut_down: wire.shut_down,
            dropped: wire.dropped,
            completed: completed.ok(),
            handlers,
        }
    })
}

/// The items of one frame the server wrote, as text that compares.
fn describe(frame: &[u8]) -> Vec<String> {
    match Batch::<OutputItem<Vec<u8>>>::from_bytes(frame.to_vec()) {
        Ok(batch) => batch
            .items
            .iter()
            .map(|item| match item {
                OutputItem::Reply(reply) => format!("{}: {:?}", reply.call.number, reply.payload),
                other => format!("{other:?}"),
            })
            .collect(),
        Err(e) => vec![format!("undecodable: {e}")],
    }
}

/// Whatever the script, both ways of serving a connection answer the same
/// calls with the same responses at the same times, say they are going away
/// at the same time, run and cancel the same handlers, and close the
/// connection and complete at the same time.
#[hegel::test(test_cases = 300)]
fn serve_connection_and_serve_spawning_agree(tc: TestCase) {
    let script = draw_script(&tc);
    let connection = serve(&script, Path::Connection);
    let spawning = serve(&script, Path::Spawning);
    tc.note(&format!("serve_connection: {connection:#?}"));
    for (label, seen) in [
        ("refused a call", connection.wrote("ShuttingDown")),
        (
            "answered a protocol error",
            connection.wrote("ProtocolError"),
        ),
        ("cancelled a handler", connection.handled("dropped")),
        ("gave the connection up", connection.shut_down.is_none()),
        ("hung", connection.completed.is_none()),
        (
            "gave the connection up with no grace",
            connection.shut_down.is_none() && script.grace == Some(Duration::ZERO),
        ),
    ] {
        if seen {
            tc.event(label);
        }
    }
    assert_eq!(connection, spawning);
}
