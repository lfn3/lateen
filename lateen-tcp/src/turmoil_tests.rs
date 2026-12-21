//! The TCP transport and server over turmoil's simulated network, where
//! latency, partitions, crashes and resets are scripted and time is virtual.
//!
//! Turmoil's TCP drops what a partition catches rather than retransmitting
//! it, so a partition that heals is modelled with `hold` and `release`, and
//! `partition` only stands for a link that never recovers.

use crate::{
    Server,
    framing::{encode_len_prefix, greet, read_frame, write_frame, write_hello},
    server::{AcceptOnce, DEFAULT_HEARTBEAT_INTERVAL, Listener, accept_retrying},
    tcp::{DEFAULT_LIVENESS_TIMEOUT, TcpTransport, TcpTransportBuilder},
    test_format::Bytes,
};
use hegel::TestCase;
use hegel::generators as gs;
use lateen_core::{
    BoxFuture, CarryReply, EncodedTransport, Flat, Format, InFlight, Method, Outcome,
    ReadReplyError, ReadRequest, ReadRequestError, Reply, ReplyTo, ServiceDispatcher,
    ServiceRequest, Shutdown, TransportError, WireResponse, WriteReply, codec,
    frame::{Batch, CallId, ControlItem, OutputItem, ReplyItem, RequestItem},
    hello::{ByteOrder, Hello, Incompatible, PeerHello},
    method,
};
use std::{
    collections::VecDeque,
    io,
    net::Ipv4Addr,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWriteExt, ReadBuf},
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};
use turmoil::{
    Builder, Sim,
    net::{TcpListener, TcpStream},
};

const SERVER: &str = "server";
const PORT: u16 = 9000;

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// A simulation whose messages each take between `min` and `max` to cross a
/// link.
fn sim<'a>(seed: u64, min: Duration, max: Duration) -> Sim<'a> {
    Builder::new()
        .rng_seed(seed)
        .min_message_latency(min)
        .max_message_latency(max)
        .simulation_duration(Duration::from_secs(120))
        .build()
}

// ── An echo service that records what its handler does ──────────────────────

/// Returns `id` after sleeping for `delay`.
struct EchoRequest {
    id: u64,
    delay: Duration,
    reply: ReplyTo<EchoBytes>,
}

/// The one method of `Echo`, whose argument and reply are bytes.
struct EchoBytes;

impl Method for EchoBytes {
    const NAME: &'static str = "echo";
    const INDEX: u32 = 0;
    type Request = EchoRequest;
    type Arg<'a> = Vec<u8>;
    type Ok<'r> = Vec<u8>;
    type Err = !;

    fn wrap<'r>(outcome: Outcome<'r, Self>) -> Outcome<'static, Self>
    where
        Self: 'r,
    {
        outcome
    }

    fn shorten<'a: 'b, 'b>(ok: &'b Vec<u8>) -> &'b Vec<u8> {
        ok
    }
}

impl CarryReply<Bytes> for EchoBytes {
    fn write_reply(outcome: Outcome<'_, Self>) -> Result<Result<Vec<u8>, Vec<u8>>, io::Error> {
        method::write_infallible::<Bytes, _>(outcome)
    }

    fn read_reply<'r>(
        reply: Result<&'r [u8], &'r [u8]>,
    ) -> Result<Outcome<'r, Self>, ReadReplyError<io::Error>>
    where
        Self: 'r,
    {
        method::read_infallible::<Bytes, _>(reply)
    }
}

fn echo_body(id: u64, delay: Duration) -> Vec<u8> {
    let delay = u64::try_from(delay.as_millis()).unwrap();
    [id.to_be_bytes(), delay.to_be_bytes()].concat()
}

impl ServiceRequest for EchoRequest {
    const SERVICE: &'static str = "Echo";
    const METHODS: &'static [&'static str] = &["echo"];
    type Response<'r> = Outcome<'static, EchoBytes>;
}

impl WriteReply<Bytes> for EchoRequest {
    fn write_reply(
        reply: Outcome<'static, EchoBytes>,
    ) -> Result<Result<Vec<u8>, Vec<u8>>, io::Error> {
        <EchoBytes as CarryReply<Bytes>>::write_reply(reply)
    }
}

impl ReadRequest<'_, Bytes> for EchoRequest {
    fn read_request(method: u32, body: &[u8]) -> Result<Self, ReadRequestError<io::Error>> {
        if method != EchoBytes::INDEX {
            return Err(ReadRequestError::UnknownMethod);
        }
        let (body, reply) =
            codec::read_call::<Bytes, EchoBytes>(body).map_err(ReadRequestError::Format)?;
        let field = |at: usize| {
            body.get(at..at + 8)
                .and_then(|bytes| bytes.try_into().ok())
                .map(u64::from_be_bytes)
                .ok_or(ReadRequestError::Format(io::ErrorKind::InvalidData.into()))
        };
        Ok(Self {
            id: field(0)?,
            delay: ms(field(8)?),
            reply,
        })
    }
}

/// The ids of the calls whose handlers started, and of those that finished.
#[derive(Default)]
struct Log {
    started: Mutex<Vec<u64>>,
    finished: Mutex<Vec<u64>>,
}

impl Log {
    fn started(&self, id: u64) -> bool {
        self.started.lock().unwrap().contains(&id)
    }

    fn finished(&self, id: u64) -> bool {
        self.finished.lock().unwrap().contains(&id)
    }
}

struct Echo(Arc<Log>);

impl ServiceDispatcher for Echo {
    type Request<'a> = EchoRequest;

    fn dispatch<'a>(&'a self, req: EchoRequest) -> BoxFuture<'a, Reply<'a, EchoRequest>> {
        let log = Arc::clone(&self.0);
        let reply: Reply<'a, EchoRequest> = Box::pin(async move {
            log.started.lock().unwrap().push(req.id);
            sleep(req.delay).await;
            log.finished.lock().unwrap().push(req.id);
            req.reply.send(Ok(req.id.to_be_bytes().to_vec()))
        });
        Box::pin(std::future::ready(reply))
    }
}

// ── The server host ──────────────────────────────────────────────────────────

/// What goes wrong with one accept attempt.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// The connection was reset before it was accepted.
    Reset,
    /// Out of resources: the connection stays queued for the next attempt.
    Exhausted,
}

/// A simulated listener that fails accept attempts as scripted, behind the
/// accept policy of the real `TcpListener`.
struct SimListener {
    listener: TcpListener,
    faults: Arc<Mutex<VecDeque<Fault>>>,
    queued: Option<TcpStream>,
}

impl AcceptOnce for SimListener {
    type Io = TcpStream;

    async fn accept_once(&mut self) -> io::Result<TcpStream> {
        let stream = match self.queued.take() {
            Some(stream) => stream,
            None => self.listener.accept().await?.0,
        };
        let fault = self.faults.lock().unwrap().pop_front();
        match fault {
            None => Ok(stream),
            Some(Fault::Reset) => {
                drop(stream);
                Err(io::ErrorKind::ConnectionReset.into())
            }
            Some(Fault::Exhausted) => {
                self.queued = Some(stream);
                Err(io::ErrorKind::OutOfMemory.into())
            }
        }
    }
}

impl Listener for SimListener {
    type Io = TcpStream;

    fn accept(&mut self) -> impl Future<Output = io::Result<TcpStream>> + Send {
        accept_retrying(self)
    }
}

/// The heartbeat interval and liveness timeout, for both ends of a
/// connection.
#[derive(Clone, Copy, Debug)]
struct Timing {
    heartbeat: Duration,
    liveness: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            heartbeat: DEFAULT_HEARTBEAT_INTERVAL,
            liveness: DEFAULT_LIVENESS_TIMEOUT,
        }
    }
}

impl Timing {
    fn client(self) -> TcpTransportBuilder<Bytes> {
        TcpTransportBuilder::default()
            .heartbeat_interval(Some(self.heartbeat))
            .liveness_timeout(Some(self.liveness))
    }
}

/// State shared between the server host, across restarts, and the test.
#[derive(Clone, Default)]
struct Harness {
    log: Arc<Log>,
    shutdown: Shutdown,
    faults: Arc<Mutex<VecDeque<Fault>>>,
    /// Set once `serve_listener` has returned `Ok`.
    served: Arc<AtomicBool>,
    timing: Timing,
}

impl Harness {
    fn with_timing(timing: Timing) -> Self {
        Self {
            timing,
            ..Self::default()
        }
    }

    fn with_faults(faults: impl IntoIterator<Item = Fault>) -> Self {
        let harness = Self::default();
        harness.faults.lock().unwrap().extend(faults);
        harness
    }

    fn add_server(&self, sim: &mut Sim<'_>) {
        let harness = self.clone();
        sim.host(SERVER, move || {
            let harness = harness.clone();
            async move {
                let listener = SimListener {
                    listener: TcpListener::bind((Ipv4Addr::UNSPECIFIED, PORT)).await?,
                    faults: Arc::clone(&harness.faults),
                    queued: None,
                };
                Server::<Bytes>::new()
                    .register(Echo(Arc::clone(&harness.log)))
                    .shutdown(harness.shutdown.clone(), InFlight::Continue)
                    .heartbeat_interval(Some(harness.timing.heartbeat))
                    .liveness_timeout(Some(harness.timing.liveness))
                    .serve_listener(listener)
                    .await?;
                harness.served.store(true, SeqCst);
                Ok(())
            }
        });
    }
}

// ── The client side ──────────────────────────────────────────────────────────

struct Client<F: Format<Body = Vec<u8>> = Bytes> {
    transport: TcpTransport<F>,
    /// Completes when the connection has closed.
    driver: JoinHandle<()>,
}

/// Connects as `TcpTransport::connect` does, making the peer check first.
async fn connect_as<F: Format<Body = Vec<u8>>>() -> Result<Client<F>, TransportError> {
    let (read, write) = TcpStream::connect((SERVER, PORT)).await?.into_split();
    let (transport, driver) = TcpTransportBuilder::default().greet(read, write).await?;
    Ok(Client {
        transport,
        driver: tokio::spawn(driver),
    })
}

async fn connect() -> Result<Client, TransportError> {
    connect_as().await
}

/// Wraps a new connection as `TcpTransport::from_stream` does, leaving the
/// peer check to the driver.
async fn wrap_as<F: Format<Body = Vec<u8>>>() -> io::Result<Client<F>> {
    let (read, write) = TcpStream::connect((SERVER, PORT)).await?.into_split();
    let (transport, driver) = TcpTransportBuilder::default().with_parts(read, write, false);
    Ok(Client {
        transport,
        driver: tokio::spawn(driver),
    })
}

/// When a read last brought bytes. Turmoil delivers each write as one
/// segment, so on a connection whose peer writes whole frames this is when
/// the last frame arrived.
#[derive(Clone, Default)]
struct LastArrival(Arc<Mutex<Option<Instant>>>);

impl LastArrival {
    fn get(&self) -> Instant {
        self.0.lock().unwrap().expect("nothing arrived")
    }
}

/// A read half that records arrivals in its `LastArrival`.
struct Recorded<R> {
    read: R,
    last: LastArrival,
}

impl<R: AsyncRead + Unpin> AsyncRead for Recorded<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let filled = buf.filled().len();
        let read = Pin::new(&mut self.read).poll_read(cx, buf);
        if buf.filled().len() > filled {
            *self.last.0.lock().unwrap() = Some(Instant::now());
        }
        read
    }
}

/// Connects as `connect` does with `timing`, recording when bytes last
/// arrived from the server.
async fn connect_timed(timing: Timing) -> Result<(Client, LastArrival), TransportError> {
    let (read, write) = TcpStream::connect((SERVER, PORT)).await?.into_split();
    let last = LastArrival::default();
    let read = Recorded {
        read,
        last: last.clone(),
    };
    let (transport, driver) = timing.client().greet(read, write).await?;
    let client = Client {
        transport,
        driver: tokio::spawn(driver),
    };
    Ok((client, last))
}

/// Calls `Echo`, returning the id the reply carries.
async fn echo<F: Format<Body = Vec<u8>>>(
    transport: TcpTransport<F>,
    id: u64,
    delay: Duration,
) -> Result<u64, TransportError> {
    match transport
        .call_encoded("Echo", 0, echo_body(id, delay))
        .await?
    {
        WireResponse::Ok(body) => Ok(u64::from_be_bytes(body.try_into().unwrap())),
        other => panic!("call {id} got {other:?}"),
    }
}

fn spawn_echo(
    transport: &TcpTransport<Bytes>,
    id: u64,
    delay: Duration,
) -> JoinHandle<Result<u64, TransportError>> {
    tokio::spawn(echo(transport.clone(), id, delay))
}

/// Waits, in simulated time, until `done` holds.
async fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(Instant::now() < deadline, "gave up waiting for {what}");
        sleep(ms(1)).await;
    }
}

fn assert_closed(result: Result<u64, TransportError>) {
    assert!(
        matches!(result, Err(TransportError::ConnectionClosed)),
        "got {result:?}"
    );
}

fn assert_unresponsive(result: Result<u64, TransportError>) {
    assert!(
        matches!(result, Err(TransportError::Unresponsive)),
        "got {result:?}"
    );
}

/// Asserts that a call cut off `waited` ago was given up no later than the
/// liveness timeout allows, and no sooner than the server's heartbeats could
/// have stopped.
fn assert_within_liveness_timeout(waited: Duration) {
    let earliest = DEFAULT_LIVENESS_TIMEOUT - DEFAULT_HEARTBEAT_INTERVAL;
    assert!(
        (earliest..=DEFAULT_LIVENESS_TIMEOUT).contains(&waited),
        "given up {waited:?} after the cut"
    );
}

fn assert_refused(result: Result<u64, TransportError>) {
    assert!(
        matches!(result, Err(TransportError::ShuttingDown)),
        "got {result:?}"
    );
}

/// Steps `sim` to the end, running `act` between steps.
fn run_with(sim: &mut Sim<'_>, mut act: impl FnMut(&mut Sim<'_>)) {
    while !sim.step().unwrap() {
        act(sim);
    }
}

/// A one-shot request from a client host to the test driving the sim.
#[derive(Clone, Default)]
struct Signal {
    requested: Arc<AtomicBool>,
    done: Arc<AtomicBool>,
}

impl Signal {
    /// Asks the test to act, and waits until it has.
    async fn request(&self) {
        self.requested.store(true, SeqCst);
        eventually("the test to act", || self.done.load(SeqCst)).await;
    }

    /// Runs `act` once, if it was requested.
    fn serve(&self, act: impl FnOnce()) {
        if self.requested.load(SeqCst) && !self.done.load(SeqCst) {
            act();
            self.done.store(true, SeqCst);
        }
    }
}

// ── Latency ──────────────────────────────────────────────────────────────────

/// Concurrent calls from several clients, over links with random latency and
/// handlers finishing in any order, each get their own reply.
#[hegel::test(test_cases = 30)]
fn replies_reach_their_callers_under_latency(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let max_latency = ms(tc.draw(gs::integers::<u64>().max_value(100)));
    let delays = gs::vecs(gs::integers::<u64>().max_value(50))
        .min_size(1)
        .max_size(16);
    let clients = tc.draw(gs::vecs(delays).min_size(1).max_size(3));

    let mut sim = sim(seed, Duration::ZERO, max_latency);
    let harness = Harness::default();
    harness.add_server(&mut sim);
    for (c, delays) in (0u64..).zip(clients) {
        sim.client(format!("client{c}"), async move {
            let client = connect().await?;
            let calls: Vec<_> = (0u64..)
                .zip(delays)
                .map(|(i, delay)| {
                    let id = (c << 32) | i;
                    (id, spawn_echo(&client.transport, id, ms(delay)))
                })
                .collect();
            for (id, call) in calls {
                assert_eq!(call.await??, id);
            }
            Ok(())
        });
    }
    sim.run().unwrap();
}

// ── Partitions ───────────────────────────────────────────────────────────────

/// A partition that heals, as TCP's retransmission would make it, only delays
/// the calls caught in it, whichever way they were going.
#[test]
fn calls_survive_a_partition_that_heals() {
    let mut sim = sim(1, ms(5), ms(5));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    let log = Arc::clone(&harness.log);
    sim.client("client", async move {
        let client = connect().await?;
        let answered = spawn_echo(&client.transport, 1, ms(50));
        eventually("call 1 to start", || log.started(1)).await;
        turmoil::hold("client", SERVER);
        let unsent = spawn_echo(&client.transport, 2, Duration::ZERO);

        sleep(Duration::from_secs(5)).await;
        assert!(log.finished(1) && !log.started(2));
        assert!(!answered.is_finished() && !unsent.is_finished());

        turmoil::release("client", SERVER);
        assert_eq!(answered.await??, 1);
        assert_eq!(unsent.await??, 2);
        assert_eq!(echo(client.transport, 3, Duration::ZERO).await?, 3);
        Ok(())
    });
    sim.run().unwrap();
}

/// A call stranded by a partition fails with `Unresponsive` once nothing,
/// not even a heartbeat, has arrived for the liveness timeout, and later
/// calls fail with `ConnectionClosed`.
#[test]
fn a_partition_fails_calls_within_the_liveness_timeout() {
    let mut sim = sim(2, ms(5), ms(5));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    let log = Arc::clone(&harness.log);
    sim.client("client", async move {
        let client = connect().await?;
        let stranded = spawn_echo(&client.transport, 1, ms(50));
        eventually("call 1 to start", || log.started(1)).await;
        turmoil::partition("client", SERVER);
        let cut = Instant::now();

        assert_unresponsive(stranded.await?);
        assert_within_liveness_timeout(cut.elapsed());
        assert!(log.finished(1), "the reply was lost, not the call");
        timeout(Duration::from_secs(1), client.driver).await??;
        assert_closed(echo(client.transport, 2, Duration::ZERO).await);
        Ok(())
    });
    sim.run().unwrap();
}

/// The server gives up a client cut off by a partition once nothing, not even
/// a heartbeat, has arrived for the liveness timeout. Until then the
/// connection holds a graceful shutdown open, as it waits for every
/// connection to close.
#[test]
fn the_server_gives_up_a_partitioned_client_within_the_liveness_timeout() {
    let mut sim = sim(5, ms(5), ms(5));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    let shutdown = harness.shutdown.clone();
    let served = Arc::clone(&harness.served);
    sim.client("client", async move {
        let client = connect().await?;
        assert_eq!(echo(client.transport, 1, Duration::ZERO).await?, 1);
        turmoil::partition("client", SERVER);
        let cut = Instant::now();
        shutdown.trigger();

        eventually("the server to stop", || served.load(SeqCst)).await;
        assert_within_liveness_timeout(cut.elapsed());
        Ok(())
    });
    sim.run().unwrap();
}

/// Heartbeats both ways keep a quiet connection open past the liveness
/// timeout, whether or not a call is waiting.
#[test]
fn quiet_connections_outlast_the_liveness_timeout() {
    let mut sim = sim(4, ms(5), ms(5));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    sim.client("client", async move {
        let client = connect().await?;
        let quiet = DEFAULT_LIVENESS_TIMEOUT * 3 / 2;
        sleep(quiet).await;
        assert_eq!(echo(client.transport, 1, quiet).await?, 1);
        Ok(())
    });
    sim.run().unwrap();
}

// ── Heartbeats and liveness ──────────────────────────────────────────────────

/// Draws a heartbeat interval, a link's latency range, and a liveness timeout
/// longer than the interval plus a round trip at the top latency, as the
/// builders' docs ask.
fn draw_timing(tc: &TestCase) -> (Timing, Duration, Duration) {
    let heartbeat = tc.draw(gs::integers::<u64>().min_value(20).max_value(500));
    let max_latency = tc.draw(gs::integers::<u64>().max_value(200));
    // Turmoil's latencies cluster near the minimum, so a high minimum is
    // what brings them near the top.
    let min_latency = tc.draw(gs::integers::<u64>().max_value(max_latency));
    // Past a round trip, a margin for the tick each delivery may wait.
    let spare = tc.draw(gs::integers::<u64>().min_value(5).max_value(500));
    let timing = Timing {
        heartbeat: ms(heartbeat),
        liveness: ms(heartbeat + 2 * max_latency + spare),
    };
    (timing, ms(min_latency), ms(max_latency))
}

/// With the liveness timeout longer than the heartbeat interval plus a round
/// trip, heartbeats keep the connection open through idle gaps and long
/// handlers, so every call is answered.
#[hegel::test(test_cases = 30)]
fn heartbeats_keep_quiet_connections_alive(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let (timing, min_latency, max_latency) = draw_timing(&tc);
    let t = u64::try_from(timing.liveness.as_millis()).unwrap();
    let call = gs::tuples!(
        gs::integers::<u64>().max_value(3 * t),
        gs::integers::<u64>().max_value(3 * t)
    );
    let calls = tc.draw(gs::vecs(call).min_size(1).max_size(6));

    let mut sim = sim(seed, min_latency, max_latency);
    Harness::with_timing(timing).add_server(&mut sim);
    sim.client("client", async move {
        let (client, _) = connect_timed(timing).await?;
        let mut running = Vec::new();
        for (id, (idle, delay)) in (0u64..).zip(calls) {
            sleep(ms(idle)).await;
            running.push((id, spawn_echo(&client.transport, id, ms(delay))));
        }
        for (id, call) in running {
            assert_eq!(call.await??, id);
        }
        assert!(!client.driver.is_finished());
        Ok(())
    });
    sim.run().unwrap();
}

/// After a partition at any moment, the driver gives the connection up
/// exactly the liveness timeout after the last frame arrived: every call
/// still waiting then fails with `Unresponsive`, every call answered before
/// the partition is unaffected, and calls made after fail with
/// `ConnectionClosed`.
#[hegel::test(test_cases = 30)]
fn a_partition_is_detected_a_liveness_timeout_after_the_last_frame(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let (timing, min_latency, max_latency) = draw_timing(&tc);
    let t = u64::try_from(timing.liveness.as_millis()).unwrap();
    let call = gs::tuples!(
        gs::integers::<u64>().max_value(2 * t),
        gs::integers::<u64>().max_value(t)
    );
    let calls = tc.draw(gs::vecs(call).max_size(6));
    let partition_after = ms(tc.draw(gs::integers::<u64>().max_value(2 * t)));

    let mut sim = sim(seed, min_latency, max_latency);
    Harness::with_timing(timing).add_server(&mut sim);
    sim.client("client", async move {
        let (client, last) = connect_timed(timing).await?;
        let running: Vec<_> = (0u64..)
            .zip(calls)
            .map(|(id, (start_after, delay))| {
                let transport = client.transport.clone();
                let delay = ms(delay);
                let call = tokio::spawn(async move {
                    sleep(ms(start_after)).await;
                    let started = Instant::now();
                    let result = echo(transport, id, delay).await;
                    (started, result, Instant::now())
                });
                (id, delay, call)
            })
            .collect();
        sleep(partition_after).await;
        turmoil::partition("client", SERVER);
        let cut = Instant::now();

        client.driver.await?;
        let given_up = Instant::now();
        let silence = given_up - last.get();
        // Timers fire on the tick after their deadline.
        assert!(
            (timing.liveness..=timing.liveness + ms(1)).contains(&silence),
            "given up {silence:?} after the last frame"
        );
        assert!(given_up <= cut + timing.liveness + ms(1));

        // The request out, the handler, and the reply back, with a tick of
        // margin at each hop.
        let answerable = |delay| 2 * max_latency + delay + ms(3);
        for (id, delay, call) in running {
            let (started, result, finished) = call.await?;
            match result {
                Ok(got) => assert!(got == id && finished <= cut, "call {id}"),
                Err(TransportError::Unresponsive) => {
                    assert!(started <= given_up && finished == given_up, "call {id}");
                    assert!(
                        started + answerable(delay) > cut,
                        "call {id} was answerable"
                    );
                }
                Err(TransportError::ConnectionClosed) => {
                    assert!(started >= given_up, "call {id} was closed early");
                }
                Err(e) => panic!("call {id} failed: {e:?}"),
            }
        }
        assert_closed(echo(client.transport, u64::MAX, Duration::ZERO).await);
        Ok(())
    });
    sim.run().unwrap();
}

/// The liveness timeout measures the silence between whole frames, not
/// between bytes: a reply whose bytes keep arriving, each well within the
/// timeout of the last, still fails its call with `Unresponsive` if the
/// whole frame takes longer than the timeout to arrive. This pins the
/// builders' advice to make the timeout longer than the largest reply takes
/// to arrive.
#[hegel::test(test_cases = 30)]
fn a_reply_trickling_in_for_longer_than_the_timeout_is_unresponsive(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let t = tc.draw(gs::integers::<u64>().min_value(50).max_value(2000));
    // The heartbeat must arrive, a round trip after the call, inside the
    // timeout that started when the hello did.
    let latency = ms(tc.draw(gs::integers::<u64>().max_value((t / 2 - 5).min(50))));
    let chunks = tc.draw(gs::integers::<u64>().min_value(2).max_value(20));
    let gap = tc.draw(gs::integers::<u64>().min_value(1).max_value(t / 2));
    let spread = chunks * gap;
    // Clear of the boundary by more than the ticks each side may lose.
    tc.assume(spread.abs_diff(t) > 3);
    let timing = Timing {
        heartbeat: Duration::from_secs(3600),
        liveness: ms(t),
    };

    let mut sim = sim(seed, latency, latency);
    // Reads one request, sends a heartbeat, then the reply a chunk each
    // `gap`, so the reply's frame takes `spread` past the heartbeat to arrive.
    sim.host(SERVER, move || async move {
        let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, PORT)).await?;
        let (stream, _) = listener.accept().await?;
        let (mut read, mut write) = stream.into_split();
        greet(&mut read, &mut write, &Hello::of::<Bytes>()).await?;
        let request = Batch::<RequestItem<Vec<u8>>>::from_bytes(read_frame(&mut read).await?)?;
        let call = request.items[0].call.unwrap();
        let heartbeat = Batch::of(OutputItem::<Vec<u8>>::Control(ControlItem::Heartbeat));
        write_frame(&mut write, &heartbeat.to_bytes()?).await?;

        let reply = ReplyItem {
            call,
            payload: WireResponse::Ok(vec![7; 256]),
        };
        let reply = Batch::of(OutputItem::Reply(reply)).to_bytes()?;
        let frame = [&encode_len_prefix(reply.len(), usize::MAX)?[..], &reply].concat();
        let len = u64::try_from(frame.len()).unwrap();
        let at = |i: u64| usize::try_from(i * len / chunks).unwrap();
        for i in 0..chunks {
            sleep(ms(gap)).await;
            write.write_all(&frame[at(i)..at(i + 1)]).await?;
        }
        sleep(ms(10 * t)).await;
        Ok(())
    });
    sim.client("client", async move {
        let (read, write) = TcpStream::connect((SERVER, PORT)).await?.into_split();
        let (transport, driver) = timing.client().greet(read, write).await?;
        tokio::spawn(driver);
        let start = Instant::now();
        let reply = transport.call_encoded("Echo", 0, vec![]).await;
        let result = reply.map(|reply| match reply {
            WireResponse::Ok(body) => body.len(),
            other => panic!("got {other:?}"),
        });
        if spread > t {
            assert!(
                matches!(result, Err(TransportError::Unresponsive)),
                "got {result:?}"
            );
            // The heartbeat arrives a round trip after the call starts.
            let waited = start.elapsed();
            let expected = 2 * latency + timing.liveness;
            assert!(
                (expected..=expected + ms(2)).contains(&waited),
                "given up after {waited:?}, expected {expected:?}"
            );
        } else {
            assert!(matches!(result, Ok(256)), "got {result:?}");
        }
        Ok(())
    });
    sim.run().unwrap();
}

// ── Server restarts ──────────────────────────────────────────────────────────

/// When the server restarts, the client sees its connection close: the calls
/// in flight fail with `ConnectionClosed`, their handlers having been
/// dropped, and so does every later call on that transport. The transport
/// does not reconnect, but a new one reaches the restarted server.
#[test]
fn server_restart_closes_the_connection_and_a_new_one_works() {
    let mut sim = sim(3, ms(1), ms(20));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    let log = Arc::clone(&harness.log);
    let bounce = Signal::default();
    let bounced = bounce.clone();
    sim.client("client", async move {
        let client = connect().await?;
        let calls: Vec<_> = (1..=3)
            .map(|id| spawn_echo(&client.transport, id, Duration::from_secs(1)))
            .collect();
        eventually("every call to start", || (1..=3).all(|id| log.started(id))).await;

        bounced.request().await;
        for call in calls {
            assert_closed(call.await?);
        }
        timeout(Duration::from_secs(1), client.driver).await??;
        assert_closed(echo(client.transport, 4, Duration::ZERO).await);
        assert!((1..=3).all(|id| !log.finished(id)));

        let client = connect().await?;
        assert_eq!(echo(client.transport, 5, Duration::ZERO).await?, 5);
        Ok(())
    });
    run_with(&mut sim, |sim| bounce.serve(|| sim.bounce(SERVER)));
}

// ── Graceful shutdown ────────────────────────────────────────────────────────

/// Shutting down during calls over a slow link: the calls the server has read
/// are answered, one in flight towards it is refused with `ShuttingDown`
/// unrun, and so is one made after the client hears the server is going
/// away. The client then closes, and so the server finishes.
#[test]
fn shutdown_over_a_slow_link_finishes_calls_and_refuses_new_ones() {
    let mut sim = sim(4, ms(100), ms(100));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    sim.client("client", async move {
        let Harness {
            log,
            shutdown,
            served,
            ..
        } = harness;
        let client = connect().await?;
        let calls: Vec<_> = (1..=4)
            .map(|id| spawn_echo(&client.transport, id, ms(300)))
            .collect();
        eventually("every call to start", || (1..=4).all(|id| log.started(id))).await;

        shutdown.trigger();
        // Reaches the server after it starts shutting down, and the client
        // hears it is going away only after sending it.
        let crossing = spawn_echo(&client.transport, 5, Duration::ZERO);
        sleep(ms(150)).await;
        assert_refused(echo(client.transport.clone(), 6, Duration::ZERO).await);
        assert_refused(crossing.await?);

        for (id, call) in (1..=4).zip(calls) {
            assert_eq!(call.await??, id);
        }
        timeout(Duration::from_secs(1), client.driver).await??;
        eventually("the server to finish", || served.load(SeqCst)).await;
        assert!(!log.started(5) && !log.started(6));
        Ok(())
    });
    sim.run().unwrap();
}

/// Whenever shutdown comes, each call either gets its answer, having run, or
/// fails with `ShuttingDown`, having not, and the server finishes. A call the
/// server read before the trigger is answered, and one sent after it is
/// refused.
#[hegel::test(test_cases = 30)]
fn shutdown_answers_or_refuses_every_call(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let max_latency = tc.draw(gs::integers::<u64>().min_value(1).max_value(200));
    let call = gs::tuples!(
        gs::integers::<u64>().max_value(300),
        gs::integers::<u64>().max_value(300)
    );
    let calls = tc.draw(gs::vecs(call).min_size(1).max_size(12));
    let trigger_after = tc.draw(gs::integers::<u64>().max_value(300));
    // Margins for the tick each host's clock may be behind the other's.
    let read_before = move |start: u64| start + max_latency + 2 <= trigger_after;
    let sent_after = move |start: u64| start >= trigger_after + 2;

    let mut sim = sim(seed, Duration::ZERO, ms(max_latency));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    sim.client("client", async move {
        let client = connect().await?;
        let calls: Vec<_> = (0u64..)
            .zip(calls)
            .map(|(id, (start_after, delay))| {
                let transport = client.transport.clone();
                let call = tokio::spawn(async move {
                    sleep(ms(start_after)).await;
                    echo(transport, id, ms(delay)).await
                });
                (id, start_after, call)
            })
            .collect();
        sleep(ms(trigger_after)).await;
        harness.shutdown.trigger();

        for (id, start_after, call) in calls {
            match call.await? {
                Ok(got) => {
                    assert!(got == id && harness.log.finished(id));
                    assert!(!sent_after(start_after), "call {id} ran after the trigger");
                }
                Err(TransportError::ShuttingDown) => {
                    assert!(!harness.log.started(id));
                    assert!(!read_before(start_after), "call {id} was refused");
                }
                Err(e) => panic!("call {id} failed: {e:?}"),
            }
        }
        timeout(Duration::from_secs(5), client.driver).await??;
        eventually("the server to finish", || harness.served.load(SeqCst)).await;
        Ok(())
    });
    sim.run().unwrap();
}

// ── Accepting ────────────────────────────────────────────────────────────────

/// Sends a request for a slow call on a raw connection, sometimes only part
/// of it, then hangs up without waiting for the reply.
async fn hang_up_mid_call(whole: bool) -> turmoil::Result {
    let mut stream = TcpStream::connect((SERVER, PORT)).await?;
    write_hello(&mut stream, &Hello::of::<Bytes>()).await?;
    let request = Batch::of(RequestItem {
        call: Some(CallId {
            session: 0,
            number: 1,
        }),
        service: "Echo".into(),
        method: 0,
        body: echo_body(u64::MAX, ms(20)),
    });
    let mut frame = Vec::new();
    write_frame(&mut frame, &request.to_bytes()?).await?;
    if !whole {
        frame.truncate(frame.len() / 2);
    }
    tokio::io::AsyncWriteExt::write_all(&mut stream, &frame).await?;
    Ok(())
}

/// Connections reset before they are accepted, accept attempts out of
/// resources, and clients hanging up mid-call don't stop the server: a client
/// whose connection was reset sees it close, at connect or at a call, and
/// connects again, every call is answered, and shutdown still finishes.
#[hegel::test(test_cases = 30)]
fn accept_loop_rides_out_resets_and_exhaustion(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let faults = tc.draw(gs::vecs(gs::booleans()).max_size(12));
    let faults = faults.into_iter().map(|reset| match reset {
        true => Fault::Reset,
        false => Fault::Exhausted,
    });
    let clients = tc.draw(gs::integers::<u64>().min_value(1).max_value(3));
    let calls = tc.draw(gs::integers::<u64>().min_value(1).max_value(4));
    let hang_ups = tc.draw(gs::vecs(gs::booleans()).max_size(3));

    let mut sim = sim(seed, Duration::ZERO, ms(10));
    let harness = Harness::with_faults(faults);
    harness.add_server(&mut sim);
    let done = Arc::new(AtomicUsize::new(0));
    for c in 0..clients {
        let done = Arc::clone(&done);
        sim.client(format!("client{c}"), async move {
            let reconnect = async || loop {
                match connect().await {
                    Ok(client) => return client,
                    Err(TransportError::ConnectionClosed | TransportError::Io(_)) => {}
                    Err(e) => panic!("connecting failed: {e:?}"),
                }
            };
            let mut client = reconnect().await;
            for i in 0..calls {
                let id = (c << 32) | i;
                loop {
                    match echo(client.transport.clone(), id, ms(5)).await {
                        Ok(got) => break assert_eq!(got, id),
                        Err(TransportError::ConnectionClosed) => client = reconnect().await,
                        Err(e) => panic!("call {id} failed: {e:?}"),
                    }
                }
            }
            done.fetch_add(1, SeqCst);
            Ok(())
        });
    }
    let finishers = usize::try_from(clients).unwrap() + hang_ups.len();
    for (r, whole) in hang_ups.into_iter().enumerate() {
        let done = Arc::clone(&done);
        sim.client(format!("hang-up{r}"), async move {
            hang_up_mid_call(whole).await?;
            done.fetch_add(1, SeqCst);
            Ok(())
        });
    }
    // Shutting down before a hang-up client connects would refuse it, and
    // leave the server untested against it.
    sim.client("admin", async move {
        eventually("every client to finish", || done.load(SeqCst) == finishers).await;
        harness.shutdown.trigger();
        eventually("the server to finish", || harness.served.load(SeqCst)).await;
        Ok(())
    });
    sim.run().unwrap();
}

/// While out of resources the server backs off between accept attempts, 5 ms
/// doubling, so a connection queued behind three such errors is served 35 ms
/// late, and the next one is not held up.
#[test]
fn accept_backs_off_while_out_of_resources() {
    let mut sim = sim(5, ms(1), ms(1));
    let harness = Harness::with_faults([Fault::Exhausted; 3]);
    harness.add_server(&mut sim);
    sim.client("client", async move {
        let start = Instant::now();
        let client = connect().await?;
        assert_eq!(echo(client.transport, 1, Duration::ZERO).await?, 1);
        let late = start.elapsed();
        assert!(late >= ms(35), "served after {late:?}");

        let start = Instant::now();
        let client = connect().await?;
        assert_eq!(echo(client.transport, 2, Duration::ZERO).await?, 2);
        let prompt = start.elapsed();
        assert!(prompt < ms(10), "served after {prompt:?}");
        Ok(())
    });
    sim.run().unwrap();
}

// ── The peer check ───────────────────────────────────────────────────────────

fn other_order() -> ByteOrder {
    match ByteOrder::NATIVE {
        ByteOrder::Little => ByteOrder::Big,
        ByteOrder::Big => ByteOrder::Little,
    }
}

/// `Bytes`'s hello, as a peer of the other byte order would send it.
fn swapped_hello() -> Vec<u8> {
    Hello {
        byte_order: Some(other_order()),
        ..Hello::of::<Bytes>()
    }
    .to_bytes()
}

fn assert_incompatible<T: std::fmt::Debug>(
    result: Result<T, TransportError>,
    expected: &Incompatible,
) {
    assert!(
        matches!(&result, Err(TransportError::Incompatible(why)) if why == expected),
        "got {result:?}"
    );
}

/// A client of another format is refused at connect, with neither format
/// mistaken for the other, and the server goes on serving clients of its
/// own.
#[test]
fn a_client_of_another_format_is_refused_at_connect() {
    let mut sim = sim(6, ms(1), ms(10));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    sim.client("client", async move {
        let refused = connect_as::<Flat>().await.map(|_| ());
        let expected = Incompatible::Format {
            ours: "flat".into(),
            theirs: "test-bytes".into(),
        };
        assert_incompatible(refused, &expected);

        let client = connect().await?;
        assert_eq!(echo(client.transport, 1, Duration::ZERO).await?, 1);
        Ok(())
    });
    sim.run().unwrap();
}

/// Without the check at connect, the driver makes it before sending any
/// request: a matching client's calls are answered, and a refused one's fail
/// with the reason, unrun.
#[test]
fn the_driver_checks_before_sending() {
    let mut sim = sim(7, ms(1), ms(10));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    let log = Arc::clone(&harness.log);
    sim.client("client", async move {
        let client = wrap_as::<Bytes>().await?;
        assert_eq!(echo(client.transport, 1, Duration::ZERO).await?, 1);

        let client = wrap_as::<Flat>().await?;
        let refused = echo(client.transport.clone(), 2, Duration::ZERO).await;
        let expected = Incompatible::Format {
            ours: "flat".into(),
            theirs: "test-bytes".into(),
        };
        assert_incompatible(refused, &expected);
        timeout(Duration::from_secs(1), client.driver).await??;
        assert_closed(echo(client.transport, 3, Duration::ZERO).await);
        sleep(Duration::from_secs(1)).await;
        assert!(!log.started(2) && !log.started(3));
        Ok(())
    });
    sim.run().unwrap();
}

/// A client and server each of whose liveness timeouts outlasts the other's
/// heartbeat interval connect and are served. Otherwise the client is refused
/// at connect, or by the driver before it sends a request, with the pair that
/// falls short, and nothing runs.
#[hegel::test(test_cases = 30)]
fn timeouts_that_do_not_outlast_the_peers_heartbeats_are_refused(tc: TestCase) {
    let draw = || ms(tc.draw(gs::integers::<u64>().min_value(10).max_value(1000)));
    let server = Timing {
        heartbeat: draw(),
        liveness: draw(),
    };
    let client = Timing {
        heartbeat: draw(),
        liveness: draw(),
    };
    let expected = if client.liveness <= server.heartbeat {
        Some(Incompatible::HeartbeatTooSlow {
            interval: server.heartbeat,
            timeout: client.liveness,
        })
    } else if server.liveness <= client.heartbeat {
        Some(Incompatible::TimeoutTooShort {
            interval: client.heartbeat,
            timeout: server.liveness,
        })
    } else {
        None
    };

    // No latency: a pair that fits only just still fits a round trip.
    let mut sim = sim(
        tc.draw(gs::integers::<u64>()),
        Duration::ZERO,
        Duration::ZERO,
    );
    let harness = Harness::with_timing(server);
    harness.add_server(&mut sim);
    let log = Arc::clone(&harness.log);
    sim.client("client", async move {
        let connected = connect_timed(client).await;
        match &expected {
            None => assert_eq!(echo(connected?.0.transport, 1, Duration::ZERO).await?, 1),
            Some(why) => assert_incompatible(connected.map(|_| ()), why),
        }

        let (read, write) = TcpStream::connect((SERVER, PORT)).await?.into_split();
        let (transport, driver) = client.client().with_parts(read, write, false);
        tokio::spawn(driver);
        let answered = echo(transport, 2, Duration::ZERO).await;
        match &expected {
            None => assert_eq!(answered?, 2),
            Some(why) => assert_incompatible(answered, why),
        }
        sleep(ms(100)).await;
        assert_eq!(log.started(1) || log.started(2), expected.is_none());
        Ok(())
    });
    sim.run().unwrap();
}

/// A client whose values are in the other byte order hears the server's
/// hello, then the connection closes with none of its requests run.
#[test]
fn a_client_of_another_byte_order_is_refused() {
    let mut sim = sim(8, ms(1), ms(10));
    let harness = Harness::default();
    harness.add_server(&mut sim);
    let log = Arc::clone(&harness.log);
    sim.client("client", async move {
        let mut stream = TcpStream::connect((SERVER, PORT)).await?;
        write_frame(&mut stream, &swapped_hello()).await?;
        let request = Batch::of(RequestItem {
            call: Some(CallId {
                session: 0,
                number: 1,
            }),
            service: "Echo".into(),
            method: 0,
            body: echo_body(1, Duration::ZERO),
        });
        write_frame(&mut stream, &request.to_bytes()?).await?;

        let hello = PeerHello::from_bytes(&read_frame(&mut stream).await?)?;
        let timing = Timing::default();
        let expected =
            Hello::of::<Bytes>().with_liveness(Some(timing.heartbeat), Some(timing.liveness));
        assert_eq!(hello, expected.into());
        assert!(
            timeout(Duration::from_secs(1), read_frame(&mut stream))
                .await?
                .is_err()
        );
        assert!(!log.started(1));
        Ok(())
    });
    sim.run().unwrap();
}

/// A server whose values are in the other byte order is refused at connect,
/// and so is one that says something other than hello, or nothing.
#[test]
fn a_server_that_is_not_compatible_is_refused_at_connect() {
    let mut sim = sim(9, ms(1), ms(10));
    sim.host(SERVER, || async {
        let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, PORT)).await?;
        let mut held = Vec::new();
        let mut swapped = Vec::new();
        write_frame(&mut swapped, &swapped_hello()).await?;
        for first in [swapped, b"HTTP/1.1 400 Bad Request\r\n\r\n".to_vec()] {
            let (mut stream, _) = listener.accept().await?;
            tokio::io::AsyncWriteExt::write_all(&mut stream, &first).await?;
            held.push(stream);
        }
        // Says nothing at all.
        let _silent = listener.accept().await?;
        sleep(DEFAULT_LIVENESS_TIMEOUT * 2).await;
        Ok(())
    });
    sim.client("client", async move {
        let swapped = Incompatible::ByteOrder {
            format: "test-bytes".into(),
            ours: Some(ByteOrder::NATIVE),
            theirs: Some(other_order()),
        };
        assert_incompatible(connect().await.map(|_| ()), &swapped);
        assert_incompatible(connect().await.map(|_| ()), &Incompatible::NoHello);

        let start = Instant::now();
        let silent = connect().await.map(|_| ());
        assert!(
            matches!(silent, Err(TransportError::Unresponsive)),
            "got {silent:?}"
        );
        assert_eq!(
            start.elapsed().as_secs(),
            DEFAULT_LIVENESS_TIMEOUT.as_secs()
        );
        Ok(())
    });
    sim.run().unwrap();
}
