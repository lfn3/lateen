//! Shutting a server down gracefully: calls already running finish, later
//! ones fail with `ShuttingDown` unrun, and connections close without waiting
//! for the grace period unless a client holds them open.

use lateen::{
    CallError, CarryRequest, InFlight, Postcard, Server, ServiceRequest, Shutdown, TcpTransport,
    TransportError,
    frame::{Batch, CallId, ControlItem, OutputItem, ReplyItem, RequestItem},
    framing::{read_frame, write_frame},
    rpc,
};
use std::{
    future::IntoFuture,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinHandle,
};

#[rpc]
pub trait Job {
    /// Waits until the test opens the gate.
    async fn run(&self) -> u32;
    fn ping(&self) -> u32;
    /// Blocks its thread for `ms` milliseconds, so it cannot be cancelled
    /// part-way.
    fn block(&self, ms: u64) -> u32;
}

#[derive(Default)]
struct Gated {
    gate: watch::Sender<bool>,
    started: AtomicU32,
    finished: AtomicU32,
    pings: AtomicU32,
    blocked: AtomicU32,
}

#[derive(Clone)]
struct GatedJob(Arc<Gated>);

impl Job for GatedJob {
    async fn run(&self) -> u32 {
        self.0.started.fetch_add(1, SeqCst);
        let _ = self.0.gate.subscribe().wait_for(|&open| open).await;
        self.0.finished.fetch_add(1, SeqCst) + 1
    }

    fn ping(&self) -> u32 {
        self.0.pings.fetch_add(1, SeqCst) + 1
    }

    fn block(&self, ms: u64) -> u32 {
        self.0.started.fetch_add(1, SeqCst);
        std::thread::sleep(Duration::from_millis(ms));
        self.0.blocked.fetch_add(1, SeqCst) + 1
    }
}

struct Serving {
    state: Arc<Gated>,
    addr: std::net::SocketAddr,
    stop: Shutdown,
    serve: JoinHandle<std::io::Result<()>>,
}

/// Lets requests run for `period` once shutdown is triggered.
fn grace(period: Duration) -> InFlight {
    InFlight::grace(move || tokio::time::sleep(period))
}

async fn serve(in_flight: InFlight) -> Serving {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    serve_on(listener, Shutdown::new(), in_flight)
}

fn serve_on(listener: TcpListener, stop: Shutdown, in_flight: InFlight) -> Serving {
    let state = Arc::new(Gated::default());
    let addr = listener.local_addr().unwrap();
    let server = Server::<Postcard>::new()
        .register(JobDispatcher::new(GatedJob(Arc::clone(&state))))
        .shutdown(stop.clone(), in_flight);
    let serve = tokio::spawn(server.serve_listener(listener));
    Serving {
        state,
        addr,
        stop,
        serve,
    }
}

async fn client(addr: std::net::SocketAddr) -> JobClient<TcpTransport<Postcard>> {
    JobClient::new(TcpTransport::<Postcard>::connect(addr).await.unwrap())
}

/// Makes the peer check on a raw connection, as a client of this crate does.
async fn hello(stream: &mut (impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin)) {
    lateen::framing::write_hello(stream, &lateen::hello::Hello::of::<Postcard>())
        .await
        .unwrap();
    lateen::framing::read_hello(stream, &lateen::hello::Hello::of::<Postcard>())
        .await
        .unwrap();
}

async fn until(mut done: impl FnMut() -> bool) {
    within(async {
        while !done() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn within<T>(f: impl IntoFuture<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("timed out")
}

fn is_shutting_down<T>(result: &Result<T, CallError<!>>) -> bool {
    matches!(
        result,
        Err(CallError::Transport(TransportError::ShuttingDown))
    )
}

/// Pings until the server refuses, which it starts doing once it has seen
/// the shutdown signal.
async fn until_refused(client: &JobClient<TcpTransport<Postcard>>) {
    within(async {
        loop {
            let result = client.ping().await;
            if is_shutting_down(&result) {
                return;
            }
            result.unwrap();
        }
    })
    .await;
}

/// A batch calling `Job.run`.
fn run_request(id: u64) -> Vec<u8> {
    request(id, JobRequest::Run)
}

/// The frame a client sends for call `id` of `req`.
fn request(id: u64, req: JobRequest) -> Vec<u8> {
    let request = RequestItem {
        call: Some(CallId {
            session: 1,
            number: id,
        }),
        service: "Job".into(),
        method: req.method_index(),
        body: CarryRequest::<Postcard>::write_request(req).unwrap(),
    };
    Batch::of(request).to_bytes().unwrap()
}

/// The only item of the next batch the server sends.
async fn read_output(stream: &mut TcpStream) -> OutputItem<Vec<u8>> {
    let raw = within(read_frame(stream)).await.unwrap();
    let batch = Batch::<OutputItem<Vec<u8>>>::from_bytes(raw).unwrap();
    let [item] = <[_; 1]>::try_from(batch.items).unwrap();
    item
}

async fn read_reply(stream: &mut TcpStream) -> ReplyItem<Vec<u8>> {
    match read_output(stream).await {
        OutputItem::Reply(reply) => reply,
        other => panic!("expected a reply, got {other:?}"),
    }
}

async fn read_going_away(stream: &mut TcpStream) {
    let item = read_output(stream).await;
    assert!(
        matches!(item, OutputItem::Control(ControlItem::GoingAway)),
        "got {item:?}"
    );
}

#[tokio::test]
async fn running_calls_finish_and_later_calls_are_refused() {
    let s = serve(InFlight::Continue).await;
    let client = client(s.addr).await;
    let run = tokio::spawn({
        let client = client.clone();
        async move { client.run().await }
    });
    until(|| s.state.started.load(SeqCst) == 1).await;

    s.stop.trigger();
    until_refused(&client).await;
    assert!(is_shutting_down(&client.run().await));

    s.state.gate.send_replace(true);
    assert_eq!(within(run).await.unwrap().unwrap(), 1);
    // The client stopped sending when it heard the server was going away, so
    // the server is done once `run` is answered, well before the grace
    // period, though the client is still alive.
    within(s.serve).await.unwrap().unwrap();
    assert_eq!(s.state.started.load(SeqCst), 1);
    assert_eq!(s.state.finished.load(SeqCst), 1);
}

#[tokio::test]
async fn idle_connections_close_without_waiting_for_the_grace_period() {
    let s = serve(InFlight::Continue).await;
    let clients = [client(s.addr).await, client(s.addr).await];
    for client in &clients {
        client.ping().await.unwrap();
    }

    s.stop.trigger();
    within(s.serve).await.unwrap().unwrap();
    for client in &clients {
        assert!(is_shutting_down(&client.ping().await));
    }
    assert!(TcpStream::connect(s.addr).await.is_err());
}

/// A request the client sent before it heard the server was going away is
/// answered with `ShuttingDown` and never run.
#[tokio::test]
async fn requests_read_after_shutdown_are_refused_unrun() {
    let s = serve(InFlight::Continue).await;
    let mut stream = TcpStream::connect(s.addr).await.unwrap();
    hello(&mut stream).await;
    write_frame(&mut stream, &run_request(1)).await.unwrap();
    until(|| s.state.started.load(SeqCst) == 1).await;

    s.stop.trigger();
    read_going_away(&mut stream).await;

    write_frame(&mut stream, &run_request(2)).await.unwrap();
    let refused = read_reply(&mut stream).await;
    assert_eq!(refused.call.number, 2);
    assert!(matches!(
        refused.payload,
        lateen::WireResponse::ShuttingDown
    ));

    s.state.gate.send_replace(true);
    let answered = read_reply(&mut stream).await;
    assert_eq!(answered.call.number, 1);
    assert!(matches!(answered.payload, lateen::WireResponse::Ok(_)));

    stream.shutdown().await.unwrap();
    within(s.serve).await.unwrap().unwrap();
    assert!(
        read_frame(&mut stream).await.is_err(),
        "connection still open"
    );
    assert_eq!(s.state.started.load(SeqCst), 1);
}

/// A client that never closes its side holds the connection open until the
/// grace period runs out. The server then drops it and cancels its handlers.
#[tokio::test]
async fn the_grace_period_drops_connections_a_client_holds_open() {
    let s = serve(grace(Duration::from_millis(100))).await;
    let mut stream = TcpStream::connect(s.addr).await.unwrap();
    hello(&mut stream).await;
    write_frame(&mut stream, &run_request(1)).await.unwrap();
    until(|| s.state.started.load(SeqCst) == 1).await;

    s.stop.trigger();
    within(s.serve).await.unwrap().unwrap();

    read_going_away(&mut stream).await;
    assert!(within(read_frame(&mut stream)).await.is_err());
    // The handler future, the only other holder of the state, is gone.
    until(|| Arc::strong_count(&s.state) == 1).await;
    assert_eq!(s.state.finished.load(SeqCst), 0);
}

/// With `Cancel`, the server drops each connection as soon as shutdown is
/// triggered, cancelling its handlers, though it still tells the client it is
/// going away first.
#[tokio::test]
async fn cancel_drops_connections_at_once() {
    let s = serve(InFlight::Cancel).await;
    let mut stream = TcpStream::connect(s.addr).await.unwrap();
    hello(&mut stream).await;
    write_frame(&mut stream, &run_request(1)).await.unwrap();
    until(|| s.state.started.load(SeqCst) == 1).await;

    s.stop.trigger();
    within(s.serve).await.unwrap().unwrap();

    read_going_away(&mut stream).await;
    assert!(within(read_frame(&mut stream)).await.is_err());
    until(|| Arc::strong_count(&s.state) == 1).await;
    assert_eq!(s.state.finished.load(SeqCst), 0);
}

/// Every call racing a shutdown either runs and gets its answer, or fails
/// with `ShuttingDown` and does not run. None is left unsure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_racing_a_shutdown_either_run_or_are_refused() {
    for _ in 0..20 {
        let s = serve(InFlight::Continue).await;
        let mut callers = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let client = client(s.addr).await;
            for _ in 0..8 {
                let client = client.clone();
                callers.spawn(async move {
                    let mut answered = 0;
                    loop {
                        match client.ping().await {
                            Ok(_) => answered += 1,
                            result if is_shutting_down(&result) => return answered,
                            other => panic!("expected an answer or ShuttingDown, got {other:?}"),
                        }
                    }
                });
            }
        }
        until(|| s.state.pings.load(SeqCst) > 100).await;

        s.stop.trigger();
        let mut answered = 0;
        while let Some(caller) = within(callers.join_next()).await {
            answered += caller.unwrap();
        }
        within(s.serve).await.unwrap().unwrap();
        assert_eq!(answered, s.state.pings.load(SeqCst));
    }
}

/// `serve_connection` shuts down the same way without spawning: here the
/// server and client share one task.
#[tokio::test(flavor = "current_thread")]
async fn serve_connection_shuts_down_without_spawning() {
    let state = Arc::new(Gated::default());
    let stop = Shutdown::new();
    let server = Server::<Postcard>::new()
        .register(JobDispatcher::new(GatedJob(Arc::clone(&state))))
        .shutdown(stop.clone(), InFlight::Continue);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (transport, driver) =
        TcpTransport::<Postcard>::from_stream(TcpStream::connect(addr).await.unwrap());
    let (stream, _) = listener.accept().await.unwrap();
    let client = JobClient::new(transport);

    let calls = async {
        let run = client.run();
        let rest = async {
            until(|| state.started.load(SeqCst) == 1).await;
            stop.trigger();
            // Refused by the server or, once it has heard, by the client.
            loop {
                match client.ping().await {
                    Ok(_) => {}
                    result if is_shutting_down(&result) => break,
                    other => panic!("expected an answer or ShuttingDown, got {other:?}"),
                }
            }
            state.gate.send_replace(true);
        };
        let (run, ()) = tokio::join!(run, rest);
        assert_eq!(run.unwrap(), 1);
    };
    let (served, (), ()) =
        within(async { tokio::join!(server.serve_connection(stream), calls, driver) }).await;
    served.unwrap();
    assert!(is_shutting_down(&client.ping().await));
    assert_eq!(
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks(),
        0
    );
}

/// `serve_connection` applies the grace period itself, dropping a connection
/// whose client holds it open, and cancelling its handler.
#[tokio::test(flavor = "current_thread")]
async fn serve_connection_drops_the_connection_after_the_grace_period() {
    let state = Arc::new(Gated::default());
    let stop = Shutdown::new();
    let server = Server::<Postcard>::new()
        .register(JobDispatcher::new(GatedJob(Arc::clone(&state))))
        .shutdown(stop.clone(), grace(Duration::from_millis(100)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, _) = listener.accept().await.unwrap();

    let held_open = async {
        hello(&mut client).await;
        write_frame(&mut client, &run_request(1)).await.unwrap();
        until(|| state.started.load(SeqCst) == 1).await;
        stop.trigger();
    };
    let (served, ()) =
        within(async { tokio::join!(server.serve_connection(stream), held_open) }).await;
    served.unwrap();

    read_going_away(&mut client).await;
    assert!(within(read_frame(&mut client)).await.is_err());
    assert_eq!(state.finished.load(SeqCst), 0);
}

/// Dropping `serve` after shutdown is triggered stops nothing: connections
/// already accepted still finish their calls and close.
#[tokio::test]
async fn dropping_serve_after_triggering_lets_connections_finish() {
    let s = serve(InFlight::Continue).await;
    let client = client(s.addr).await;
    let run = tokio::spawn({
        let client = client.clone();
        async move { client.run().await }
    });
    until(|| s.state.started.load(SeqCst) == 1).await;

    s.stop.trigger();
    s.serve.abort();
    s.state.gate.send_replace(true);
    assert_eq!(within(run).await.unwrap().unwrap(), 1);
    assert!(is_shutting_down(&client.ping().await));
}

/// With a `Shutdown` attached, only triggering it shuts connections down:
/// dropping `serve` leaves them serving.
#[tokio::test]
async fn dropping_serve_without_triggering_leaves_connections_serving() {
    let s = serve(InFlight::Continue).await;
    let client = client(s.addr).await;
    client.ping().await.unwrap();

    s.serve.abort();
    assert!(s.serve.await.unwrap_err().is_cancelled());
    client.ping().await.unwrap();

    s.stop.trigger();
    until_refused(&client).await;
}

/// Clients that connected before shutdown but were not yet accepted are
/// served, so they hear the server is going away instead of being reset.
#[tokio::test]
async fn connections_waiting_to_be_accepted_are_told_the_server_is_going_away() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    // Connected before the server runs, so they wait in the backlog, with
    // the peer check left to their drivers.
    let mut clients = Vec::new();
    for _ in 0..2 {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (transport, driver) = TcpTransport::<Postcard>::from_stream(stream);
        tokio::spawn(driver);
        clients.push(JobClient::new(transport));
    }
    let stop = Shutdown::new();
    stop.trigger();
    let s = serve_on(listener, stop, InFlight::Continue);

    for client in &clients {
        match within(client.ping()).await {
            // Read before the connection saw the shutdown, so it ran.
            Ok(_) => {}
            result => assert!(is_shutting_down(&result), "got {result:?}"),
        }
        until_refused(client).await;
    }
    within(s.serve).await.unwrap().unwrap();
}

/// Even with `Cancel`, clients waiting to be accepted hear the server is
/// going away, and the calls they sent are refused unrun, rather than being
/// reset.
#[tokio::test]
async fn cancel_tells_queued_connections_the_server_is_going_away() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut streams = Vec::new();
    for id in 0..2 {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        lateen::framing::write_hello(&mut stream, &lateen::hello::Hello::of::<Postcard>())
            .await
            .unwrap();
        write_frame(&mut stream, &run_request(id)).await.unwrap();
        streams.push(stream);
    }
    let stop = Shutdown::new();
    stop.trigger();
    let s = serve_on(listener, stop, InFlight::Cancel);

    for (id, stream) in (0..).zip(&mut streams) {
        lateen::framing::read_hello(stream, &lateen::hello::Hello::of::<Postcard>())
            .await
            .unwrap();
        read_going_away(stream).await;
        let refused = read_reply(stream).await;
        assert_eq!(refused.call.number, id);
        assert!(matches!(
            refused.payload,
            lateen::WireResponse::ShuttingDown
        ));
    }
    within(s.serve).await.unwrap().unwrap();
    assert_eq!(s.state.started.load(SeqCst), 0);
}

/// Past the grace period, `serve` cancels the handlers still running, and
/// returns only once they have stopped: here, once a handler that cannot be
/// interrupted has finished.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_waits_for_cancelled_handlers_to_stop() {
    let s = serve(grace(Duration::from_millis(50))).await;
    let mut stream = TcpStream::connect(s.addr).await.unwrap();
    hello(&mut stream).await;
    write_frame(&mut stream, &request(1, JobRequest::Block(500)))
        .await
        .unwrap();
    until(|| s.state.started.load(SeqCst) == 1).await;

    s.stop.trigger();
    within(s.serve).await.unwrap().unwrap();
    assert_eq!(s.state.blocked.load(SeqCst), 1);
}

// ── A client's own shutdown ───────────────────────────────────────────────────

/// A client that shuts down on `stop`, with its driver spawned.
async fn client_until(
    addr: std::net::SocketAddr,
    stop: &Shutdown,
    in_flight: InFlight,
) -> (JobClient<TcpTransport<Postcard>>, JoinHandle<()>) {
    let stream = TcpStream::connect(addr).await.unwrap();
    let (transport, driver) = TcpTransport::<Postcard>::builder()
        .shutdown(stop.clone(), in_flight)
        .from_stream(stream);
    (JobClient::new(transport), tokio::spawn(driver))
}

/// The client refuses later calls unsent, and the server, though still
/// serving, answers the call in flight, then closes the connection.
#[tokio::test]
async fn a_client_shutting_down_still_gets_replies_to_calls_in_flight() {
    let s = serve(InFlight::Continue).await;
    let stop = Shutdown::new();
    let (client, driver) = client_until(s.addr, &stop, InFlight::Continue).await;
    let running = tokio::spawn({
        let client = client.clone();
        async move { client.run().await }
    });
    until(|| s.state.started.load(SeqCst) == 1).await;

    stop.trigger();
    let refused = within(client.ping()).await;
    assert!(is_shutting_down(&refused), "got {refused:?}");
    assert_eq!(s.state.pings.load(SeqCst), 0, "a refused call ran");

    s.state.gate.send_replace(true);
    assert_eq!(within(running).await.unwrap().unwrap(), 1);
    // The server closed the connection once it had answered.
    within(driver).await.unwrap();
    assert!(!s.serve.is_finished(), "the server shut down too");
}

#[tokio::test]
async fn a_client_cancelling_on_shutdown_fails_calls_in_flight_at_once() {
    let s = serve(InFlight::Continue).await;
    let stop = Shutdown::new();
    let (client, driver) = client_until(s.addr, &stop, InFlight::Cancel).await;
    let running = tokio::spawn({
        let client = client.clone();
        async move { client.run().await }
    });
    until(|| s.state.started.load(SeqCst) == 1).await;

    stop.trigger();
    let cancelled = within(running).await.unwrap();
    assert!(
        matches!(
            cancelled,
            Err(CallError::Transport(TransportError::ConnectionClosed))
        ),
        "got {cancelled:?}"
    );
    within(driver).await.unwrap();
    let refused = within(client.ping()).await;
    assert!(is_shutting_down(&refused), "got {refused:?}");
}

/// One trigger stops a server and its clients together.
#[tokio::test]
async fn one_shutdown_stops_a_server_and_its_clients() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stop = Shutdown::new();
    let s = serve_on(listener, stop.clone(), InFlight::Continue);
    let (client, driver) = client_until(s.addr, &stop, InFlight::Continue).await;
    assert_eq!(within(client.ping()).await.unwrap(), 1);

    stop.trigger();
    within(driver).await.unwrap();
    within(s.serve).await.unwrap().unwrap();
    let refused = within(client.ping()).await;
    assert!(is_shutting_down(&refused), "got {refused:?}");
}
