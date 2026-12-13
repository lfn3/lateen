//! Shutting a server down with the `_until` methods: calls already running
//! finish, later ones fail with `ShuttingDown` unrun, and connections close
//! without waiting for the grace period unless a client holds them open.

use rpc::{
    CallError, Server, TcpTransport, TransportError,
    frame::{RequestFrame, ResponseFrame},
    framing::{read_frame, write_frame},
    rpc,
};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    sync::{oneshot, watch},
    task::JoinHandle,
};

#[rpc]
pub trait Job {
    /// Waits until the test opens the gate.
    async fn run(&self) -> u32;
    fn ping(&self) -> u32;
}

#[derive(Default)]
struct Gated {
    gate: watch::Sender<bool>,
    started: AtomicU32,
    finished: AtomicU32,
    pings: AtomicU32,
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
}

/// Long enough that a test finishing within `within` did not wait for it.
const NEVER: Duration = Duration::from_secs(60);

struct Serving {
    state: Arc<Gated>,
    addr: std::net::SocketAddr,
    stop: oneshot::Sender<()>,
    serve: JoinHandle<std::io::Result<()>>,
}

async fn serve(grace: Duration) -> Serving {
    let state = Arc::new(Gated::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = Server::new().register(JobDispatcher::new(GatedJob(Arc::clone(&state))));
    let serve = tokio::spawn(server.serve_listener_until(listener, stopped, grace));
    Serving {
        state,
        addr,
        stop,
        serve,
    }
}

async fn client(addr: std::net::SocketAddr) -> JobClient<TcpTransport> {
    JobClient::new(TcpTransport::connect(addr).await.unwrap())
}

async fn until(mut done: impl FnMut() -> bool) {
    within(async {
        while !done() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn within<T>(f: impl Future<Output = T>) -> T {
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
async fn until_refused(client: &JobClient<TcpTransport>) {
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

/// A request frame for `Job.run`, which takes no argument.
fn run_request(id: u32) -> Vec<u8> {
    postcard::to_allocvec(&RequestFrame {
        id,
        service: "Job".into(),
        method: "run".into(),
        payload: Vec::new(),
    })
    .unwrap()
}

async fn read_response(stream: &mut TcpStream) -> ResponseFrame {
    let bytes = within(read_frame(stream)).await.unwrap();
    postcard::from_bytes(&bytes).unwrap()
}

#[tokio::test]
async fn running_calls_finish_and_later_calls_are_refused() {
    let s = serve(NEVER).await;
    let client = client(s.addr).await;
    let run = tokio::spawn({
        let client = client.clone();
        async move { client.run().await }
    });
    until(|| s.state.started.load(SeqCst) == 1).await;

    s.stop.send(()).unwrap();
    until_refused(&client).await;
    assert!(is_shutting_down(&client.run().await));

    s.state.gate.send_replace(true);
    assert_eq!(within(run).await.unwrap().unwrap(), 1);
    // The client closes its side once `run` is answered, so the server is
    // done well before the grace period, though the client is still alive.
    within(s.serve).await.unwrap().unwrap();
    assert_eq!(s.state.started.load(SeqCst), 1);
    assert_eq!(s.state.finished.load(SeqCst), 1);
}

#[tokio::test]
async fn idle_connections_close_without_waiting_for_the_grace_period() {
    let s = serve(NEVER).await;
    let clients = [client(s.addr).await, client(s.addr).await];
    for client in &clients {
        client.ping().await.unwrap();
    }

    s.stop.send(()).unwrap();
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
    let s = serve(NEVER).await;
    let mut stream = TcpStream::connect(s.addr).await.unwrap();
    write_frame(&mut stream, &run_request(1)).await.unwrap();
    until(|| s.state.started.load(SeqCst) == 1).await;

    s.stop.send(()).unwrap();
    let going_away = read_response(&mut stream).await;
    assert_eq!(going_away.id, ResponseFrame::CONNECTION_ID);
    assert!(matches!(
        going_away.payload,
        rpc::WireResponse::ShuttingDown
    ));

    write_frame(&mut stream, &run_request(2)).await.unwrap();
    let refused = read_response(&mut stream).await;
    assert_eq!(refused.id, 2);
    assert!(matches!(refused.payload, rpc::WireResponse::ShuttingDown));

    s.state.gate.send_replace(true);
    let answered = read_response(&mut stream).await;
    assert_eq!(answered.id, 1);
    assert!(matches!(answered.payload, rpc::WireResponse::Ok(_)));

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
    let s = serve(Duration::from_millis(100)).await;
    let mut stream = TcpStream::connect(s.addr).await.unwrap();
    write_frame(&mut stream, &run_request(1)).await.unwrap();
    until(|| s.state.started.load(SeqCst) == 1).await;

    s.stop.send(()).unwrap();
    within(s.serve).await.unwrap().unwrap();

    let going_away = read_response(&mut stream).await;
    assert_eq!(going_away.id, ResponseFrame::CONNECTION_ID);
    assert!(within(read_frame(&mut stream)).await.is_err());
    // The handler future, the only other holder of the state, is gone.
    until(|| Arc::strong_count(&s.state) == 1).await;
    assert_eq!(s.state.finished.load(SeqCst), 0);
}

/// Every call racing a shutdown either runs and gets its answer, or fails
/// with `ShuttingDown` and does not run. None is left unsure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_racing_a_shutdown_either_run_or_are_refused() {
    for _ in 0..20 {
        let s = serve(NEVER).await;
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

        s.stop.send(()).unwrap();
        let mut answered = 0;
        while let Some(caller) = within(callers.join_next()).await {
            answered += caller.unwrap();
        }
        within(s.serve).await.unwrap().unwrap();
        assert_eq!(answered, s.state.pings.load(SeqCst));
    }
}

/// `serve_connection_until` shuts down the same way without spawning: here
/// the server and client share one task.
#[tokio::test(flavor = "current_thread")]
async fn serve_connection_until_shuts_down_without_spawning() {
    let state = Arc::new(Gated::default());
    let server = Server::new().register(JobDispatcher::new(GatedJob(Arc::clone(&state))));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (transport, driver) = TcpTransport::from_stream(TcpStream::connect(addr).await.unwrap());
    let (stream, _) = listener.accept().await.unwrap();
    let client = JobClient::new(transport);
    let (stop, stopped) = oneshot::channel::<()>();

    let calls = async {
        let run = client.run();
        let rest = async {
            until(|| state.started.load(SeqCst) == 1).await;
            stop.send(()).unwrap();
            // Refused by the server or, once it has heard, by the client.
            while !is_shutting_down(&client.ping().await) {}
            state.gate.send_replace(true);
        };
        let (run, ()) = tokio::join!(run, rest);
        assert_eq!(run.unwrap(), 1);
    };
    within(async {
        tokio::join!(
            server.serve_connection_until(stream, stopped),
            calls,
            driver
        )
    })
    .await;
    assert!(is_shutting_down(&client.ping().await));
    assert_eq!(
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks(),
        0
    );
}
