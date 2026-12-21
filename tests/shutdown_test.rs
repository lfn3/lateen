//! What dropping each piece of a connection does, and the order that shuts
//! one down without losing work.

use lateen::{
    CallError, CarryRequest, Listener, Postcard, Server, ServiceRequest, TcpTransport,
    TransportError,
    frame::{Batch, CallId, RequestItem},
    framing::write_frame,
    rpc,
};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering::SeqCst},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinHandle,
};

#[rpc]
pub trait Job {
    /// Waits until the test opens the gate.
    async fn run(&self) -> u32;
    fn ping(&self) -> u32;
    /// Waits until the test releases it.
    async fn hold(&self);
}

/// Counts handler runs, and holds `run` until the gate opens and `hold` until
/// it is released.
#[derive(Default)]
struct Gated {
    gate: watch::Sender<bool>,
    release: watch::Sender<bool>,
    started: AtomicU32,
    finished: AtomicU32,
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
        0
    }

    async fn hold(&self) {
        self.0.started.fetch_add(1, SeqCst);
        let _ = self.0.release.subscribe().wait_for(|&open| open).await;
        self.0.finished.fetch_add(1, SeqCst);
    }
}

struct Connection {
    state: Arc<Gated>,
    /// The server's `serve_connection` future.
    serve: JoinHandle<()>,
    client: JobClient<TcpTransport<Postcard>>,
    /// The client transport's driver.
    driver: JoinHandle<()>,
}

/// Connects a client to a server over one TCP connection, with the server's
/// `serve_connection` future and the client's driver each in its own task,
/// so a test can drop either one with `abort`.
async fn connect() -> Connection {
    let state = Arc::new(Gated::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server =
        Server::<Postcard>::new().register(JobDispatcher::new(GatedJob(Arc::clone(&state))));
    let serve = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        server.serve_connection(stream).await.unwrap();
    });

    let (transport, driver) =
        TcpTransport::<Postcard>::from_stream(TcpStream::connect(addr).await.unwrap());
    Connection {
        state,
        serve,
        client: JobClient::new(transport),
        driver: tokio::spawn(driver),
    }
}

/// Starts a `run` call and returns once the server's handler has started it.
async fn start_run(c: &Connection) -> JoinHandle<Result<u32, CallError<!>>> {
    let client = c.client.clone();
    let call = tokio::spawn(async move { client.run().await });
    let started = c.state.started.load(SeqCst) + 1;
    until(|| c.state.started.load(SeqCst) == started).await;
    call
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

async fn within<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("timed out")
}

/// Drops a spawned future and waits until it is gone.
async fn drop_task(task: JoinHandle<()>) {
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

fn assert_closed<T: std::fmt::Debug>(result: Result<T, CallError<!>>) {
    match result {
        Err(CallError::Transport(TransportError::ConnectionClosed)) => {}
        other => panic!("expected ConnectionClosed, got {other:?}"),
    }
}

/// The clean order: finish the calls, drop every client, then wait for the
/// driver. The driver completes only once the server has answered everything
/// it received and closed its side, and `serve_connection` completes too.
#[tokio::test]
async fn dropping_every_client_then_awaiting_the_driver_shuts_down_cleanly() {
    let c = connect().await;
    let call = start_run(&c).await;
    c.state.gate.send_replace(true);
    assert_eq!(call.await.unwrap().unwrap(), 1);

    // One clone still alive keeps the connection open.
    let other = c.client.clone();
    drop(c.client);
    let mut driver = c.driver;
    let still_open = tokio::time::timeout(Duration::from_millis(50), &mut driver).await;
    assert!(
        still_open.is_err(),
        "the driver finished while a client was alive"
    );
    assert_eq!(other.ping().await.unwrap(), 0);

    drop(other);
    within(driver).await.unwrap();
    within(c.serve).await.unwrap();
    assert_eq!(c.state.finished.load(SeqCst), 1);
}

/// Dropping the driver fails the waiting call and every later one, but the
/// server is not told: it still finishes the request. `ConnectionClosed` does
/// not mean the call did not run.
#[tokio::test]
async fn dropping_the_driver_fails_calls_but_the_server_still_runs_them() {
    let c = connect().await;
    let call = start_run(&c).await;

    drop_task(c.driver).await;
    assert_closed(within(call).await.unwrap());
    assert_closed(c.client.ping().await);

    // The connection is closed, but `serve_connection` waits for the handler.
    let mut serve = c.serve;
    let still_serving = tokio::time::timeout(Duration::from_millis(50), &mut serve).await;
    assert!(
        still_serving.is_err(),
        "serve_connection dropped the request"
    );

    c.state.gate.send_replace(true);
    within(serve).await.unwrap();
    assert_eq!(c.state.finished.load(SeqCst), 1);
}

/// Dropping the server's connection future cancels the handlers it is
/// running. The client sees the connection close: the waiting call fails and
/// the driver completes by itself.
#[tokio::test]
async fn dropping_serve_connection_cancels_its_handlers() {
    let c = connect().await;
    let call = start_run(&c).await;

    drop_task(c.serve).await;
    assert_closed(within(call).await.unwrap());
    within(c.driver).await.unwrap();

    // The server, and the handler future it was running, are gone: only this
    // test still holds the state, so the handler can never finish.
    assert_eq!(Arc::strong_count(&c.state), 1);
    assert_eq!(c.state.finished.load(SeqCst), 0);
}

/// Dropping a call's future, here by timing out, only stops the caller
/// waiting. The request has been sent, so the server still runs it, and the
/// connection carries on.
#[tokio::test]
async fn dropping_a_call_does_not_cancel_it_on_the_server() {
    let c = connect().await;

    let gave_up = tokio::time::timeout(Duration::from_millis(50), c.client.run()).await;
    assert!(gave_up.is_err());
    assert_eq!(c.state.started.load(SeqCst), 1);

    c.state.gate.send_replace(true);
    until(|| c.state.finished.load(SeqCst) == 1).await;
    assert_eq!(c.client.ping().await.unwrap(), 0);
}

/// Without a `Shutdown`, dropping `Server::serve` (or `serve_listener`) stops
/// new connections and shuts down the ones it accepted gracefully: a call
/// already running finishes, and later calls fail with `ShuttingDown`.
#[tokio::test]
async fn dropping_serve_shuts_its_connections_down_gracefully() {
    let state = Arc::new(Gated::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server =
        Server::<Postcard>::new().register(JobDispatcher::new(GatedJob(Arc::clone(&state))));
    let serve = tokio::spawn(async move {
        let _ = server.serve_listener(listener).await;
    });

    let client = JobClient::new(TcpTransport::<Postcard>::connect(addr).await.unwrap());
    let call = tokio::spawn({
        let client = client.clone();
        async move { client.run().await }
    });
    until(|| state.started.load(SeqCst) == 1).await;

    drop_task(serve).await;
    assert!(TcpStream::connect(addr).await.is_err());
    assert!(matches!(
        client.ping().await,
        Err(CallError::Transport(TransportError::ShuttingDown))
    ));

    state.gate.send_replace(true);
    assert_eq!(within(call).await.unwrap().unwrap(), 1);
}

/// Accepts TCP connections, recording when the server's reads from them end
/// and its writes to them fail.
struct WatchedListener {
    listener: TcpListener,
    io: Arc<IoEnds>,
}

#[derive(Default)]
struct IoEnds {
    read_ended: AtomicBool,
    write_failed: AtomicBool,
}

struct WatchedStream {
    stream: TcpStream,
    io: Arc<IoEnds>,
}

impl Listener for WatchedListener {
    type Io = WatchedStream;

    async fn accept(&mut self) -> io::Result<WatchedStream> {
        let (stream, _) = self.listener.accept().await?;
        let io = Arc::clone(&self.io);
        Ok(WatchedStream { stream, io })
    }
}

impl AsyncRead for WatchedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.stream).poll_read(cx, buf);
        let eof = buf.filled().len() == before && buf.remaining() > 0;
        if matches!(poll, Poll::Ready(Err(_))) || (poll.is_ready() && eof) {
            self.io.read_ended.store(true, SeqCst);
        }
        poll
    }
}

impl AsyncWrite for WatchedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.stream).poll_write(cx, buf);
        if matches!(poll, Poll::Ready(Err(_))) {
            self.io.write_failed.store(true, SeqCst);
        }
        poll
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// Under `Server::serve` too, a client that drops its connection does not
/// cancel the requests it sent, even once writing their replies fails.
#[tokio::test]
async fn a_failed_connection_does_not_cancel_requests_under_serve() {
    let state = Arc::new(Gated::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let io = Arc::new(IoEnds::default());
    let listener = WatchedListener {
        listener,
        io: Arc::clone(&io),
    };
    let server =
        Server::<Postcard>::new().register(JobDispatcher::new(GatedJob(Arc::clone(&state))));
    tokio::spawn(server.serve_listener(listener));

    let request = |number, req: JobRequest| {
        let request = RequestItem {
            call: Some(CallId { session: 1, number }),
            service: "Job".into(),
            method: req.method_index(),
            body: CarryRequest::<Postcard>::write_request(req).unwrap(),
        };
        Batch::of(request).to_bytes().unwrap()
    };
    let mut stream = TcpStream::connect(addr).await.unwrap();
    hello(&mut stream).await;
    write_frame(&mut stream, &request(1, JobRequest::Run))
        .await
        .unwrap();
    write_frame(&mut stream, &request(2, JobRequest::Hold))
        .await
        .unwrap();
    until(|| state.started.load(SeqCst) == 2).await;

    // Reset the connection, then once the server has seen it, release `hold`
    // so that writing its reply fails while `run` is still waiting.
    stream.set_zero_linger().unwrap();
    drop(stream);
    until(|| io.read_ended.load(SeqCst)).await;
    state.release.send_replace(true);
    until(|| io.write_failed.load(SeqCst)).await;
    assert_eq!(state.finished.load(SeqCst), 1);

    state.gate.send_replace(true);
    until(|| state.finished.load(SeqCst) == 2).await;
}
