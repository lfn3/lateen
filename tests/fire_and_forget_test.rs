//! Fire-and-forget calls: any method sent with `.fire_and_forget()` gets no
//! reply.

use futures_util::FutureExt;
use hegel::generators as gs;
use hegel::{DefaultGenerator, TestCase};
use lateen::{
    CallError, Carry, CarryRequest, DirectTransport, Format, InFlight, InMemoryTransport, Postcard,
    Server, Shutdown, TcpTransport, Transport, TransportError, WireResponse,
    frame::{Batch, CallId, ControlItem, OutputItem, ReplyItem, RequestItem},
    framing::{read_frame, write_frame},
    rpc,
};
use std::{future::IntoFuture, pin::pin, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
};

/// Bounds every await so a regression fails the test rather than hanging it.
async fn within<F: IntoFuture>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("timed out")
}

// ── A generated service ───────────────────────────────────────────────────────

#[rpc]
pub trait Notes {
    async fn note(&self, text: String);
    fn note_sync(&self, text: String);
    async fn ping(&self) -> u32;
}

/// Forwards every note, and every ping, to the test.
struct Forward(mpsc::UnboundedSender<String>);

impl Notes for Forward {
    async fn note(&self, text: String) {
        let _ = self.0.send(text);
    }

    fn note_sync(&self, text: String) {
        let _ = self.0.send(format!("sync {text}"));
    }

    async fn ping(&self) -> u32 {
        let _ = self.0.send("ping".into());
        7
    }
}

fn notes_server() -> (Server<Postcard>, mpsc::UnboundedReceiver<String>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (
        Server::<Postcard>::new().register(NotesDispatcher::new(Forward(tx))),
        rx,
    )
}

async fn serve(server: Server<Postcard>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(server.serve_listener(listener));
    addr
}

/// A request as a client lays it out: call `id`, or fire-and-forget.
fn frame(id: Option<u64>, service: &str, method: u32, body: Vec<u8>) -> Vec<u8> {
    let request = RequestItem {
        call: id.map(|number| CallId { session: 1, number }),
        service: service.into(),
        method,
        body,
    };
    Batch::of(request).to_bytes().unwrap()
}

/// The frame a client sends for `req`.
fn request<R: CarryRequest<Postcard>>(id: Option<u64>, req: R) -> Vec<u8> {
    let method = req.method_index();
    frame(id, R::SERVICE, method, req.write_request().unwrap())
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
async fn reaches_its_handler_in_memory() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(NotesDispatcher::new(Forward(tx)))
        .build();
    let client = NotesClient::new(transport);

    let sent: Result<(), TransportError> = client.note("hello".into()).fire_and_forget().await;
    sent.unwrap();
    // In memory, the handler has run by the time it returns.
    assert_eq!(rx.try_recv().unwrap(), "hello");

    client
        .note_sync("there".into())
        .fire_and_forget()
        .await
        .unwrap();
    assert_eq!(rx.try_recv().unwrap(), "sync there");

    // A method with a reply can be sent without waiting for it too.
    client.ping().fire_and_forget().await.unwrap();
    assert_eq!(rx.try_recv().unwrap(), "ping");
}

#[tokio::test]
async fn reaches_its_handler_over_tcp() {
    let (server, mut rx) = notes_server();
    let client = NotesClient::new(
        TcpTransport::<Postcard>::connect(serve(server).await)
            .await
            .unwrap(),
    );

    client.note("hello".into()).fire_and_forget().await.unwrap();
    assert_eq!(within(rx.recv()).await.unwrap(), "hello");

    client
        .note_sync("there".into())
        .fire_and_forget()
        .await
        .unwrap();
    assert_eq!(within(rx.recv()).await.unwrap(), "sync there");

    client.ping().fire_and_forget().await.unwrap();
    assert_eq!(within(rx.recv()).await.unwrap(), "ping");

    // Awaited instead, the same method is a call that returns once it has run.
    let waited: Result<(), CallError<!>> = client.note("now".into()).await;
    waited.unwrap();
    assert_eq!(rx.try_recv().unwrap(), "now");
}

/// A fire-and-forget request gets no reply, even from a method
/// that has a reply: the next frame the server writes answers the call sent
/// after it.
#[tokio::test]
async fn gets_no_response_over_tcp() {
    let (server, mut rx) = notes_server();
    let mut stream = TcpStream::connect(serve(server).await).await.unwrap();
    hello(&mut stream).await;

    let note = Postcard::encode(String::from("hi")).unwrap();
    for frame in [
        request(None, NotesRequest::Note("hi".into())),
        request(None, NotesRequest::Ping),
        // Ones the server cannot route are dropped too: an unknown service,
        // an unknown method, and arguments that don't decode.
        frame(None, "Nowhere", 0, note),
        frame(None, "Notes", 9, vec![]),
        frame(None, "Notes", 0, vec![0xff]),
    ] {
        write_frame(&mut stream, &frame).await.unwrap();
    }
    let ping = request(Some(3), NotesRequest::Ping);
    write_frame(&mut stream, &ping).await.unwrap();

    assert_eq!(read_reply(&mut stream).await.call.number, 3);
    // Handlers run concurrently, so in any order. The call pings too.
    let mut seen = Vec::new();
    for _ in 0..3 {
        seen.push(within(rx.recv()).await.unwrap());
    }
    seen.sort();
    assert_eq!(seen, ["hi", "ping", "ping"]);
}

/// One to an unknown service is dropped in memory too.
#[tokio::test]
async fn unroutable_is_dropped_in_memory() {
    let transport = InMemoryTransport::<Postcard>::builder().build();
    transport
        .fire_and_forget(NotesRequest::Note("lost".into()))
        .await
        .unwrap();
}

/// Once the connection has closed, a fire-and-forget call fails at once
/// rather than being sent into nothing.
#[tokio::test]
async fn fails_after_the_connection_closes() {
    let (server, _rx) = notes_server();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        server.serve_connection(stream).await.unwrap();
    });

    let client = NotesClient::new(TcpTransport::<Postcard>::connect(addr).await.unwrap());
    assert_eq!(client.ping().await.unwrap(), 7);

    // Dropping the connection's future closes it. Until the client reads the
    // close, a call may instead fail to send.
    serving.abort();
    let _ = serving.await;
    within(async {
        while !matches!(
            client.ping().await,
            Err(CallError::Transport(TransportError::ConnectionClosed))
        ) {
            tokio::task::yield_now().await;
        }
    })
    .await;

    let err = client
        .note("late".into())
        .fire_and_forget()
        .await
        .unwrap_err();
    assert!(
        matches!(err, TransportError::ConnectionClosed),
        "got {err:?}"
    );
}

/// Once the server is shutting down it refuses calls, but still runs
/// fire-and-forget requests, whose callers were told they were sent.
#[tokio::test]
async fn runs_when_read_after_shutdown_starts() {
    let shutdown = Shutdown::new();
    let (server, mut rx) = notes_server();
    let addr = serve(server.shutdown(shutdown.clone(), InFlight::Continue)).await;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    hello(&mut stream).await;

    shutdown.trigger();
    read_going_away(&mut stream).await;

    let note = request(None, NotesRequest::Note("late".into()));
    write_frame(&mut stream, &note).await.unwrap();
    let ping = request(Some(5), NotesRequest::Ping);
    write_frame(&mut stream, &ping).await.unwrap();

    let refusal = read_reply(&mut stream).await;
    assert_eq!(refusal.call.number, 5);
    assert!(
        matches!(refusal.payload, WireResponse::ShuttingDown),
        "got {:?}",
        refusal.payload
    );
    assert_eq!(within(rx.recv()).await.unwrap(), "late");
}

/// Over TCP, a fire-and-forget call returns once it is queued, and `flush`
/// waits until it is written: it can't finish while the connection's driver
/// isn't running, and fails if the driver is dropped first.
#[tokio::test]
async fn flush_waits_until_written_over_tcp() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stream = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (transport, driver) = TcpTransport::<Postcard>::from_stream(stream);
    let client = NotesClient::new(transport.clone());

    client.note("hi".into()).fire_and_forget().await.unwrap();
    let mut flushing = pin!(transport.flush());
    tokio::task::yield_now().await;
    assert!(flushing.as_mut().now_or_never().is_none());

    drop(driver);
    let err = within(flushing).await.unwrap_err();
    assert!(
        matches!(err, TransportError::ConnectionClosed),
        "got {err:?}"
    );
}

/// Once the server is going away the client stops sending, and a flush then
/// succeeds: everything it sent before was written, and runs.
#[tokio::test]
async fn flush_succeeds_once_the_server_is_going_away() {
    let shutdown = Shutdown::new();
    let (server, mut rx) = notes_server();
    let addr = serve(server.shutdown(shutdown.clone(), InFlight::Continue)).await;
    let transport = TcpTransport::<Postcard>::connect(addr).await.unwrap();
    let client = NotesClient::new(transport.clone());

    client
        .note("before".into())
        .fire_and_forget()
        .await
        .unwrap();
    shutdown.trigger();
    within(async {
        while client.note("after".into()).fire_and_forget().await.is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await;

    within(transport.flush()).await.unwrap();
    // Handlers run concurrently, so an "after" sent in time may come first.
    while within(rx.recv()).await.unwrap() != "before" {}
}

/// Once its send queue is full, a fire-and-forget call waits until the driver
/// takes what is queued, and everything queued reaches the server.
#[tokio::test]
async fn waits_while_the_send_queue_is_full() {
    let (server, mut rx) = notes_server();
    let stream = TcpStream::connect(serve(server).await).await.unwrap();
    let (transport, driver) = TcpTransport::<Postcard>::builder()
        .send_queue_bytes(1)
        .from_stream(stream);
    let client = NotesClient::new(transport.clone());

    client.note("first".into()).fire_and_forget().await.unwrap();
    let mut second = pin!(client.note("second".into()).fire_and_forget());
    tokio::task::yield_now().await;
    assert!(second.as_mut().now_or_never().is_none());

    tokio::spawn(driver);
    within(second).await.unwrap();
    within(transport.flush()).await.unwrap();
    let mut seen = vec![
        within(rx.recv()).await.unwrap(),
        within(rx.recv()).await.unwrap(),
    ];
    seen.sort();
    assert_eq!(seen, ["first", "second"]);
}

// ── A dispatcher that keeps a connection's requests in order ──────────────────

#[rpc]
pub trait Inbox {
    /// Returns how many messages the worker has handled, this one included.
    async fn push(&self, n: u32) -> u32;
}

/// Queues each request for one worker while admitting it, as an actor's
/// mailbox would, so the worker sees a connection's requests in the order
/// they were sent. The queue is bounded, so admitting waits while it is full.
/// Written by hand for the `Inbox` trait's messages.
mod mailbox {
    use super::{InboxRequest, InboxResponse};
    use lateen::{BoxFuture, Reply, ServiceDispatcher};
    use std::sync::{Arc, Mutex};
    use tokio::sync::{mpsc, oneshot};

    type Letter = (u32, oneshot::Sender<u32>);

    pub struct Mailbox(mpsc::Sender<Letter>);

    /// Starts the worker. The returned list is every number it has handled,
    /// in order.
    pub fn start() -> (Mailbox, Arc<Mutex<Vec<u32>>>) {
        let (tx, mut rx) = mpsc::channel::<Letter>(4);
        let seen = Arc::<Mutex<Vec<u32>>>::default();
        let worker_seen = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Some((n, reply)) = rx.recv().await {
                // Let other requests run, to catch any that overtake.
                tokio::task::yield_now().await;
                let count = {
                    let mut seen = worker_seen.lock().unwrap();
                    seen.push(n);
                    seen.len() as u32
                };
                let _ = reply.send(count);
            }
        });
        (Mailbox(tx), seen)
    }

    impl ServiceDispatcher for Mailbox {
        type Request<'a> = InboxRequest;

        #[expect(clippy::async_yields_async, reason = "admitting yields the reply")]
        fn dispatch<'a>(&'a self, req: InboxRequest) -> BoxFuture<'a, Reply<'a, InboxRequest>> {
            Box::pin(async move {
                let InboxRequest::Push(n) = req;
                let (tx, rx) = oneshot::channel();
                let _ = self.0.send((n, tx)).await;
                let reply: Reply<'_, InboxRequest> =
                    Box::pin(
                        async move { InboxResponse::Push(rx.await.expect("the worker stopped")) },
                    );
                reply
            })
        }
    }
}

#[derive(Debug, Clone, DefaultGenerator)]
enum Op {
    FireAndForget(u32),
    Call(u32),
}

#[derive(Debug, Clone, Copy, DefaultGenerator)]
enum Via {
    InMemory,
    Direct,
    Serve,
    ServeConnection,
}

/// Sends `ops` in order from one client, and returns the numbers sent. Each
/// call also checks that every message sent before it, fire-and-forget ones
/// included, was handled first.
async fn run_in_order<T: Transport>(client: InboxClient<T>, ops: &[Op]) -> Vec<u32>
where
    u32: Carry<T::Format>,
{
    for (i, op) in ops.iter().enumerate() {
        match *op {
            Op::FireAndForget(n) => client.push(n).fire_and_forget().await.unwrap(),
            Op::Call(n) => assert_eq!(client.push(n).await.unwrap(), i as u32 + 1),
        }
    }
    let flushed = client.push(u32::MAX).await.unwrap();
    assert_eq!(flushed, ops.len() as u32 + 1);
    ops.iter()
        .map(|op| match *op {
            Op::FireAndForget(n) | Op::Call(n) => n,
        })
        .chain([u32::MAX])
        .collect()
}

async fn check_in_order(via: Via, ops: Vec<Op>) {
    let (mailbox, seen) = mailbox::start();
    let sent = match via {
        Via::InMemory => {
            let transport = InMemoryTransport::<Postcard>::builder()
                .register(mailbox)
                .build();
            run_in_order(InboxClient::new(transport), &ops).await
        }
        Via::Direct => {
            let (transport, driver) = DirectTransport::builder().register(mailbox).build();
            tokio::spawn(driver);
            within(run_in_order(InboxClient::new(transport), &ops)).await
        }
        Via::Serve => {
            let addr = serve(Server::<Postcard>::new().register(mailbox)).await;
            let client = InboxClient::new(TcpTransport::<Postcard>::connect(addr).await.unwrap());
            within(run_in_order(client, &ops)).await
        }
        Via::ServeConnection => {
            let server = Server::<Postcard>::new().register(mailbox);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let serving = async {
                let (stream, _) = listener.accept().await.unwrap();
                server.serve_connection(stream).await.unwrap();
            };
            let (transport, driver) =
                TcpTransport::<Postcard>::from_stream(TcpStream::connect(addr).await.unwrap());
            // Dropping the transport when done closes the connection.
            let calls = async move { run_in_order(InboxClient::new(transport), &ops).await };
            within(async { tokio::join!(serving, driver, calls).2 }).await
        }
    };
    assert_eq!(*seen.lock().unwrap(), sent);
}

/// Fire-and-forget calls and calls interleaved on one connection reach a
/// dispatcher that queues while admitting in the order they were sent,
/// whichever way the connection is served. Multithreaded, so requests the
/// server does not keep in order can overtake.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[hegel::test]
async fn interleaved_with_calls_keeps_order(tc: TestCase) {
    let via = tc.draw(gs::default::<Via>());
    let ops = tc.draw(gs::vecs(gs::default::<Op>()).max_size(32));
    check_in_order(via, ops).await;
}

/// Many fire-and-forget calls in a row keep their order over TCP.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_in_a_row_keep_their_order() {
    let ops: Vec<Op> = (0..1000).map(Op::FireAndForget).collect();
    check_in_order(Via::Serve, ops.clone()).await;
    check_in_order(Via::ServeConnection, ops).await;
}

// ── A service whose admission waits ───────────────────────────────────────────

/// Admits `Inbox` requests only once the gate opens, recording each number
/// it admits.
struct Gated {
    gate: watch::Receiver<bool>,
    admitted: mpsc::UnboundedSender<u32>,
}

impl lateen::ServiceDispatcher for Gated {
    type Request<'a> = InboxRequest;

    #[expect(clippy::async_yields_async, reason = "admitting yields the reply")]
    fn dispatch<'a>(
        &'a self,
        req: InboxRequest,
    ) -> lateen::BoxFuture<'a, lateen::Reply<'a, InboxRequest>> {
        Box::pin(async move {
            let _ = self.gate.clone().wait_for(|&open| open).await;
            let InboxRequest::Push(n) = req;
            let _ = self.admitted.send(n);
            let reply: lateen::Reply<'_, InboxRequest> =
                Box::pin(std::future::ready(InboxResponse::Push(n)));
            reply
        })
    }
}

fn gated_server(
    admission_queue_bytes: usize,
) -> (
    Server<Postcard>,
    watch::Sender<bool>,
    mpsc::UnboundedReceiver<u32>,
) {
    let (gate, gate_rx) = watch::channel(false);
    let (admitted_tx, admitted) = mpsc::unbounded_channel();
    let gated = Gated {
        gate: gate_rx,
        admitted: admitted_tx,
    };
    let (server, _notes) = notes_server();
    let server = server
        .register(gated)
        .admission_queue_bytes(admission_queue_bytes);
    (server, gate, admitted)
}

/// A service whose admission waits holds up only its own requests: another
/// service on the same connection still answers, and the waiting requests
/// are admitted in order once it catches up.
#[tokio::test]
async fn waiting_admission_holds_up_only_its_service() {
    let (server, gate, mut admitted) = gated_server(1024);
    let transport = TcpTransport::<Postcard>::connect(serve(server).await)
        .await
        .unwrap();
    let inbox = InboxClient::new(transport.clone());
    let notes = NotesClient::new(transport);

    for n in 0..3 {
        inbox.push(n).fire_and_forget().await.unwrap();
    }
    assert_eq!(within(notes.ping()).await.unwrap(), 7);
    assert!(admitted.try_recv().is_err());

    gate.send_replace(true);
    for n in 0..3 {
        assert_eq!(within(admitted.recv()).await.unwrap(), n);
    }
}

/// Once the admission queue is full, the connection stops reading, holding
/// up the other services too until the waiting service catches up.
#[tokio::test]
async fn full_admission_queue_stops_reading() {
    full_admission_queue_stops_reading_with(1024).await;
    full_admission_queue_stops_reading_with(0).await;
}

async fn full_admission_queue_stops_reading_with(admission_queue_bytes: usize) {
    let (server, gate, _admitted) = gated_server(admission_queue_bytes);
    let transport = TcpTransport::<Postcard>::connect(serve(server).await)
        .await
        .unwrap();
    let inbox = InboxClient::new(transport.clone());
    let notes = NotesClient::new(transport);

    // One being admitted, and more than the queue holds waiting behind it:
    // each request is at least 9 bytes.
    for n in 0..256 {
        inbox.push(n).fire_and_forget().await.unwrap();
    }
    let mut ping = pin!(notes.ping().into_future());
    let held_up = tokio::time::timeout(Duration::from_millis(200), &mut ping).await;
    assert!(held_up.is_err(), "answered while the connection was full");

    gate.send_replace(true);
    assert_eq!(within(ping).await.unwrap(), 7);
}
