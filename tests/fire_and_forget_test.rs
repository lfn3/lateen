//! Fire-and-forget calls: any method sent with `.fire_and_forget()` gets no
//! reply.

use hegel::generators as gs;
use hegel::{DefaultGenerator, TestCase};
use rpc::{
    CallError, InMemoryTransport, Server, TcpTransport, Transport, TransportError,
    frame::{RequestFrame, ResponseFrame},
    framing::{read_frame, write_frame},
    rpc,
};
use std::{future::IntoFuture, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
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

fn notes_server() -> (Server, mpsc::UnboundedReceiver<String>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (
        Server::new().register(NotesDispatcher::new(Forward(tx))),
        rx,
    )
}

async fn serve(server: Server) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(server.serve_listener(listener));
    addr
}

#[tokio::test]
async fn reaches_its_handler_in_memory() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let transport = InMemoryTransport::builder()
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
    let client = NotesClient::new(TcpTransport::connect(serve(server).await).await.unwrap());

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

/// A fire-and-forget request gets no response frame, even from a method
/// that has a reply: the next frame the server writes answers the call sent
/// after it.
#[tokio::test]
async fn gets_no_response_over_tcp() {
    let (server, mut rx) = notes_server();
    let mut stream = TcpStream::connect(serve(server).await).await.unwrap();

    let frame = |id, service: &str, method: &str, payload| {
        let frame = RequestFrame {
            id,
            service: service.into(),
            method: method.into(),
            payload,
        };
        postcard::to_allocvec(&frame).unwrap()
    };
    let text = postcard::to_allocvec("hi").unwrap();
    for request in [
        frame(None, "Notes", "note", text),
        frame(None, "Notes", "ping", Vec::new()),
        // Ones the server cannot route are dropped too.
        frame(None, "Nowhere", "note", Vec::new()),
        frame(None, "Notes", "nothing", Vec::new()),
        frame(None, "Notes", "note", vec![0xff]),
    ] {
        write_frame(&mut stream, &request).await.unwrap();
    }
    write_frame(&mut stream, &frame(Some(3), "Notes", "ping", Vec::new()))
        .await
        .unwrap();

    let raw = within(read_frame(&mut stream)).await.unwrap();
    let response: ResponseFrame = postcard::from_bytes(&raw).unwrap();
    assert_eq!(response.id, 3);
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
    let transport = InMemoryTransport::builder().build();
    transport
        .fire_and_forget("Nowhere", "note", Vec::new())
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
        server.serve_connection(stream).await;
    });

    let client = NotesClient::new(TcpTransport::connect(addr).await.unwrap());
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

// ── A dispatcher that keeps a connection's requests in order ──────────────────

#[rpc]
pub trait Inbox {
    /// Returns how many messages the worker has handled, this one included.
    async fn push(&self, n: u32) -> u32;
}

/// Queues each request for one worker while admitting it, as an actor's
/// mailbox would, so the worker sees a connection's requests in the order
/// they were sent. The queue is bounded, so admitting waits while it is full.
/// Written by hand against the `Inbox` trait's wire format.
mod mailbox {
    use rpc::{BoxFuture, Reply, ServiceDispatcher, WireResponse, codec};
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
        fn service_name(&self) -> &'static str {
            "Inbox"
        }

        #[expect(clippy::async_yields_async, reason = "admitting yields the reply")]
        fn dispatch<'a>(&'a self, method: &'a str, payload: &'a [u8]) -> BoxFuture<'a, Reply> {
            Box::pin(async move {
                if method != "push" {
                    let unknown = WireResponse::ProtocolError(format!("unknown: {method}"));
                    return codec::reply_now(unknown);
                }
                let n: u32 = match codec::decode_request(payload) {
                    Ok(n) => n,
                    Err(response) => return codec::reply_now(response),
                };
                let (tx, rx) = oneshot::channel();
                let _ = self.0.send((n, tx)).await;
                let reply: Reply = Box::pin(async move {
                    match rx.await {
                        Ok(count) => codec::respond_ok(&count),
                        Err(_) => WireResponse::ProtocolError("worker stopped".into()),
                    }
                });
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
    Serve,
    ServeConnection,
}

/// Sends `ops` in order from one client, and returns the numbers sent. Each
/// call also checks that every message sent before it, fire-and-forget ones
/// included, was handled first.
async fn run_in_order<T: Transport>(client: InboxClient<T>, ops: &[Op]) -> Vec<u32> {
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
            let transport = InMemoryTransport::builder().register(mailbox).build();
            run_in_order(InboxClient::new(transport), &ops).await
        }
        Via::Serve => {
            let addr = serve(Server::new().register(mailbox)).await;
            let client = InboxClient::new(TcpTransport::connect(addr).await.unwrap());
            within(run_in_order(client, &ops)).await
        }
        Via::ServeConnection => {
            let server = Server::new().register(mailbox);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let serving = async {
                let (stream, _) = listener.accept().await.unwrap();
                server.serve_connection(stream).await;
            };
            let (transport, driver) =
                TcpTransport::from_stream(TcpStream::connect(addr).await.unwrap());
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
