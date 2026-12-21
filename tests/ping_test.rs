use lateen::{
    CarryRequest, InMemoryTransport, Postcard, Server, ServiceRequest, TcpTransport, rpc,
};
use serde::{Deserialize, Serialize};

/// Implements `CarryRequest` for a hand-written request type whose replies
/// are all `()`, by sending the whole request as the method's argument.
macro_rules! carry_whole_request {
    ($request:ty) => {
        impl<F: lateen::Format> lateen::CarryRequest<F> for $request
        where
            $request: lateen::Carry<F>,
            (): lateen::Carry<F>,
        {
            fn write_request(self) -> Result<F::Body, F::Error> {
                F::encode(self)
            }

            fn write_reply(
                _: u32,
                reply: (),
            ) -> Result<Result<F::Body, F::Body>, lateen::CarryError<F::Error>> {
                F::encode(reply).map(Ok).map_err(lateen::CarryError::Format)
            }

            fn read_reply<'r>(
                _: u32,
                reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
            ) -> Result<(), lateen::CarryError<F::Error>>
            where
                Self: 'r,
            {
                match reply {
                    Ok(msg) => lateen::CarryFrom::read(msg).map_err(lateen::CarryError::Format),
                    Err(_) => Err(lateen::CarryError::WrongReply),
                }
            }
        }

        impl<F: lateen::Format> lateen::ReadRequest<'_, F> for $request
        where
            $request: lateen::Carry<F>,
            (): lateen::Carry<F>,
        {
            fn read_request(
                _: u32,
                msg: F::Incoming<'_>,
            ) -> Result<Self, lateen::ReadRequestError<F::Error>> {
                lateen::CarryFrom::read(msg).map_err(lateen::ReadRequestError::Format)
            }
        }
    };
}

// ── Message types ─────────────────────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct PingRequest {
    pub text: String,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct PingResponse {
    pub echo: String,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub struct PingError {
    pub message: String,
}

impl std::fmt::Display for PingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

// ── Service definition ────────────────────────────────────────────────────────

#[rpc]
pub trait PingService {
    async fn ping(&self, req: PingRequest) -> Result<PingResponse, PingError>;
    async fn reject(&self, req: PingRequest) -> Result<PingResponse, PingError>;
}

// ── Handler implementation ────────────────────────────────────────────────────

struct EchoHandler;

impl PingService for EchoHandler {
    async fn ping(&self, req: PingRequest) -> Result<PingResponse, PingError> {
        Ok(PingResponse {
            echo: format!("pong: {}", req.text),
        })
    }

    async fn reject(&self, req: PingRequest) -> Result<PingResponse, PingError> {
        Err(PingError {
            message: format!("rejected: {}", req.text),
        })
    }
}

// ── In-memory tests ───────────────────────────────────────────────────────────

#[tokio::test]
async fn inmemory_ping_ok() {
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(PingServiceDispatcher::new(EchoHandler))
        .build();

    let client = PingServiceClient::new(transport);
    let resp = client
        .ping(PingRequest {
            text: "hello".into(),
        })
        .await
        .unwrap();

    assert_eq!(
        resp,
        PingResponse {
            echo: "pong: hello".into()
        }
    );
}

#[tokio::test]
async fn inmemory_service_error_propagates() {
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(PingServiceDispatcher::new(EchoHandler))
        .build();

    let client = PingServiceClient::new(transport);
    let err = client
        .reject(PingRequest { text: "bad".into() })
        .await
        .unwrap_err();

    let lateen::CallError::Service(ping_err) = err else {
        panic!("expected CallError::Service, got {:?}", err);
    };
    assert_eq!(ping_err.message, "rejected: bad");
}

#[tokio::test]
async fn inmemory_unknown_service_error() {
    // Transport with no registered services.
    let transport = InMemoryTransport::<Postcard>::builder().build();
    let client = PingServiceClient::new(transport);

    let err = client
        .ping(PingRequest { text: "x".into() })
        .await
        .unwrap_err();

    let lateen::CallError::Protocol(msg) = err else {
        panic!("expected CallError::Protocol, got {:?}", err);
    };
    assert_eq!(msg, "unknown service: PingService");
}

#[tokio::test]
async fn inmemory_concurrent_calls() {
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(PingServiceDispatcher::new(EchoHandler))
        .build();

    let client = PingServiceClient::new(transport);

    // Fire 20 concurrent pings and verify all responses arrive correctly.
    let handles: Vec<_> = (0..20)
        .map(|i| {
            let c = client.clone();
            tokio::spawn(async move {
                c.ping(PingRequest {
                    text: i.to_string(),
                })
                .await
            })
        })
        .collect();

    for (i, h) in handles.into_iter().enumerate() {
        let resp = h.await.unwrap().unwrap();
        assert_eq!(resp.echo, format!("pong: {}", i));
    }
}

// ── Protocol errors ───────────────────────────────────────────────────────────

/// A client-side view of `PingService` that has drifted from the server: it
/// knows a method the server lacks, sends `ping` a request type the server
/// cannot decode, and calls `reject` by another name, which still works
/// because methods are sent by position. The trait name, and so the service
/// name, is the same.
mod drifted {
    use super::{PingError, PingRequest, PingResponse};

    #[lateen::rpc]
    pub trait PingService {
        async fn ping(&self, req: u32) -> Result<PingResponse, PingError>;
        async fn renamed_reject(&self, req: PingRequest) -> Result<PingResponse, PingError>;
        async fn missing(&self) -> Result<PingResponse, PingError>;
    }
}

fn drifted_client() -> drifted::PingServiceClient<InMemoryTransport<Postcard>> {
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(PingServiceDispatcher::new(EchoHandler))
        .build();
    drifted::PingServiceClient::new(transport)
}

#[tokio::test]
async fn inmemory_unknown_method_is_protocol_error() {
    let err = drifted_client().missing().await.unwrap_err();
    let lateen::CallError::Protocol(msg) = err else {
        panic!("expected CallError::Protocol, got {:?}", err);
    };
    assert_eq!(msg, "PingService has no method #2; it has 2");
}

#[tokio::test]
async fn renaming_a_method_keeps_its_place_on_the_wire() {
    let req = PingRequest { text: "x".into() };
    let err = drifted_client().renamed_reject(req).await.unwrap_err();
    assert!(
        matches!(&err, lateen::CallError::Service(e) if e.message == "rejected: x"),
        "got {err:?}"
    );
}

#[tokio::test]
async fn inmemory_undecodable_request_is_protocol_error() {
    // A u32 of 1_000_000 decodes as a string length far past the end of the
    // payload, so the server cannot deserialize a PingRequest from it.
    let err = drifted_client().ping(1_000_000).await.unwrap_err();
    let lateen::CallError::Protocol(msg) = err else {
        panic!("expected CallError::Protocol, got {err:?}");
    };
    assert!(
        msg.starts_with("could not decode the arguments of PingService method #0 (ping): "),
        "got {msg:?}"
    );
}

// ── TCP end-to-end tests ──────────────────────────────────────────────────────

async fn start_server() -> u16 {
    start_server_with(Server::<Postcard>::new().register(PingServiceDispatcher::new(EchoHandler)))
        .await
}

async fn start_server_with(server: Server<Postcard>) -> u16 {
    // Bind to port 0 to get an OS-assigned free port, and hand the listener to
    // the server rather than dropping it, so nothing else can take the port in
    // between. Connections made before the server task first runs wait in the
    // listener's backlog.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    tokio::spawn(async move {
        server.serve_listener(listener).await.unwrap();
    });
    port
}

#[tokio::test]
async fn tcp_ping_ok() {
    let port = start_server().await;
    let transport = TcpTransport::<Postcard>::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let client = PingServiceClient::new(transport);
    let resp = client
        .ping(PingRequest {
            text: "world".into(),
        })
        .await
        .unwrap();

    assert_eq!(resp.echo, "pong: world");
}

#[tokio::test]
async fn tcp_service_error_propagates() {
    let port = start_server().await;
    let transport = TcpTransport::<Postcard>::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let client = PingServiceClient::new(transport);
    let err = client
        .reject(PingRequest {
            text: "oops".into(),
        })
        .await
        .unwrap_err();

    let lateen::CallError::Service(e) = err else {
        panic!("expected CallError::Service, got {:?}", err);
    };
    assert_eq!(e.message, "rejected: oops");
}

#[tokio::test]
async fn tcp_unknown_service_is_protocol_error() {
    // A server with no services registered.
    let port = start_server_with(Server::<Postcard>::default()).await;
    let transport = TcpTransport::<Postcard>::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    let client = PingServiceClient::new(transport);
    let err = client
        .ping(PingRequest { text: "x".into() })
        .await
        .unwrap_err();

    let lateen::CallError::Protocol(msg) = err else {
        panic!("expected CallError::Protocol, got {:?}", err);
    };
    assert_eq!(msg, "unknown service: PingService");
}

#[tokio::test]
async fn tcp_server_skips_malformed_frame_and_keeps_serving() {
    use lateen::framing::{read_frame, write_frame};

    let port = start_server().await;
    let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    hello(&mut stream).await;

    // Too short to hold an id, so there is no one to reply to.
    write_frame(&mut stream, &[0xFF; 3]).await.unwrap();

    // A valid request on the same connection must still be answered.
    write_frame(&mut stream, &ping_frame(7, "after"))
        .await
        .unwrap();

    let raw = tokio::time::timeout(std::time::Duration::from_secs(5), read_frame(&mut stream))
        .await
        .expect("server did not answer after a malformed frame")
        .unwrap();
    let response = reply_from(raw);
    assert_eq!(response.call.number, 7);
    assert_eq!(ping_reply(response).echo, "pong: after");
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

/// The request a client sends to ping with `text`, as call `id`.
fn ping_request(id: u64, text: &str) -> lateen::frame::RequestItem<Vec<u8>> {
    let req = PingServiceRequest::Ping(PingRequest { text: text.into() });
    lateen::frame::RequestItem {
        call: Some(lateen::CallId {
            session: 1,
            number: id,
        }),
        service: "PingService".into(),
        method: req.method_index(),
        body: CarryRequest::<Postcard>::write_request(req).unwrap(),
    }
}

/// A batch holding just [`ping_request`].
fn ping_frame(id: u64, text: &str) -> Vec<u8> {
    lateen::frame::Batch::of(ping_request(id, text))
        .to_bytes()
        .unwrap()
}

/// A server answers every call in a batch, each with its own reply.
#[tokio::test]
async fn tcp_server_answers_each_call_in_a_batch() {
    use lateen::framing::{read_frame, write_frame};

    let port = start_server().await;
    let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    hello(&mut stream).await;
    let batch = lateen::frame::Batch {
        origin: None,
        committed: None,
        items: vec![ping_request(1, "one"), ping_request(2, "two")],
    };
    write_frame(&mut stream, &batch.to_bytes().unwrap())
        .await
        .unwrap();

    let mut echoes = Vec::new();
    for _ in 0..2 {
        let raw = tokio::time::timeout(std::time::Duration::from_secs(5), read_frame(&mut stream))
            .await
            .expect("server did not answer every call in the batch")
            .unwrap();
        let reply = reply_from(raw);
        echoes.push((reply.call.number, ping_reply(reply).echo));
    }
    echoes.sort();
    assert_eq!(
        echoes,
        [(1, "pong: one".to_string()), (2, "pong: two".to_string())]
    );
}

/// The only item of a batch the server sent.
fn output_from(raw: Vec<u8>) -> lateen::frame::OutputItem<Vec<u8>> {
    let batch =
        lateen::frame::Batch::<lateen::frame::OutputItem<Vec<u8>>>::from_bytes(raw).unwrap();
    let [item] = <[_; 1]>::try_from(batch.items).unwrap();
    item
}

fn reply_from(raw: Vec<u8>) -> lateen::frame::ReplyItem<Vec<u8>> {
    match output_from(raw) {
        lateen::frame::OutputItem::Reply(reply) => reply,
        other => panic!("expected a reply, got {other:?}"),
    }
}

/// The reply in a response to a ping.
fn ping_reply(response: lateen::frame::ReplyItem<Vec<u8>>) -> PingResponse {
    let lateen::WireResponse::Ok(body) = response.payload else {
        panic!("expected WireResponse::Ok, got {:?}", response.payload);
    };
    let mut reply = lateen::EncodedReply::<Postcard>::new(0, Ok(body));
    let (PingServiceResponse::Ping(reply) | PingServiceResponse::Reject(reply)) =
        reply.read::<PingServiceRequest>().unwrap();
    reply.unwrap()
}

#[tokio::test]
async fn tcp_undecodable_frame_with_readable_id_gets_protocol_error() {
    use lateen::framing::{read_frame, write_frame};

    let port = start_server().await;
    let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    hello(&mut stream).await;

    // A batch of one call, whose id is followed by too few bytes for a
    // method index.
    let mut body = vec![0, 1, 0, 0, 0, 1];
    body.extend_from_slice(&1u64.to_le_bytes());
    body.extend_from_slice(&42u64.to_le_bytes());
    body.extend_from_slice(&[0xFF; 3]);
    write_frame(&mut stream, &body).await.unwrap();

    let raw = tokio::time::timeout(std::time::Duration::from_secs(5), read_frame(&mut stream))
        .await
        .expect("server did not answer an undecodable frame with a readable id")
        .unwrap();
    let response = reply_from(raw);
    assert_eq!(response.call.number, 42);
    assert!(
        matches!(response.payload, lateen::WireResponse::ProtocolError(_)),
        "expected WireResponse::ProtocolError, got {:?}",
        response.payload
    );
}

/// Yields the connections sent on its channel, then fails.
struct ChannelListener(tokio::sync::mpsc::UnboundedReceiver<tokio::io::DuplexStream>);

impl lateen::Listener for ChannelListener {
    type Io = tokio::io::DuplexStream;

    async fn accept(&mut self) -> std::io::Result<Self::Io> {
        self.0
            .recv()
            .await
            .ok_or_else(|| std::io::Error::other("listener closed"))
    }

    fn accept_queued(mut self) -> Vec<Self::Io> {
        std::iter::from_fn(|| self.0.try_recv().ok()).collect()
    }
}

#[tokio::test]
async fn serve_listener_tells_queued_connections_it_is_going_away() {
    use lateen::framing::read_frame;

    // Triggered before serving, so the connection is only reachable through
    // `accept_queued`.
    let shutdown = lateen::Shutdown::new();
    shutdown.trigger();
    let (conn_tx, conn_rx) = tokio::sync::mpsc::unbounded_channel();
    let (mut client, server_end) = tokio::io::duplex(1024);
    conn_tx.send(server_end).unwrap();

    let server = tokio::spawn(
        Server::<Postcard>::new()
            .register(PingServiceDispatcher::new(EchoHandler))
            .shutdown(shutdown.clone(), lateen::InFlight::Continue)
            .serve_listener(ChannelListener(conn_rx)),
    );

    hello(&mut client).await;
    let raw = tokio::time::timeout(std::time::Duration::from_secs(5), read_frame(&mut client))
        .await
        .expect("queued connection was not told the server is going away")
        .unwrap();
    let going_away = output_from(raw);
    assert!(
        matches!(
            going_away,
            lateen::frame::OutputItem::Control(lateen::frame::ControlItem::GoingAway)
        ),
        "got {going_away:?}"
    );

    drop(client);
    tokio::time::timeout(std::time::Duration::from_secs(5), server)
        .await
        .expect("server did not finish after its last connection closed")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn serve_listener_serves_a_custom_listener_until_it_fails() {
    use lateen::framing::{read_frame, write_frame};

    let (conn_tx, conn_rx) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(
        Server::<Postcard>::new()
            .register(PingServiceDispatcher::new(EchoHandler))
            .serve_listener(ChannelListener(conn_rx)),
    );

    let (mut client, server_end) = tokio::io::duplex(1024);
    conn_tx.send(server_end).unwrap();
    hello(&mut client).await;
    write_frame(&mut client, &ping_frame(1, "duplex"))
        .await
        .unwrap();
    let raw = read_frame(&mut client).await.unwrap();
    assert_eq!(ping_reply(reply_from(raw)).echo, "pong: duplex");

    drop(conn_tx);
    let err = tokio::time::timeout(std::time::Duration::from_secs(5), server)
        .await
        .expect("serve_listener kept running after accept failed")
        .unwrap()
        .unwrap_err();
    assert_eq!(err.to_string(), "listener closed");
}

#[tokio::test]
async fn tcp_pending_call_fails_when_server_disconnects() {
    // A "server" that reads one request and then closes the connection
    // without replying.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        hello(&mut stream).await;
        let _ = lateen::framing::read_frame(&mut stream).await;
    });

    let transport = TcpTransport::<Postcard>::connect(addr).await.unwrap();
    let client = PingServiceClient::new(transport);
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        client.ping(PingRequest { text: "x".into() }),
    )
    .await
    .expect("call hung after the server disconnected")
    .unwrap_err();

    assert!(
        matches!(
            err,
            lateen::CallError::Transport(lateen::TransportError::ConnectionClosed)
        ),
        "got {:?}",
        err
    );
}

#[tokio::test]
async fn tcp_multiplexed_concurrent_calls() {
    let port = start_server().await;
    let transport = TcpTransport::<Postcard>::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let client = PingServiceClient::new(transport);

    let handles: Vec<_> = (0..50)
        .map(|i| {
            let c = client.clone();
            tokio::spawn(async move {
                c.ping(PingRequest {
                    text: i.to_string(),
                })
                .await
            })
        })
        .collect();

    for (i, h) in handles.into_iter().enumerate() {
        let resp = h.await.unwrap().unwrap();
        assert_eq!(resp.echo, format!("pong: {}", i));
    }
}

#[tokio::test]
async fn tcp_server_drops_connection_with_oversized_prefix() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let port = start_server().await;
    let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    hello(&mut stream).await;

    // A length prefix of 4 GiB - 1, far over the frame limit, and no body.
    stream.write_all(&[0xFF; 4]).await.unwrap();

    // The server must close the connection rather than allocate the buffer
    // and wait for a body that never comes.
    let mut buf = [0u8; 1];
    let n = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("server kept the connection open after an oversized prefix")
        .unwrap_or(0);
    assert_eq!(n, 0, "expected EOF from the server");

    // Other connections are still served.
    let transport = TcpTransport::<Postcard>::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    let client = PingServiceClient::new(transport);
    let resp = client
        .ping(PingRequest {
            text: "still here".into(),
        })
        .await
        .unwrap();
    assert_eq!(resp.echo, "pong: still here");
}

/// A service whose handler panics, to check the server still answers.
mod crashy {
    #[lateen::rpc]
    pub trait Crashy {
        async fn boom(&self) -> Result<(), String>;
    }

    pub struct Panics;

    impl Crashy for Panics {
        async fn boom(&self) -> Result<(), String> {
            panic!("handler bug");
        }
    }
}

#[tokio::test]
async fn tcp_handler_panic_is_protocol_error() {
    use crashy::{CrashyClient, CrashyDispatcher, Panics};

    let server = Server::<Postcard>::new()
        .register(PingServiceDispatcher::new(EchoHandler))
        .register(CrashyDispatcher::new(Panics));
    let port = start_server_with(server).await;
    let transport = TcpTransport::<Postcard>::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    // Before the server caught panics, this call never got a reply, so bound
    // the wait rather than hang the test.
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        CrashyClient::new(transport.clone()).boom(),
    )
    .await
    .expect("no reply to a call whose handler panicked")
    .unwrap_err();
    let lateen::CallError::Protocol(msg) = err else {
        panic!("expected CallError::Protocol, got {:?}", err);
    };
    assert_eq!(msg, "handler panicked: Crashy.boom");

    // The connection and the other service keep working.
    let resp = PingServiceClient::new(transport)
        .ping(PingRequest {
            text: "after".into(),
        })
        .await
        .unwrap();
    assert_eq!(resp.echo, "pong: after");
}

/// A hand-written dispatcher whose future panics when dropped, after it has
/// either returned a reply or panicked while polled. For the `Admit` methods,
/// it is the admitting future that does.
mod drop_panics {
    use lateen::{Reply, ServiceDispatcher, ServiceRequest};
    use serde::{Deserialize, Serialize};
    use std::{
        future::Future,
        pin::Pin,
        task::{Context, Poll},
    };

    #[derive(Serialize, Deserialize)]
    pub enum Request {
        Ok,
        PanicInPoll,
        AdmitOk,
        AdmitPanicInPoll,
    }

    impl ServiceRequest for Request {
        const SERVICE: &'static str = "DropPanics";
        const METHODS: &'static [&'static str] =
            &["ok", "panic_in_poll", "admit_ok", "admit_panic_in_poll"];
        type Response<'r> = ();

        fn method_index(&self) -> u32 {
            match self {
                Self::Ok => 0,
                Self::PanicInPoll => 1,
                Self::AdmitOk => 2,
                Self::AdmitPanicInPoll => 3,
            }
        }
    }

    carry_whole_request!(Request);

    pub struct Dispatcher;

    struct PanicOnDrop<T> {
        panic_in_poll: bool,
        output: Option<T>,
    }

    impl<T: Unpin> Future for PanicOnDrop<T> {
        type Output = T;

        fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<T> {
            if self.panic_in_poll {
                panic!("poll bug");
            }
            Poll::Ready(self.output.take().unwrap())
        }
    }

    impl<T> Drop for PanicOnDrop<T> {
        fn drop(&mut self) {
            panic!("drop bug");
        }
    }

    impl ServiceDispatcher for Dispatcher {
        type Request<'a> = Request;

        fn dispatch<'a>(&'a self, req: Request) -> lateen::BoxFuture<'a, Reply<'a, Request>> {
            let panic_in_poll = matches!(req, Request::PanicInPoll | Request::AdmitPanicInPoll);
            match req {
                Request::Ok | Request::PanicInPoll => {
                    let reply: Reply<'_, Request> = Box::pin(PanicOnDrop {
                        panic_in_poll,
                        output: Some(()),
                    });
                    Box::pin(std::future::ready(reply))
                }
                Request::AdmitOk | Request::AdmitPanicInPoll => {
                    let reply: Reply<'_, Request> = Box::pin(std::future::ready(()));
                    Box::pin(PanicOnDrop {
                        panic_in_poll,
                        output: Some(reply),
                    })
                }
            }
        }
    }
}

#[tokio::test]
async fn tcp_dispatch_future_panicking_on_drop_still_answers() {
    use drop_panics::Request;
    use lateen::{CallError, ServiceRequest, Transport};

    let server = Server::<Postcard>::new()
        .register(PingServiceDispatcher::new(EchoHandler))
        .register(drop_panics::Dispatcher);
    let port = start_server_with(server).await;
    let transport = TcpTransport::<Postcard>::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let call = |req| tokio::time::timeout(std::time::Duration::from_secs(5), transport.call(req));

    for (ok, panics) in [
        (Request::Ok, Request::PanicInPoll),
        (Request::AdmitOk, Request::AdmitPanicInPoll),
    ] {
        // The reply was ready before the drop panicked, so it is still sent.
        call(ok).await.expect("no reply").unwrap();

        // Poll panicked, then the drop panicked too: still one protocol error.
        let expected = format!("handler panicked: DropPanics.{}", panics.method());
        let resp = call(panics).await.expect("no reply");
        assert!(
            matches!(&resp, Err(CallError::Protocol(m)) if *m == expected),
            "got {resp:?}"
        );
    }

    let resp = PingServiceClient::new(transport.clone())
        .ping(PingRequest {
            text: "after".into(),
        })
        .await
        .unwrap();
    assert_eq!(resp.echo, "pong: after");
}

/// A hand-written dispatcher that panics in `dispatch` itself, before it
/// returns a future, or for `Admit`, while admitting. Generated dispatchers
/// can't: their work is all inside the reply.
mod dispatch_panics {
    use lateen::{Reply, ServiceDispatcher, ServiceRequest};
    use serde::{Deserialize, Serialize};

    #[derive(Clone, Copy, Serialize, Deserialize)]
    pub enum Request {
        Boom,
        Admit,
    }

    impl ServiceRequest for Request {
        const SERVICE: &'static str = "DispatchPanics";
        const METHODS: &'static [&'static str] = &["boom", "admit"];
        type Response<'r> = ();

        fn method_index(&self) -> u32 {
            match self {
                Self::Boom => 0,
                Self::Admit => 1,
            }
        }
    }

    carry_whole_request!(Request);

    pub struct Dispatcher;

    impl ServiceDispatcher for Dispatcher {
        type Request<'a> = Request;

        fn dispatch<'a>(&'a self, req: Request) -> lateen::BoxFuture<'a, Reply<'a, Request>> {
            match req {
                Request::Boom => panic!("dispatch bug"),
                Request::Admit => Box::pin(std::future::poll_fn(
                    |_| -> std::task::Poll<Reply<'_, Request>> { panic!("admission bug") },
                )),
            }
        }
    }
}

/// A request whose `Deserialize` panics, before the handler is known.
mod decode_panics {
    use lateen::{ServiceDispatcher, ServiceRequest};
    use serde::{Deserialize, Deserializer, Serialize};

    #[derive(Serialize)]
    pub struct Request;

    impl<'de> Deserialize<'de> for Request {
        fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
            panic!("decode bug");
        }
    }

    impl ServiceRequest for Request {
        const SERVICE: &'static str = "DecodePanics";
        const METHODS: &'static [&'static str] = &["m"];
        type Response<'r> = ();

        fn method_index(&self) -> u32 {
            0
        }
    }

    carry_whole_request!(Request);

    pub struct Dispatcher;

    impl ServiceDispatcher for Dispatcher {
        type Request<'a> = Request;

        fn dispatch<'a>(
            &'a self,
            _req: Request,
        ) -> lateen::BoxFuture<'a, lateen::Reply<'a, Request>> {
            let reply: lateen::Reply<'_, Request> = Box::pin(std::future::ready(()));
            Box::pin(std::future::ready(reply))
        }
    }
}

#[tokio::test]
async fn tcp_dispatcher_panicking_in_dispatch_or_admission_is_protocol_error() {
    use lateen::{CallError, ServiceRequest, Transport};

    let server = Server::<Postcard>::new()
        .register(PingServiceDispatcher::new(EchoHandler))
        .register(dispatch_panics::Dispatcher)
        .register(decode_panics::Dispatcher);
    let port = start_server_with(server).await;
    let transport = TcpTransport::<Postcard>::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    fn within<F: Future>(call: F) -> tokio::time::Timeout<F> {
        tokio::time::timeout(std::time::Duration::from_secs(5), call)
    }

    for req in [
        dispatch_panics::Request::Boom,
        dispatch_panics::Request::Admit,
    ] {
        let resp = within(transport.call(req))
            .await
            .expect("no reply to a call whose dispatcher panicked");
        let expected = format!("handler panicked: DispatchPanics.{}", req.method());
        assert!(
            matches!(&resp, Err(CallError::Protocol(m)) if *m == expected),
            "got {resp:?}"
        );

        // Without a reply wanted, the panic is dropped.
        transport.call(lateen::Tell(req)).await.unwrap();
    }

    let resp = within(transport.call(decode_panics::Request))
        .await
        .expect("no reply to a call whose request panicked while decoding");
    assert!(
        matches!(&resp, Err(CallError::Protocol(m)) if m == "decoding a request for DecodePanics panicked"),
        "got {resp:?}"
    );

    // The connection and the other service keep working.
    let resp = PingServiceClient::new(transport)
        .ping(PingRequest {
            text: "after".into(),
        })
        .await
        .unwrap();
    assert_eq!(resp.echo, "pong: after");
}

// ── Oversized responses ───────────────────────────────────────────────────────

#[rpc]
pub trait BlobService {
    /// Returns `len` zero bytes.
    async fn blob(&self, len: u32) -> Result<Vec<u8>, PingError>;
}

struct BlobHandler;

impl BlobService for BlobHandler {
    async fn blob(&self, len: u32) -> Result<Vec<u8>, PingError> {
        Ok(vec![0; len as usize])
    }
}

#[tokio::test]
async fn tcp_oversized_response_is_protocol_error_and_connection_survives() {
    let port = start_server_with(
        Server::<Postcard>::new().register(BlobServiceDispatcher::new(BlobHandler)),
    )
    .await;
    let transport = TcpTransport::<Postcard>::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();
    let client = BlobServiceClient::new(transport);
    let timeout = std::time::Duration::from_secs(10);

    let too_big = (lateen::framing::DEFAULT_MAX_FRAME_SIZE + 1024) as u32;
    let err = tokio::time::timeout(timeout, client.blob(too_big))
        .await
        .expect("oversized call hung")
        .unwrap_err();
    let lateen::CallError::Protocol(msg) = err else {
        panic!("expected CallError::Protocol, got {:?}", err);
    };
    assert!(msg.starts_with("response too large: "), "got {msg:?}");

    // The connection's writer must still be alive for later calls.
    let small = tokio::time::timeout(timeout, client.blob(16))
        .await
        .expect("call after an oversized response hung")
        .unwrap();
    assert_eq!(small, vec![0; 16]);
}

/// A hand-written `PingService` dispatcher that answers every call with the
/// reply to `reject`.
struct WrongReply;

impl lateen::ServiceDispatcher for WrongReply {
    type Request<'a> = PingServiceRequest;

    fn dispatch<'a>(
        &'a self,
        _req: PingServiceRequest,
    ) -> lateen::BoxFuture<'a, lateen::Reply<'a, PingServiceRequest>> {
        let reply: lateen::Reply<'_, PingServiceRequest> = Box::pin(async {
            PingServiceResponse::Reject(Ok(PingResponse {
                echo: "wrong".into(),
            }))
        });
        Box::pin(std::future::ready(reply))
    }
}

#[tokio::test]
async fn reply_to_another_method_is_protocol_error() {
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(WrongReply)
        .build();
    let err = PingServiceClient::new(transport)
        .ping(PingRequest { text: "x".into() })
        .await
        .unwrap_err();
    let lateen::CallError::Protocol(msg) = err else {
        panic!("expected CallError::Protocol, got {err:?}");
    };
    assert_eq!(msg, "the server did not answer `ping` with its reply");
}
