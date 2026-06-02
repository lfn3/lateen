use rpc::{InMemoryTransport, Server, TcpTransport, rpc};
use serde::{Deserialize, Serialize};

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
    let transport = InMemoryTransport::builder()
        .register(PingServiceDispatcher::new(EchoHandler))
        .build();

    let client = PingServiceClient::new(transport);
    let resp = client
        .ping(PingRequest { text: "hello".into() })
        .await
        .unwrap();

    assert_eq!(resp, PingResponse { echo: "pong: hello".into() });
}

#[tokio::test]
async fn inmemory_service_error_propagates() {
    let transport = InMemoryTransport::builder()
        .register(PingServiceDispatcher::new(EchoHandler))
        .build();

    let client = PingServiceClient::new(transport);
    let err = client
        .reject(PingRequest { text: "bad".into() })
        .await
        .unwrap_err();

    let rpc::CallError::Service(ping_err) = err else {
        panic!("expected CallError::Service, got {:?}", err);
    };
    assert_eq!(ping_err.message, "rejected: bad");
}

#[tokio::test]
async fn inmemory_unknown_service_error() {
    // Transport with no registered services.
    let transport = InMemoryTransport::builder().build();
    let client = PingServiceClient::new(transport);

    let err = client
        .ping(PingRequest { text: "x".into() })
        .await
        .unwrap_err();

    assert!(matches!(err, rpc::CallError::Transport(_)));
}

#[tokio::test]
async fn inmemory_concurrent_calls() {
    let transport = InMemoryTransport::builder()
        .register(PingServiceDispatcher::new(EchoHandler))
        .build();

    let client = PingServiceClient::new(transport);

    // Fire 20 concurrent pings and verify all responses arrive correctly.
    let handles: Vec<_> = (0..20)
        .map(|i| {
            let c = client.clone();
            tokio::spawn(async move {
                c.ping(PingRequest { text: i.to_string() }).await
            })
        })
        .collect();

    for (i, h) in handles.into_iter().enumerate() {
        let resp = h.await.unwrap().unwrap();
        assert_eq!(resp.echo, format!("pong: {}", i));
    }
}

// ── TCP end-to-end tests ──────────────────────────────────────────────────────

async fn start_server() -> u16 {
    // Bind to port 0 to get an OS-assigned free port.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    tokio::spawn(async move {
        Server::new()
            .register(PingServiceDispatcher::new(EchoHandler))
            .serve(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
    });

    // Give the server a moment to start.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    port
}

#[tokio::test]
async fn tcp_ping_ok() {
    let port = start_server().await;
    let transport = TcpTransport::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let client = PingServiceClient::new(transport);
    let resp = client
        .ping(PingRequest { text: "world".into() })
        .await
        .unwrap();

    assert_eq!(resp.echo, "pong: world");
}

#[tokio::test]
async fn tcp_service_error_propagates() {
    let port = start_server().await;
    let transport = TcpTransport::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let client = PingServiceClient::new(transport);
    let err = client
        .reject(PingRequest { text: "oops".into() })
        .await
        .unwrap_err();

    let rpc::CallError::Service(e) = err else {
        panic!("expected CallError::Service, got {:?}", err);
    };
    assert_eq!(e.message, "rejected: oops");
}

#[tokio::test]
async fn tcp_multiplexed_concurrent_calls() {
    let port = start_server().await;
    let transport = TcpTransport::connect(format!("127.0.0.1:{port}"))
        .await
        .unwrap();

    let client = PingServiceClient::new(transport);

    let handles: Vec<_> = (0..50)
        .map(|i| {
            let c = client.clone();
            tokio::spawn(async move {
                c.ping(PingRequest { text: i.to_string() }).await
            })
        })
        .collect();

    for (i, h) in handles.into_iter().enumerate() {
        let resp = h.await.unwrap().unwrap();
        assert_eq!(resp.echo, format!("pong: {}", i));
    }
}
