use lateen::{CallError, Postcard, Server, TcpTransport, rpc};
use std::time::Duration;
use tokio::{
    io::BufStream,
    net::{TcpListener, TcpStream},
    runtime::Handle,
    sync::watch,
};

#[rpc]
pub trait Gate {
    /// Completes once `open` has been called, with the value it was given.
    async fn wait(&self) -> u32;
    fn open(&self, value: u32);
    fn boom(&self) -> u32;
}

struct WatchGate(watch::Sender<u32>);

impl Gate for WatchGate {
    async fn wait(&self) -> u32 {
        *self.0.subscribe().wait_for(|&v| v != 0).await.unwrap()
    }

    fn open(&self, value: u32) {
        self.0.send_replace(value);
    }

    fn boom(&self) -> u32 {
        panic!("handler bug");
    }
}

/// A server and a client share one task on a single-threaded runtime and
/// nothing is spawned. The client's `wait` only returns after its `open`, so
/// this also checks that requests on one connection run concurrently, and it
/// finishes only if dropping the client shuts the connection down. A panicking
/// handler gets its caller a protocol error without taking down the task.
#[tokio::test(flavor = "current_thread")]
async fn server_and_client_run_on_one_task() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server =
        Server::<Postcard>::new().register(GateDispatcher::new(WatchGate(watch::Sender::new(0))));

    let serve = async {
        let (stream, _) = listener.accept().await.unwrap();
        server.serve_connection(stream).await.unwrap();
    };

    let (transport, driver) =
        TcpTransport::<Postcard>::from_stream(TcpStream::connect(addr).await.unwrap());
    let calls = async move {
        let client = GateClient::new(transport);
        match client.boom().await {
            Err(CallError::Protocol(msg)) => assert_eq!(msg, "handler panicked: Gate.boom"),
            other => panic!("expected CallError::Protocol, got {other:?}"),
        }
        let (waited, opened) = tokio::join!(client.wait(), client.open(7));
        assert_eq!(waited.unwrap(), 7);
        opened.unwrap();
        assert_eq!(Handle::current().metrics().num_alive_tasks(), 0);
    };

    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(serve, driver, calls);
    })
    .await
    .expect("calls or shutdown hung");
}

/// `serve_connection` flushes its writer, so a connection wrapped in a
/// buffer still gets its responses.
#[tokio::test(flavor = "current_thread")]
async fn serve_connection_flushes_a_buffered_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server =
        Server::<Postcard>::new().register(GateDispatcher::new(WatchGate(watch::Sender::new(0))));

    let serve = async {
        let (stream, _) = listener.accept().await.unwrap();
        server
            .serve_connection(BufStream::new(stream))
            .await
            .unwrap();
    };

    let (transport, driver) =
        TcpTransport::<Postcard>::from_stream(TcpStream::connect(addr).await.unwrap());
    let calls = async move {
        let client = GateClient::new(transport);
        client.open(3).await.unwrap();
        assert_eq!(client.wait().await.unwrap(), 3);
    };

    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(serve, driver, calls);
    })
    .await
    .expect("responses stayed in the server's buffer");
}
