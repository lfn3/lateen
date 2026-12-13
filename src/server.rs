use crate::{
    WireResponse,
    frame::{RequestFrame, ResponseFrame},
    framing::{read_frame, write_frame},
    transport::ServiceDispatcher,
};
use std::{collections::HashMap, sync::Arc};
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};

type Dispatchers = Arc<HashMap<String, Box<dyn ServiceDispatcher>>>;

/// Listens for TCP connections and dispatches incoming RPC calls to registered
/// [`ServiceDispatcher`]s.
///
/// Multiple services can be registered; they are routed by the service name
/// embedded in each request frame. Requests on a single connection are handled
/// concurrently (one task per in-flight request).
///
/// # Example
/// ```rust,ignore
/// Server::new()
///     .register(PingServiceDispatcher::new(MyPingHandler))
///     .serve("127.0.0.1:9000")
///     .await?;
/// ```
pub struct Server {
    dispatchers: HashMap<String, Box<dyn ServiceDispatcher>>,
}

impl Default for Server {
    fn default() -> Self {
        Self::new()
    }
}

impl Server {
    pub fn new() -> Self {
        Self {
            dispatchers: HashMap::new(),
        }
    }

    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self {
        self.dispatchers
            .insert(dispatcher.service_name().to_string(), Box::new(dispatcher));
        self
    }

    /// Binds `addr` and serves connections on it until accepting fails.
    pub async fn serve(self, addr: impl ToSocketAddrs) -> std::io::Result<()> {
        self.serve_listener(TcpListener::bind(addr).await?).await
    }

    /// Serves connections on a listener that is already bound.
    ///
    /// Useful when the caller needs the address before the server starts, for
    /// example after binding port 0 to get a free port from the OS.
    pub async fn serve_listener(self, listener: TcpListener) -> std::io::Result<()> {
        let dispatchers: Dispatchers = Arc::new(self.dispatchers);

        loop {
            let (stream, _peer) = listener.accept().await?;
            let dispatchers = Arc::clone(&dispatchers);
            tokio::spawn(handle_connection(stream, dispatchers));
        }
    }
}

async fn handle_connection(stream: TcpStream, dispatchers: Dispatchers) {
    let (mut read_half, write_half) = stream.into_split();

    // A channel lets spawned per-request tasks send responses without
    // coordinating on a shared write lock.
    let (resp_tx, mut resp_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();

    // Writer task
    tokio::spawn(async move {
        let mut wh = write_half;
        while let Some(bytes) = resp_rx.recv().await {
            if write_frame(&mut wh, &bytes).await.is_err() {
                break;
            }
        }
    });

    // Read loop — spawns one task per in-flight request.
    loop {
        let raw = match read_frame(&mut read_half).await {
            Ok(b) => b,
            Err(_) => break,
        };

        let frame: RequestFrame = match postcard::from_bytes(&raw) {
            Ok(f) => f,
            Err(_) => continue,
        };

        let dispatchers = Arc::clone(&dispatchers);
        let resp_tx = resp_tx.clone();

        tokio::spawn(async move {
            let id = frame.id;
            let wire_response = if let Some(dispatcher) = dispatchers.get(frame.service.as_str()) {
                dispatcher.dispatch(&frame.method, &frame.payload).await
            } else {
                WireResponse::ProtocolError(format!("unknown service: {}", frame.service))
            };

            let response_frame = ResponseFrame {
                id,
                payload: wire_response,
            };
            if let Ok(bytes) = postcard::to_allocvec(&response_frame) {
                let _ = resp_tx.send(bytes);
            }
        });
    }
}
