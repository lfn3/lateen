use crate::{
    WireResponse,
    frame::{RequestFrame, ResponseFrame},
    framing::{read_frame, write_frame},
    transport::ServiceDispatcher,
};
use std::{collections::HashMap, io::ErrorKind, sync::Arc, time::Duration};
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

    /// Binds `addr` and serves connections on it.
    ///
    /// Only binding can fail; once listening, this runs until the future is
    /// dropped. See [`Server::serve_listener`].
    pub async fn serve(self, addr: impl ToSocketAddrs) -> std::io::Result<()> {
        let listener = TcpListener::bind(addr).await?;
        self.serve_listener(listener).await
    }

    /// Serves connections on an already-bound listener.
    ///
    /// Useful when the caller needs the bound address first, e.g. after
    /// binding port 0. Runs until the future is dropped: an error accepting
    /// one connection does not stop the server. Errors that concern only the
    /// incoming connection (it was aborted or reset before being accepted)
    /// are ignored; after any other error, such as running out of file
    /// descriptors, the server pauses briefly so the loop does not spin
    /// while the condition lasts.
    pub async fn serve_listener(self, listener: TcpListener) -> std::io::Result<()> {
        let dispatchers: Dispatchers = Arc::new(self.dispatchers);

        loop {
            let stream = match listener.accept().await {
                Ok((stream, _peer)) => stream,
                Err(e) if is_connection_error(&e) => continue,
                Err(_) => {
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                    continue;
                }
            };
            let dispatchers = Arc::clone(&dispatchers);
            tokio::spawn(handle_connection(stream, dispatchers));
        }
    }
}

/// How long to pause after an accept error that is not specific to one
/// connection (e.g. EMFILE) before trying again.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// Whether an accept error concerns only the connection being accepted, so
/// the next accept can be tried right away.
fn is_connection_error(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionRefused
            | ErrorKind::Interrupted
    )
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
            Err(e) => {
                // The id is the frame's first field. If it can still be read,
                // tell the caller its request was undecodable instead of
                // leaving the call waiting for a reply that never comes. If
                // not, there is nobody to address a reply to: skip the frame.
                if let Ok((id, _)) = postcard::take_from_bytes::<u32>(&raw) {
                    let response_frame = ResponseFrame {
                        id,
                        payload: WireResponse::ProtocolError(format!(
                            "could not decode request frame: {e}"
                        )),
                    };
                    if let Ok(bytes) = postcard::to_allocvec(&response_frame) {
                        let _ = resp_tx.send(bytes);
                    }
                }
                continue;
            }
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
