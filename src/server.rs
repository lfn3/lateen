use crate::{
    WireResponse,
    frame::{RequestFrame, ResponseFrame},
    framing::{read_frame, write_frame},
    transport::ServiceDispatcher,
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{collections::HashMap, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::mpsc::{self, UnboundedReceiver, UnboundedSender},
};

type Dispatchers = HashMap<String, Box<dyn ServiceDispatcher>>;

/// Dispatches incoming RPC calls to registered [`ServiceDispatcher`]s.
///
/// Multiple services can be registered; they are routed by the service name
/// embedded in each request frame.
///
/// There are two ways to run it:
///
/// - [`serve`](Self::serve) and [`serve_listener`](Self::serve_listener)
///   accept TCP connections and spawn tasks onto the current tokio runtime:
///   one per connection and one per in-flight request.
/// - [`serve_connection`](Self::serve_connection) serves a single
///   connection without spawning anything, so the caller decides where and
///   how it runs.
///
/// # Example
/// ```rust,ignore
/// Server::new()
///     .register(PingServiceDispatcher::new(MyPingHandler))
///     .serve("127.0.0.1:9000")
///     .await?;
/// ```
pub struct Server {
    dispatchers: Dispatchers,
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
    ///
    /// Spawns a task per connection and per in-flight request onto the
    /// current tokio runtime.
    pub async fn serve(self, addr: impl ToSocketAddrs) -> std::io::Result<()> {
        self.serve_listener(TcpListener::bind(addr).await?).await
    }

    /// Serves connections on a listener that is already bound.
    ///
    /// Useful when the caller needs the address before the server starts, for
    /// example after binding port 0 to get a free port from the OS. Spawns
    /// tasks as [`serve`](Self::serve) does.
    pub async fn serve_listener(self, listener: TcpListener) -> std::io::Result<()> {
        let dispatchers = Arc::new(self.dispatchers);

        loop {
            let (stream, _peer) = listener.accept().await?;
            tokio::spawn(serve_spawning(stream, Arc::clone(&dispatchers)));
        }
    }

    /// Serves a single connection on the current task, without spawning.
    ///
    /// Requests on the connection are handled concurrently, but all within
    /// the returned future, so they run on whichever thread polls it. A
    /// handler that blocks or computes for a long time holds up the other
    /// requests on the connection.
    ///
    /// Completes when the client closes the connection or reading from it
    /// fails, once the requests already received have been answered.
    pub async fn serve_connection<IO>(&self, io: IO)
    where
        IO: AsyncRead + AsyncWrite,
    {
        let (reader, writer) = tokio::io::split(io);
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let (resp_tx, resp_rx) = mpsc::unbounded_channel();

        tokio::join!(
            read_requests(reader, move |frame| {
                let _ = req_tx.send(frame);
            }),
            run_requests(&self.dispatchers, req_rx, resp_tx),
            write_responses(writer, resp_rx),
        );
    }
}

/// Serves one connection, spawning a task per request so that requests on
/// one connection can run in parallel on a multithreaded runtime.
async fn serve_spawning(stream: TcpStream, dispatchers: Arc<Dispatchers>) {
    let (reader, writer) = stream.into_split();
    let (resp_tx, resp_rx) = mpsc::unbounded_channel();

    let spawn_request = move |frame| {
        let dispatchers = Arc::clone(&dispatchers);
        let resp_tx = resp_tx.clone();
        tokio::spawn(async move {
            if let Some(bytes) = respond(&dispatchers, frame).await {
                let _ = resp_tx.send(bytes);
            }
        });
    };

    tokio::join!(
        read_requests(reader, spawn_request),
        write_responses(writer, resp_rx),
    );
}

/// Reads request frames until the connection closes or fails, passing each
/// to `on_request`. Frames that do not decode are skipped.
async fn read_requests(
    mut reader: impl AsyncRead + Unpin,
    mut on_request: impl FnMut(RequestFrame),
) {
    while let Ok(raw) = read_frame(&mut reader).await {
        if let Ok(frame) = postcard::from_bytes(&raw) {
            on_request(frame);
        }
    }
}

/// Answers requests as they arrive, polling every in-flight one within this
/// future, until `requests` closes and all of them are answered.
async fn run_requests(
    dispatchers: &Dispatchers,
    mut requests: UnboundedReceiver<RequestFrame>,
    responses: UnboundedSender<Vec<u8>>,
) {
    let mut in_flight = FuturesUnordered::new();
    loop {
        tokio::select! {
            biased;
            Some(response) = in_flight.next() => send_response(&responses, response),
            request = requests.recv() => match request {
                Some(frame) => in_flight.push(respond(dispatchers, frame)),
                None => break,
            },
        }
    }
    while let Some(response) = in_flight.next().await {
        send_response(&responses, response);
    }
}

fn send_response(responses: &UnboundedSender<Vec<u8>>, response: Option<Vec<u8>>) {
    if let Some(bytes) = response {
        let _ = responses.send(bytes);
    }
}

/// Writes encoded response frames until every sender is gone or writing
/// fails.
async fn write_responses(
    mut writer: impl AsyncWrite + Unpin,
    mut responses: UnboundedReceiver<Vec<u8>>,
) {
    while let Some(bytes) = responses.recv().await {
        if write_frame(&mut writer, &bytes).await.is_err() {
            break;
        }
    }
}

/// Dispatches one request and encodes the response frame, or returns `None`
/// if the response cannot be encoded.
async fn respond(dispatchers: &Dispatchers, frame: RequestFrame) -> Option<Vec<u8>> {
    let payload = match dispatchers.get(frame.service.as_str()) {
        Some(dispatcher) => dispatcher.dispatch(&frame.method, &frame.payload).await,
        None => WireResponse::ProtocolError(format!("unknown service: {}", frame.service)),
    };
    let response = ResponseFrame {
        id: frame.id,
        payload,
    };
    postcard::to_allocvec(&response).ok()
}
