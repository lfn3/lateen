use crate::{
    WireResponse,
    frame::{RequestFrame, ResponseFrame},
    framing::{DEFAULT_MAX_FRAME_SIZE, read_frame, write_frame},
    transport::ServiceDispatcher,
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{
    any::Any,
    collections::HashMap,
    io::ErrorKind,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::mpsc::{self, UnboundedReceiver, UnboundedSender},
};

type Dispatchers = HashMap<String, Box<dyn ServiceDispatcher>>;

/// Dispatches incoming RPC calls to registered [`ServiceDispatcher`]s.
///
/// Multiple services can be registered; they are routed by the service name
/// embedded in each request frame. If a handler panics, its caller gets a
/// protocol error and the connection keeps serving.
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

    /// Binds `addr` and serves connections on it. Only binding can fail:
    /// accept errors never stop the server.
    ///
    /// Spawns a task per connection and per in-flight request onto the
    /// current tokio runtime. Dropping the returned future stops accepting
    /// connections; the ones already accepted keep being served by their
    /// tasks.
    pub async fn serve(self, addr: impl ToSocketAddrs) -> std::io::Result<()> {
        self.serve_listener(TcpListener::bind(addr).await?).await
    }

    /// Serves connections on a listener that is already bound.
    ///
    /// Useful when the caller needs the address before the server starts, for
    /// example after binding port 0 to get a free port from the OS. Spawns
    /// tasks, and behaves when dropped, as [`serve`](Self::serve) does.
    pub async fn serve_listener(self, listener: TcpListener) -> std::io::Result<()> {
        let dispatchers = Arc::new(self.dispatchers);

        loop {
            let stream = match listener.accept().await {
                Ok((stream, _peer)) => stream,
                Err(e) if is_connection_error(&e) => continue,
                // e.g. EMFILE: likely to persist, so don't spin on it.
                Err(_) => {
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                    continue;
                }
            };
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
    /// fails, once the requests already received have been answered. Dropping
    /// it before then cancels the handlers it is running and closes the
    /// connection, so their callers fail with
    /// [`TransportError::ConnectionClosed`](crate::TransportError::ConnectionClosed).
    pub async fn serve_connection<IO>(&self, io: IO)
    where
        IO: AsyncRead + AsyncWrite,
    {
        let (reader, writer) = tokio::io::split(io);
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        let (resp_tx, resp_rx) = mpsc::unbounded_channel();

        tokio::join!(
            read_requests(reader, resp_tx.clone(), move |frame| {
                let _ = req_tx.send(frame);
            }),
            run_requests(&self.dispatchers, req_rx, resp_tx),
            write_responses(writer, resp_rx),
        );
    }
}

const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// Errors that affect only the one incoming connection.
fn is_connection_error(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionRefused
            | ErrorKind::Interrupted
    )
}

/// Serves one connection, spawning a task per request so that requests on
/// one connection can run in parallel on a multithreaded runtime.
async fn serve_spawning(stream: TcpStream, dispatchers: Arc<Dispatchers>) {
    let (reader, writer) = stream.into_split();
    let (resp_tx, resp_rx) = mpsc::unbounded_channel();
    let error_tx = resp_tx.clone();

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
        read_requests(reader, error_tx, spawn_request),
        write_responses(writer, resp_rx),
    );
}

/// Reads request frames until the connection closes or fails, passing each
/// to `on_request`. A frame that does not decode is answered with a protocol
/// error if its id is readable, so its caller doesn't hang, and skipped
/// otherwise.
async fn read_requests(
    mut reader: impl AsyncRead + Unpin,
    responses: UnboundedSender<Vec<u8>>,
    mut on_request: impl FnMut(RequestFrame),
) {
    while let Ok(raw) = read_frame(&mut reader).await {
        match postcard::from_bytes(&raw) {
            Ok(frame) => on_request(frame),
            Err(e) => {
                // The id is the frame's first field.
                if let Ok((id, _)) = postcard::take_from_bytes::<u32>(&raw) {
                    let response = ResponseFrame {
                        id,
                        payload: WireResponse::ProtocolError(format!(
                            "could not decode request frame: {e}"
                        )),
                    };
                    send_response(&responses, postcard::to_allocvec(&response).ok());
                }
            }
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
///
/// A panicking handler must still produce a response: otherwise the caller
/// waits forever. Under [`Server::serve_connection`] the panic would also
/// unwind through the whole connection, and every request on it.
async fn respond(dispatchers: &Dispatchers, frame: RequestFrame) -> Option<Vec<u8>> {
    let payload = dispatch_frame(dispatchers, &frame).await;
    let response = ResponseFrame {
        id: frame.id,
        payload,
    };
    encode_response(&response)
}

/// Routes one request frame to its service's dispatcher, turning a panic in
/// the dispatcher or its future into a protocol error.
async fn dispatch_frame(dispatchers: &Dispatchers, frame: &RequestFrame) -> WireResponse {
    let Some(dispatcher) = dispatchers.get(frame.service.as_str()) else {
        return WireResponse::ProtocolError(format!("unknown service: {}", frame.service));
    };
    let panicked = || {
        WireResponse::ProtocolError(format!(
            "handler panicked: {}.{}",
            frame.service, frame.method
        ))
    };

    // The dispatcher's future goes straight into `CatchUnwind`, not behind an
    // `.await` in this function: if it were awaited here, a panic in its
    // `poll` would drop it while unwinding, and a second panic from its
    // destructor would abort the process.
    match panic::catch_unwind(AssertUnwindSafe(|| {
        dispatcher.dispatch(&frame.method, &frame.payload)
    })) {
        Ok(future) => CatchUnwind(Some(future))
            .await
            .unwrap_or_else(|_panic| panicked()),
        Err(_panic) => panicked(),
    }
}

/// Polls a future, turning a panic during any poll into `Err` with the panic
/// payload, as `std::panic::catch_unwind` does for a closure.
///
/// Once the future finishes or panics, it is dropped inside `catch_unwind`
/// too, so a destructor that panics is caught rather than taking down the
/// task (or, during an unwind, the process). A finished future's output is
/// kept even if its destructor then panics.
///
/// The future is not polled again after it panics. Whatever state the panic
/// left behind (a handler's half-updated data, say) is not repaired, which is
/// what `AssertUnwindSafe` accepts.
struct CatchUnwind<F>(Option<F>);

impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let slot = &mut self.get_mut().0;
        let Some(inner) = slot.as_mut() else {
            panic!("CatchUnwind polled after completion");
        };
        let output = match panic::catch_unwind(AssertUnwindSafe(|| Pin::new(inner).poll(cx))) {
            Ok(Poll::Pending) => return Poll::Pending,
            Ok(Poll::Ready(output)) => Ok(output),
            Err(payload) => Err(payload),
        };
        let finished = slot.take();
        // The panic hook has already reported a destructor's panic.
        let _ = panic::catch_unwind(AssertUnwindSafe(move || drop(finished)));
        Poll::Ready(output)
    }
}

/// Encodes a response frame, replacing one over [`DEFAULT_MAX_FRAME_SIZE`]
/// with a protocol error: `write_frame` would refuse it and stop the writer.
fn encode_response(frame: &ResponseFrame) -> Option<Vec<u8>> {
    let bytes = postcard::to_allocvec(frame).ok()?;
    if bytes.len() <= DEFAULT_MAX_FRAME_SIZE {
        return Some(bytes);
    }
    let too_large = ResponseFrame {
        id: frame.id,
        payload: WireResponse::ProtocolError(format!(
            "response too large: {} bytes, limit {DEFAULT_MAX_FRAME_SIZE}",
            bytes.len()
        )),
    };
    postcard::to_allocvec(&too_large).ok()
}
