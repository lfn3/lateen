use crate::{
    WireResponse,
    frame::{RequestFrame, ResponseFrame},
    framing::{read_frame, write_frame},
    transport::ServiceDispatcher,
};
use std::{
    any::Any,
    collections::HashMap,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::net::{TcpListener, TcpStream, ToSocketAddrs};

type Dispatchers = Arc<HashMap<String, Box<dyn ServiceDispatcher>>>;

/// Listens for TCP connections and dispatches incoming RPC calls to registered
/// [`ServiceDispatcher`]s.
///
/// Multiple services can be registered; they are routed by the service name
/// embedded in each request frame. Requests on a single connection are handled
/// concurrently (one task per in-flight request). If a handler panics, its
/// caller gets a protocol error and the connection keeps serving.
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
            // A panicking handler must still produce a response: otherwise
            // the task dies without one and the caller waits forever.
            let wire_response = dispatch_frame(&dispatchers, &frame).await;

            let response_frame = ResponseFrame {
                id: frame.id,
                payload: wire_response,
            };
            if let Ok(bytes) = postcard::to_allocvec(&response_frame) {
                let _ = resp_tx.send(bytes);
            }
        });
    }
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
