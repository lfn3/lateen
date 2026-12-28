use crate::{
    framing::{DEFAULT_MAX_FRAME_SIZE, greet, read_frame, write_frame},
    tcp::DEFAULT_LIVENESS_TIMEOUT,
};
use futures_util::{
    FutureExt, StreamExt,
    future::Shared,
    stream::{self, FuturesUnordered},
};
use lateen_core::{
    BoxFuture, Dispatchers, Format, InFlight, Shutdown, Shutdownable, TransportError, WireResponse,
    frame::{
        Batch, CallId, ControlItem, OutputItem, ReplyItem, RequestItem, heartbeat_bytes,
        is_heartbeat,
    },
    hello::Hello,
    transport::{ReadRequest, ServiceDispatcher},
};
use std::{
    collections::{HashMap, VecDeque},
    io::{self, ErrorKind},
    pin::{Pin, pin},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::{
        mpsc::{self, UnboundedReceiver, UnboundedSender},
        watch,
    },
    task::JoinSet,
    time::Sleep,
};

/// Dispatches incoming RPC calls to registered [`ServiceDispatcher`]s, with
/// messages in format `F`: `Server::<Postcard>::new()`. Its clients use the
/// same format.
///
/// Each connection starts with the [peer check](lateen_core::hello): a client
/// whose format or byte order is not the server's has its connection closed
/// before any of its requests is read.
///
/// Multiple services can be registered; they are routed by the service name
/// carried by each request. If a handler panics, its caller gets a
/// protocol error and the connection keeps serving.
///
/// Dispatch starts in frame order: on each connection, the requests to each
/// service are admitted one at a time in the order they were sent, then run
/// concurrently (see [`ServiceDispatcher::dispatch`]). A service that is slow
/// to admit holds up only its own requests, until the connection's
/// [admission queue](Self::admission_queue_bytes) is full; then the
/// connection stops reading until it catches up. A fire-and-forget request
/// gets no response, even if it cannot be routed.
///
/// There are two ways to run it:
///
/// - [`serve`](Self::serve) and [`serve_listener`](Self::serve_listener)
///   accept connections, from TCP or any [`Listener`], and spawn tasks onto
///   the current tokio runtime: one per connection and one per in-flight
///   request.
/// - [`serve_connection`](Self::serve_connection) serves a single
///   connection without spawning anything, so the caller decides where and
///   how it runs.
///
/// # Shutting down
///
/// Give the server a [`Shutdown`] with [`shutdown`](Self::shutdown), and
/// trigger it to shut down gracefully. The server stops accepting, tells each
/// client it is going away and runs no new calls, but finishes the ones it is
/// running, and still runs fire-and-forget requests, whose callers were told
/// they were sent.
/// A client of this crate then fails later calls with
/// [`TransportError::ShuttingDown`]
/// without sending them, and closes its sending side as soon as no call is
/// part-way through being sent. The server closes the connection once it has
/// answered every request it read. Every call
/// either gets its answer or fails with `ShuttingDown`, which means it was
/// not run.
///
/// Each connection stays open until its client closes its side, or until the
/// [`InFlight`] given with the `Shutdown` drops it: never with
/// [`Continue`](InFlight::Continue), at the deadline with
/// [`Grace`](InFlight::Grace), and at once with
/// [`Cancel`](InFlight::Cancel). Dropping a connection cancels its handlers,
/// and their callers fail with
/// [`ConnectionClosed`](TransportError::ConnectionClosed).
///
/// Without a `Shutdown`, dropping the future of [`serve`](Self::serve) or
/// [`serve_listener`](Self::serve_listener) is the trigger: the connections it
/// accepted shut down the same way, with `Continue`.
///
/// Once every connection has closed, the server shuts each of its services
/// down (see [`ServiceDispatcher::shutdown`]), which a dispatcher generated
/// by `#[rpc]` passes on to its handler if it was made with `on_shutdown`.
/// `serve` completes once they have. So a handler can shut down the clients
/// it holds once it has answered every call that might use them.
///
/// To shut down this server alone, leaving the `Shutdown` it was given and
/// the rest of the process running, use its [`handle`](Self::handle).
///
/// # Example
/// ```rust,ignore
/// let grace = InFlight::grace(|| tokio::time::sleep(Duration::from_secs(30)));
/// Server::<Postcard>::new()
///     .register(PingServiceDispatcher::new(MyPingHandler))
///     .shutdown(shutdown, grace)
///     .serve("127.0.0.1:9000")
///     .await?;
/// ```
pub struct Server<F: Format> {
    dispatchers: Dispatchers<F>,
    state: Arc<ServerState>,
    // Given with a `Shutdown`; `Continue` without.
    in_flight: Option<InFlight>,
    admission_queue_bytes: usize,
    heartbeat: Option<Duration>,
    liveness: Option<Duration>,
}

impl<F: Format> Default for Server<F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<F: Format> From<Dispatchers<F>> for Server<F> {
    fn from(dispatchers: Dispatchers<F>) -> Self {
        let state = Arc::new(ServerState {
            shutdown: Shutdown::new(),
            serving: watch::Sender::new(0),
            services: Arc::new(Mutex::new(Some(services_of(&dispatchers)))),
            finished: Mutex::new(None),
        });
        Self {
            dispatchers,
            state,
            in_flight: None,
            admission_queue_bytes: DEFAULT_ADMISSION_QUEUE_BYTES,
            heartbeat: Some(DEFAULT_HEARTBEAT_INTERVAL),
            liveness: Some(DEFAULT_LIVENESS_TIMEOUT),
        }
    }
}

impl<F: Format> Server<F> {
    pub fn new() -> Self {
        Dispatchers::new().into()
    }

    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self
    where
        for<'a> D::Request<'a>: ReadRequest<'a, F>,
    {
        self.dispatchers = self.dispatchers.register(dispatcher);
        *lock(&self.state.services) = Some(services_of(&self.dispatchers));
        self
    }

    /// A handle that shuts this server down through [`Shutdownable`],
    /// leaving alone the [`Shutdown`] it was given, and with it the other
    /// servers and transports given that `Shutdown`. See [`ServerHandle`].
    pub fn handle(&self) -> ServerHandle {
        ServerHandle(Arc::clone(&self.state))
    }

    /// Shuts the server down gracefully once `shutdown` is triggered, dropping
    /// each connection still open when `in_flight` says (see
    /// [Shutting down](Self#shutting-down)). Give the same `Shutdown` to the
    /// process's transports to stop them together.
    ///
    /// The server listens to a [child](Shutdown::child) of `shutdown`, so
    /// shutting it down through its [`handle`](Self::handle) leaves
    /// `shutdown` alone. Without this, the handle shuts it down with
    /// [`InFlight::Continue`].
    ///
    /// Each connection makes its own [grace](InFlight::grace) deadline once
    /// the shutdown is triggered. A client of this crate stops sending as soon
    /// as it hears the server is going away, so its connection closes once the
    /// calls it already sent are answered: a grace only needs to cover the
    /// longest call. Even with [`Cancel`](InFlight::Cancel), the client is told
    /// the server is going away before its connection is dropped, if the
    /// connection can take that at once.
    pub fn shutdown(mut self, shutdown: Shutdown, in_flight: InFlight) -> Self {
        shutdown.adopt(&self.state.shutdown);
        self.in_flight = Some(in_flight);
        self
    }

    /// How many bytes of requests each connection may hold for services that
    /// are still admitting earlier ones, before it stops reading. Defaults to
    /// [`DEFAULT_ADMISSION_QUEUE_BYTES`].
    ///
    /// While a service's admission waits, its later requests queue here and
    /// requests to other services carry on. Once the queue is full, every
    /// service on the connection waits, and so does the client's sending.
    /// The limit is checked between batches: a batch is read whole, so its
    /// requests can take the queue past the limit. With `0`, the connection
    /// stops reading as soon as anything waits, until the queue is empty
    /// again.
    pub fn admission_queue_bytes(mut self, bytes: usize) -> Self {
        self.admission_queue_bytes = bytes;
        self
    }

    /// How long a connection may go without the server sending anything
    /// before it sends a [heartbeat](ControlItem::Heartbeat), or `None` to
    /// send none. Defaults to [`DEFAULT_HEARTBEAT_INTERVAL`].
    ///
    /// Heartbeats let a client tell a quiet connection from a dead one: a
    /// client of this crate gives the connection up once nothing has arrived
    /// for its
    /// [liveness timeout](crate::TcpTransportBuilder::liveness_timeout),
    /// which must be longer than this: the server refuses a client whose
    /// timeout isn't, with
    /// [`Incompatible::TimeoutTooShort`](lateen_core::hello::Incompatible::TimeoutTooShort).
    pub fn heartbeat_interval(mut self, interval: Option<Duration>) -> Self {
        self.heartbeat = interval;
        self
    }

    /// How long a connection may go without anything arriving from the
    /// client before the server stops reading from it, or `None` to wait
    /// forever. Defaults to [`DEFAULT_LIVENESS_TIMEOUT`].
    ///
    /// Without it, a client that vanishes without closing its connection, as
    /// a network partition or a host losing power leaves it, holds the
    /// connection open. Once it runs out, the server treats the client as
    /// having closed its side: it answers the requests it has read, then
    /// closes the connection.
    ///
    /// A client of this crate sends a heartbeat whenever it has sent nothing
    /// for its
    /// [heartbeat interval](crate::TcpTransportBuilder::heartbeat_interval),
    /// so make this longer than that interval plus a round trip. The server
    /// refuses a client whose interval this isn't longer than, with
    /// [`Incompatible::HeartbeatTooSlow`](lateen_core::hello::Incompatible::HeartbeatTooSlow).
    pub fn liveness_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.liveness = timeout;
        self
    }

    /// What the server says in its [hello](lateen_core::hello).
    fn hello(&self) -> Hello {
        Hello::of::<F>().with_liveness(self.heartbeat, self.liveness)
    }
}

// Byte streams carry only formats whose bodies are bytes.
impl<F: Format<Body = Vec<u8>>> Server<F> {
    /// Binds `addr` and serves connections on it, handling accept errors as
    /// the [`TcpListener`] implementation of [`Listener`] does.
    ///
    /// Spawns a task per connection and per in-flight request onto the
    /// current tokio runtime. Once shutdown is triggered, it stops accepting
    /// (serving, to tell them it is going away, the connections already
    /// waiting to be accepted) and completes when every connection has closed,
    /// no handler is still running, and the services have been shut down
    /// (see [Shutting down](Self#shutting-down)).
    ///
    /// Dropping the returned future stops accepting connections. The ones
    /// already accepted keep running in their tasks: without a
    /// [`shutdown`](Self::shutdown), dropping it triggers their shutdown;
    /// with one, they shut down when that is triggered.
    ///
    /// The server counts as serving, for its [`handle`](Self::handle), from
    /// when this is called, before the future is polled, until it and every
    /// connection it accepted have completed.
    pub fn serve(self, addr: impl ToSocketAddrs) -> impl Future<Output = io::Result<()>> {
        let serving = self.state.serving();
        async move {
            let listener = TcpListener::bind(addr).await?;
            self.listen(listener, serving).await
        }
    }

    /// Serves connections from `listener`. Spawns tasks, shuts down, counts
    /// as serving, and behaves when dropped, as [`serve`](Self::serve) does.
    ///
    /// An error from [`Listener::accept`] is returned at once, leaving the
    /// connections already accepted as dropping the future would.
    pub fn serve_listener<L: Listener>(self, listener: L) -> impl Future<Output = io::Result<()>> {
        let serving = self.state.serving();
        self.listen(listener, serving)
    }

    /// Serves connections from `listener`, counting as serving while
    /// `serving` is held.
    async fn listen<L: Listener>(self, mut listener: L, serving: ServingGuard) -> io::Result<()> {
        let Self {
            dispatchers,
            state,
            in_flight,
            admission_queue_bytes,
            heartbeat,
            liveness,
        } = self;
        let shutdown = state.shutdown.clone();
        // Without a `Shutdown` of the caller's, dropping this future is the
        // trigger.
        let (in_flight, _trigger_on_drop) = match in_flight {
            Some(in_flight) => (in_flight, None),
            None => (InFlight::Continue, Some(TriggerOnDrop(shutdown.clone()))),
        };
        let dispatchers = Arc::new(dispatchers);
        let mut connections = DetachOnDrop(JoinSet::new());
        let mut triggered = pin!(shutdown.triggered());

        let spawn = |connections: &mut JoinSet<()>, io: L::Io| {
            let dispatchers = Arc::clone(&dispatchers);
            // Until the connection closes, so the services aren't shut down
            // under it, even once this future is dropped and it is detached.
            let serving = state.serving();
            let connection = serve_spawning(
                io,
                dispatchers,
                shutdown.clone(),
                in_flight.clone(),
                admission_queue_bytes,
                heartbeat,
                liveness,
            );
            connections.spawn(async move {
                connection.await;
                drop(serving);
            });
        };
        loop {
            tokio::select! {
                biased;
                () = &mut triggered => break,
                // Reap connections whose clients have hung up.
                Some(_) = connections.0.join_next() => {}
                io = listener.accept() => spawn(&mut connections.0, io?),
            }
        }

        // Clients waiting to be accepted have connected and may have sent
        // calls already. Serving them tells them the server is going away;
        // closing the listener would reset them with their calls unanswered.
        for io in listener.accept_queued() {
            spawn(&mut connections.0, io);
        }
        while connections.0.join_next().await.is_some() {}
        drop(serving);
        state.finished().await;
        Ok(())
    }

    /// Serves a single connection on the current task, without spawning.
    ///
    /// Requests on the connection are handled concurrently, but all within
    /// the returned future, so they run on whichever thread polls it. A
    /// handler that blocks or computes for a long time holds up the other
    /// requests on the connection.
    ///
    /// Completes when the client closes the connection, reading from it
    /// fails, or nothing arrives for the
    /// [liveness timeout](Self::liveness_timeout), once the requests already
    /// received have been answered. Once
    /// shutdown is triggered, a client of this crate stops sending at once, so
    /// it completes when the calls already received are answered. Dropping it
    /// before it completes, with or without a [`shutdown`](Self::shutdown),
    /// cancels the
    /// handlers it is running and closes the connection, so their callers fail
    /// with
    /// [`TransportError::ConnectionClosed`].
    ///
    /// Fails, having read no request, if the client's
    /// [hello](lateen_core::hello) doesn't match the server's, or names a
    /// heartbeat interval or liveness timeout the server's settings don't
    /// fit, with [`TransportError::Incompatible`], or can't be read.
    ///
    /// It doesn't shut the services down: no one connection knows it is the
    /// last. Shut the server down through its [`handle`](Self::handle) for
    /// that, which waits for every `serve_connection` future to complete
    /// first. Each counts from when `serve_connection` is called, before it
    /// is polled, so one made but not yet spawned or polled is waited for
    /// too. The returned future borrows nothing from the server.
    ///
    /// For a TCP connection, set `TCP_NODELAY` on it first, as
    /// [`serve`](Self::serve) does.
    pub fn serve_connection<IO>(
        &self,
        io: IO,
    ) -> impl Future<Output = Result<(), TransportError>> + use<F, IO>
    where
        IO: AsyncRead + AsyncWrite,
    {
        let serving = self.state.serving();
        let shutdown = self.state.shutdown.clone();
        let in_flight = self.in_flight.clone().unwrap_or(InFlight::Continue);
        let dispatchers = self.dispatchers.clone();
        let hello = self.hello();
        let admission_queue_bytes = self.admission_queue_bytes;
        let heartbeat = self.heartbeat;
        let liveness = self.liveness;
        async move {
            let _serving = serving;
            let (reader, mut writer) = tokio::io::split(io);
            // Wrapped before the peer check, so a client that never says hello
            // is given up too.
            let mut reader = Silence::new(reader, liveness);
            let (req_tx, req_rx) = mpsc::unbounded_channel();
            let (resp_tx, mut resp_rx) = mpsc::unbounded_channel();
            let dispatchers = &dispatchers;
            let admit_request = move |frame| {
                let req_tx = req_tx.clone();
                async move {
                    let _ = req_tx.send(admit(dispatchers, frame).await);
                }
            };

            let connection = async {
                greet(&mut reader, &mut writer, &hello).await?;
                tokio::join!(
                    read_requests(
                        reader,
                        shutdown.triggered(),
                        admission_queue_bytes,
                        resp_tx.clone(),
                        admit_request,
                    ),
                    run_requests(req_rx, resp_tx),
                    write_responses(writer, &mut resp_rx, heartbeat),
                );
                Ok(())
            };
            // Once cancelled, dropping `connection` drops the handlers it was
            // running, so none is left to wait for.
            until_cancelled(connection, shutdown.triggered(), &in_flight)
                .await
                .unwrap_or(Ok(()))
        }
    }
}

/// Runs `connection` until it completes, or until `in_flight` cancels it
/// once `triggered` has completed. Then it is polled once more and dropped.
/// Returns its output if it completed.
async fn until_cancelled<T>(
    connection: impl Future<Output = T>,
    triggered: impl Future<Output = ()>,
    in_flight: &InFlight,
) -> Option<T> {
    if let InFlight::Continue = in_flight {
        return Some(connection.await);
    }
    let deadline = async move {
        triggered.await;
        in_flight.until_cancelled().await;
        // Tokio wakes a yielded task only once its I/O driver has run, so a
        // connection whose socket isn't ready yet, as one taken from the
        // accept queue isn't, can still finish its hello and say it is going
        // away. `Cancel` would otherwise end in the poll that saw the trigger.
        tokio::task::yield_now().await;
    };
    let mut connection = pin!(connection);
    tokio::select! {
        biased;
        done = &mut connection => return Some(done),
        () = deadline => {}
    }
    // Responses queued in the poll that reached the deadline, such as
    // `GoingAway` on `Cancel`, may have been queued after the writer
    // was polled. This poll writes those the writer takes without waiting.
    std::future::poll_fn(|cx| match connection.as_mut().poll(cx) {
        Poll::Ready(done) => Poll::Ready(Some(done)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}

/// Shuts a [`Server`] down, from [`Server::handle`]. Clones share the server.
///
/// A handle keeps the server's handlers alive until its services have been
/// shut down, so one held by a handler of its own server keeps that handler
/// if the server is dropped without shutting down. A handler that stops its
/// own server should hold its [`shutdown_token`](Self::shutdown_token)
/// instead, which keeps nothing alive.
///
/// See [`Shutdownable for ServerHandle`](#impl-Shutdownable-for-ServerHandle).
#[derive(Clone)]
pub struct ServerHandle(Arc<ServerState>);

impl ServerHandle {
    /// The server's own [`Shutdown`]: a [child](Shutdown::child) of the one
    /// it was given, if any. Triggering it starts shutting down this server
    /// alone, as [`shutdown`](Shutdownable::shutdown) does, without waiting.
    ///
    /// Await its [`triggered`](Shutdown::triggered) to stop accepting
    /// connections served with [`Server::serve_connection`], or give a
    /// [`child`](Shutdown::child) of it to a transport to stop that too as
    /// soon as the server starts shutting down.
    pub fn shutdown_token(&self) -> Shutdown {
        self.0.shutdown.clone()
    }

    /// Counts the server as serving until the guard is dropped, as a
    /// `serve_connection` future does. See [`ServingGuard`].
    ///
    /// ```rust,ignore
    /// let handle = server.handle();
    /// let token = handle.shutdown_token();
    /// let accepting = handle.serving();
    /// loop {
    ///     tokio::select! {
    ///         () = token.triggered() => break,
    ///         Ok((stream, _)) = listener.accept() => {
    ///             task::spawn_local(server.serve_connection(stream));
    ///         }
    ///     }
    /// }
    /// // Serve those still waiting to be accepted, then let the shutdown go on.
    /// drop(accepting);
    /// ```
    pub fn serving(&self) -> ServingGuard {
        self.0.serving()
    }
}

/// Starts shutting the server down, as the [`Shutdown`] given to
/// [`Server::shutdown`] being triggered does, but leaves that `Shutdown`
/// alone. Completes once every `serve`, `serve_listener` and
/// `serve_connection` future of the server, and every connection `serve`
/// and `serve_listener` accepted, has completed or been dropped, and then
/// each service has been shut down (see
/// [`ServiceDispatcher::shutdown`]). If none is running, it shuts the
/// services down at once.
///
/// The services are shut down once, by whichever of this and `serve` gets
/// there first; the other waits for it.
///
/// A handler must not await this, since it waits for that handler to
/// finish: call it and drop the future, or trigger the
/// [`shutdown_token`](ServerHandle::shutdown_token).
impl Shutdownable for ServerHandle {
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        self.0.shutdown.trigger();
        self.0.finished()
    }
}

/// What a [`Server`] shares with its handles.
struct ServerState {
    /// The server's own, a child of the one it was given.
    shutdown: Shutdown,
    /// How many `serve_listener` and `serve_connection` futures are running.
    serving: watch::Sender<usize>,
    /// Shuts every registered service down. Taken when it does, so the
    /// handlers aren't kept once they have shut down.
    services: Arc<Mutex<Option<ShutDownServices>>>,
    /// Waits for the shutdown, then for serving to end, then shuts the
    /// services down. Made once, by whoever first waits for it, and shared so
    /// the services are shut down once.
    finished: Mutex<Option<Shared<BoxFuture<'static, ()>>>>,
}

type ShutDownServices = Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

/// Shuts every one of `dispatchers` down.
fn services_of<F: Format>(dispatchers: &Dispatchers<F>) -> ShutDownServices {
    let dispatchers = dispatchers.clone();
    Arc::new(move || {
        let dispatchers = dispatchers.clone();
        Box::pin(async move { dispatchers.shutdown().await })
    })
}

impl ServerState {
    /// Counts a `serve_listener` or `serve_connection` future as running
    /// until the guard is dropped.
    fn serving(self: &Arc<Self>) -> ServingGuard {
        self.serving.send_modify(|n| *n += 1);
        ServingGuard(Arc::clone(self))
    }

    /// Completes once the shutdown has been triggered, nothing is serving
    /// and the services have been shut down.
    fn finished(&self) -> Shared<BoxFuture<'static, ()>> {
        lock(&self.finished)
            .get_or_insert_with(|| {
                let triggered = self.shutdown.triggered();
                let mut serving = self.serving.subscribe();
                let services = Arc::clone(&self.services);
                let finish: BoxFuture<'static, ()> = Box::pin(async move {
                    triggered.await;
                    // Errs only once the server and every handle are gone.
                    let _ = serving.wait_for(|&n| n == 0).await;
                    let shut_down = lock(&services).take();
                    if let Some(shut_down) = shut_down {
                        shut_down().await;
                    }
                });
                finish.shared()
            })
            .clone()
    }
}

/// Counts its server as serving until dropped, so the server's
/// [`shutdown`](Shutdownable::shutdown) waits for it before shutting the
/// services down. From [`ServerHandle::serving`].
///
/// The server's own futures hold one each, from when they are made. Hold
/// one where the server can't see the work, as in an accept loop around
/// [`Server::serve_connection`]: from before the loop starts until it has
/// made a future for each connection still waiting to be accepted. Without
/// it, a shutdown awaited in between finds nothing serving and shuts the
/// services down before those connections are served.
///
/// One taken once the services have started shutting down holds nothing up.
#[must_use = "it counts as serving only until dropped"]
pub struct ServingGuard(Arc<ServerState>);

impl Drop for ServingGuard {
    fn drop(&mut self) {
        self.0.serving.send_modify(|n| *n -= 1);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Nothing panics while these locks are held, so a poisoned one is still
    // consistent.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Triggers the shutdown when dropped.
struct TriggerOnDrop(Shutdown);

impl Drop for TriggerOnDrop {
    fn drop(&mut self) {
        self.0.trigger();
    }
}

/// Leaves the connections running when the server's future is dropped.
struct DetachOnDrop(JoinSet<()>);

impl Drop for DetachOnDrop {
    fn drop(&mut self) {
        self.0.detach_all();
    }
}

/// A source of connections for [`Server::serve_listener`].
///
/// The accept-error policy lives here: `accept` retries what it can recover
/// from, and an error it returns stops the server. Implement this, for
/// example as a wrapper around a [`TcpListener`], to log accept errors, use a
/// different policy, or accept from something other than TCP. One that
/// accepts TCP streams should set `TCP_NODELAY` on them, as the
/// [`TcpListener`] implementation does.
pub trait Listener {
    type Io: AsyncRead + AsyncWrite + Send + 'static;

    /// Must be cancel-safe: the server drops it unfinished whenever a
    /// connection closes or shutdown is triggered, and no connection may be
    /// lost when it does.
    fn accept(&mut self) -> impl Future<Output = io::Result<Self::Io>> + Send;

    /// Called once on shutdown. Returns the connections already waiting,
    /// without waiting for more, so they can be told the server is going away
    /// rather than being reset. The default returns none.
    fn accept_queued(self) -> Vec<Self::Io>
    where
        Self: Sized,
    {
        Vec::new()
    }
}

/// Turns off Nagle's algorithm on an accepted stream.
fn set_nodelay(stream: &TcpStream) {
    // Otherwise a response can be held back until the client ACKs the one
    // before. Failing only costs latency, so it is not worth refusing the
    // connection over.
    let _ = stream.set_nodelay(true);
}

/// Skips errors that concern only the incoming connection, backs off
/// (5 ms doubling to 1 s) while out of file descriptors, buffers or memory,
/// and returns any other error.
impl Listener for TcpListener {
    type Io = TcpStream;

    async fn accept(&mut self) -> io::Result<TcpStream> {
        let stream = accept_retrying(self).await?;
        set_nodelay(&stream);
        Ok(stream)
    }

    fn accept_queued(self) -> Vec<TcpStream> {
        // Tokio only tries `accept` once the reactor has seen the listener
        // become readable, so ask the socket directly instead.
        let Ok(listener) = self.into_std() else {
            return Vec::new();
        };
        let mut streams = Vec::new();
        loop {
            match listener.accept() {
                Ok((stream, _peer)) => {
                    let stream = stream
                        .set_nonblocking(true)
                        .and_then(|()| TcpStream::from_std(stream));
                    if let Ok(stream) = &stream {
                        set_nodelay(stream);
                    }
                    streams.extend(stream.ok());
                }
                Err(e) if classify_accept_error(&e) == AcceptError::Connection => {}
                // `WouldBlock` once the queue is empty.
                Err(_) => return streams,
            }
        }
    }
}

/// A single accept attempt with no error policy. Separate from [`Listener`]
/// so the policy in [`accept_retrying`] can be tested against scripted errors.
pub(crate) trait AcceptOnce {
    type Io;

    /// Must be cancel-safe, as [`Listener::accept`] must.
    fn accept_once(&mut self) -> impl Future<Output = io::Result<Self::Io>> + Send;
}

impl AcceptOnce for TcpListener {
    type Io = TcpStream;

    async fn accept_once(&mut self) -> io::Result<TcpStream> {
        TcpListener::accept(self)
            .await
            .map(|(stream, _peer)| stream)
    }
}

/// The policy documented on `impl Listener for TcpListener`. Cancel-safe if
/// `accept_once` is; the backoff starts over on each call.
pub(crate) async fn accept_retrying<A: AcceptOnce>(source: &mut A) -> io::Result<A::Io> {
    let mut backoff = MIN_ACCEPT_BACKOFF;
    loop {
        match source.accept_once().await {
            Ok(io) => return Ok(io),
            Err(e) => match classify_accept_error(&e) {
                AcceptError::Connection => {}
                AcceptError::Resources => {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_ACCEPT_BACKOFF);
                }
                AcceptError::Fatal => return Err(e),
            },
        }
    }
}

const MIN_ACCEPT_BACKOFF: Duration = Duration::from_millis(5);
const MAX_ACCEPT_BACKOFF: Duration = Duration::from_secs(1);

#[derive(Debug, PartialEq)]
enum AcceptError {
    /// Only the incoming connection failed: accept the next one.
    Connection,
    /// The process or system is out of something; it may free up.
    Resources,
    Fatal,
}

fn classify_accept_error(e: &io::Error) -> AcceptError {
    match e.kind() {
        ErrorKind::ConnectionAborted
        | ErrorKind::ConnectionReset
        | ErrorKind::ConnectionRefused
        | ErrorKind::Interrupted
        | ErrorKind::NetworkDown
        | ErrorKind::NetworkUnreachable
        | ErrorKind::HostUnreachable => return AcceptError::Connection,
        ErrorKind::OutOfMemory => return AcceptError::Resources,
        _ => {}
    }
    // Errors with no stable `ErrorKind` (TooManyOpenFiles is unstable).
    let Some(code) = e.raw_os_error() else {
        return AcceptError::Fatal;
    };
    #[cfg(unix)]
    {
        if matches!(code, libc::EMFILE | libc::ENFILE | libc::ENOBUFS) {
            return AcceptError::Resources;
        }
        // accept(2) on Linux passes on pending network errors of the new
        // connection, and says to treat them like EAGAIN.
        #[cfg(target_os = "linux")]
        if matches!(
            code,
            libc::EPROTO | libc::ENOPROTOOPT | libc::EHOSTDOWN | libc::ENONET | libc::EOPNOTSUPP
        ) {
            return AcceptError::Connection;
        }
    }
    #[cfg(windows)]
    {
        const WSAEMFILE: i32 = 10024;
        const WSAENOBUFS: i32 = 10055;
        if matches!(code, WSAEMFILE | WSAENOBUFS) {
            return AcceptError::Resources;
        }
    }
    AcceptError::Fatal
}

/// Serves one connection, spawning a task per admitted request so that
/// requests on one connection can run in parallel on a multithreaded runtime.
///
/// Completes once the requests it received have been answered, even if the
/// connection fails first. Once `in_flight` cancels them, it drops the
/// connection and cancels those tasks, completing once they have stopped. Dropping it
/// cancels them without waiting.
async fn serve_spawning<IO, F: Format<Body = Vec<u8>>>(
    io: IO,
    dispatchers: Arc<Dispatchers<F>>,
    shutdown: Shutdown,
    in_flight: InFlight,
    admission_queue_bytes: usize,
    heartbeat: Option<Duration>,
    liveness: Option<Duration>,
) where
    IO: AsyncRead + AsyncWrite + Send + 'static,
{
    let (reader, mut writer) = tokio::io::split(io);
    let mut reader = Silence::new(reader, liveness);
    let (resp_tx, mut resp_rx) = mpsc::unbounded_channel();
    // Never sent on: request tasks stop when it is dropped.
    let (cancel, cancelled) = watch::channel(());

    let spawn_request = {
        let resp_tx = resp_tx.clone();
        move |frame| {
            let dispatchers = Arc::clone(&dispatchers);
            // Held until the request stops, even with no reply to send.
            let resp_tx = resp_tx.clone();
            let mut cancelled = cancelled.clone();
            async move {
                let run = admit(&dispatchers, frame).await;
                tokio::spawn(async move {
                    tokio::select! {
                        response = run => send_response(&resp_tx, response),
                        _ = cancelled.changed() => {}
                    }
                });
            }
        }
    };

    let connection = async {
        // Nothing reports a refused client here: the client hears why from
        // the server's hello.
        let hello = Hello::of::<F>().with_liveness(heartbeat, liveness);
        if greet(&mut reader, &mut writer, &hello).await.is_err() {
            return;
        }
        tokio::join!(
            read_requests(
                reader,
                shutdown.triggered(),
                admission_queue_bytes,
                resp_tx,
                spawn_request,
            ),
            write_responses(writer, &mut resp_rx, heartbeat),
        );
    };
    if until_cancelled(connection, shutdown.triggered(), &in_flight)
        .await
        .is_none()
    {
        // Each request task holds a response sender until it stops, so the
        // channel closes once no handler is still running.
        drop(cancel);
        while resp_rx.recv().await.is_some() {}
    }
}

/// The default for [`Server::admission_queue_bytes`].
pub const DEFAULT_ADMISSION_QUEUE_BYTES: usize = 1024 * 1024;

/// The default for [`Server::heartbeat_interval`] and
/// [`TcpTransportBuilder::heartbeat_interval`](crate::TcpTransportBuilder::heartbeat_interval).
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

/// Fails a read with [`ErrorKind::TimedOut`] once nothing has arrived for
/// `timeout`, which only a read that brings bytes resets.
struct Silence<R> {
    reader: R,
    timeout: Option<(Duration, Pin<Box<Sleep>>)>,
}

impl<R> Silence<R> {
    fn new(reader: R, timeout: Option<Duration>) -> Self {
        let timeout = timeout.map(|timeout| (timeout, Box::pin(tokio::time::sleep(timeout))));
        Self { reader, timeout }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Silence<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let filled = buf.filled().len();
        // Read first, so bytes that waited while nobody was reading count
        // before the deadline does.
        let read = Pin::new(&mut this.reader).poll_read(cx, buf);
        let Some((timeout, deadline)) = &mut this.timeout else {
            return read;
        };
        match read {
            Poll::Ready(result) => {
                if buf.filled().len() > filled {
                    deadline
                        .as_mut()
                        .reset(tokio::time::Instant::now() + *timeout);
                }
                Poll::Ready(result)
            }
            Poll::Pending => deadline
                .as_mut()
                .poll(cx)
                .map(|()| Err(ErrorKind::TimedOut.into())),
        }
    }
}

type Waiting = HashMap<String, VecDeque<(RequestItem<Vec<u8>>, usize)>>;

/// Reads batches of requests until the connection closes or fails, passing
/// each request to `admit`, and completes once every request it read has been
/// admitted.
///
/// Requests to one service are admitted one at a time, in the order they
/// were sent. While one is being admitted, requests to other services are
/// still read and admitted, and later ones to the same service wait, until
/// `queue_bytes` of them are waiting. Each request counts as its share of its
/// batch's bytes. A batch is read whole, so its requests can take the waiting
/// bytes past `queue_bytes`.
///
/// A batch that does not decode is skipped, after a protocol error answers
/// each of its calls whose id could be read, so their callers don't hang.
///
/// Once `shutdown` completes, it sends [`ControlItem::GoingAway`] and refuses
/// every call it reads from then on. Fire-and-forget requests are still
/// admitted.
async fn read_requests<Admit: Future<Output = ()>>(
    reader: impl AsyncRead + Unpin,
    shutdown: impl Future,
    queue_bytes: usize,
    responses: UnboundedSender<Vec<u8>>,
    mut admit: impl FnMut(RequestItem<Vec<u8>>) -> Admit,
) {
    let shutting_down = AtomicBool::new(false);
    let mut read = pin!(async {
        // Keeps an unfinished read for the next poll, so `select!` loses none.
        let mut frames = pin!(stream::unfold(reader, |mut reader| async move {
            let raw = read_frame(&mut reader).await.ok()?;
            Some((raw, reader))
        }));
        // A service has an entry exactly while one of its requests is being
        // admitted.
        let mut waiting = Waiting::new();
        let mut waiting_bytes = 0;
        let mut admitting = FuturesUnordered::new();
        let mut start = |request: RequestItem<Vec<u8>>| {
            let service = request.service.clone();
            let admitted = admit(request);
            async move {
                admitted.await;
                service
            }
        };

        loop {
            tokio::select! {
                biased;
                Some(service) = admitting.next() => {
                    let service: String = service;
                    if let Some((request, len)) = next_waiting(&mut waiting, &service) {
                        waiting_bytes -= len;
                        admitting.push(start(request));
                    }
                }
                raw = frames.next(), if waiting_bytes < queue_bytes.max(1) => {
                    let Some(raw) = raw else { break };
                    if is_heartbeat(&raw) {
                        continue;
                    }
                    let raw_len = raw.len();
                    let batch = match Batch::<RequestItem<Vec<u8>>>::from_bytes(raw) {
                        Ok(batch) => batch,
                        Err(e) => {
                            for &call in e.calls() {
                                let refusal = WireResponse::ProtocolError(format!(
                                    "could not decode the request: {e}"
                                ));
                                send_response(&responses, encode_reply(call, refusal));
                            }
                            continue;
                        }
                    };
                    let len = raw_len.div_ceil(batch.items.len().max(1));
                    for request in batch.items {
                        match request.call {
                            Some(call) if shutting_down.load(Ordering::Relaxed) => {
                                let refusal = WireResponse::ShuttingDown;
                                send_response(&responses, encode_reply(call, refusal));
                            }
                            _ => match waiting.get_mut(&request.service) {
                                Some(queue) => {
                                    waiting_bytes += len;
                                    queue.push_back((request, len));
                                }
                                None => {
                                    waiting.insert(request.service.clone(), VecDeque::new());
                                    admitting.push(start(request));
                                }
                            },
                        }
                    }
                }
            }
        }
        while let Some(service) = admitting.next().await {
            if let Some((request, _)) = next_waiting(&mut waiting, &service) {
                admitting.push(start(request));
            }
        }
    });
    let announce = async {
        shutdown.await;
        shutting_down.store(true, Ordering::Relaxed);
        let going_away = Batch::of(OutputItem::<Vec<u8>>::Control(ControlItem::GoingAway));
        send_response(&responses, going_away.to_bytes().ok());
    };

    // A read cannot be cancelled without losing data, so it carries on after
    // `announce` is done. `announce` goes first, so a request read after the
    // trigger is refused even when it was waiting before the first poll.
    tokio::select! {
        biased;
        () = announce => read.await,
        () = &mut read => {}
    }
}

/// Takes the next request waiting for `service`, whose last one has just been
/// admitted, or forgets the service if none is.
fn next_waiting(waiting: &mut Waiting, service: &str) -> Option<(RequestItem<Vec<u8>>, usize)> {
    let next = waiting.get_mut(service)?.pop_front();
    if next.is_none() {
        waiting.remove(service);
    }
    next
}

/// Runs admitted requests as they arrive, polling every in-flight one within
/// this future, until `requests` closes and all of them are done.
async fn run_requests<F: Future<Output = Option<Vec<u8>>>>(
    mut requests: UnboundedReceiver<F>,
    responses: UnboundedSender<Vec<u8>>,
) {
    let mut in_flight = FuturesUnordered::new();
    loop {
        tokio::select! {
            biased;
            Some(response) = in_flight.next() => send_response(&responses, response),
            request = requests.recv() => match request {
                Some(run) => in_flight.push(run),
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

/// Writes encoded batches of outputs until every sender is gone, then shuts the
/// writer down, writing a heartbeat whenever none has come for `heartbeat`.
/// If writing fails, the rest are discarded, but it still returns only once
/// every sender is gone.
async fn write_responses(
    mut writer: impl AsyncWrite + Unpin,
    responses: &mut UnboundedReceiver<Vec<u8>>,
    heartbeat: Option<Duration>,
) {
    let beat = heartbeat.map(|interval| (interval, heartbeat_bytes()));
    let next = async |responses: &mut UnboundedReceiver<Vec<u8>>| match &beat {
        Some((interval, beat)) => tokio::time::timeout(*interval, responses.recv())
            .await
            .unwrap_or_else(|_| Some(beat.clone())),
        None => responses.recv().await,
    };
    'responses: while let Some(mut bytes) = next(responses).await {
        loop {
            if write_frame(&mut writer, &bytes).await.is_err() {
                break 'responses;
            }
            match responses.try_recv() {
                Ok(next) => bytes = next,
                Err(_) => break,
            }
        }
        // Nothing more is waiting, so flush: a buffering writer (a
        // `BufWriter`, or TLS) would otherwise hold the responses back.
        if writer.flush().await.is_err() {
            break;
        }
    }
    // Shut down after a failure too, so the client hears no more responses
    // are coming. The read side keeps the connection open, and the
    // `tokio::io::split` half `serve_connection` passes doesn't close its side
    // when dropped, so without this the client would wait forever on every
    // call it has made or will make.
    let _ = writer.shutdown().await;
    drop(writer);
    // Returns at once if every sender is gone. After a failure it waits for
    // them: a connection must not complete while the handlers holding them
    // are running.
    while responses.recv().await.is_some() {}
}

/// Admits one request, returning the future that runs it to its encoded
/// reply. That future yields `None` for a fire-and-forget request, whose
/// reply is dropped.
async fn admit<F: Format<Body = Vec<u8>>>(
    dispatchers: &Dispatchers<F>,
    request: RequestItem<Vec<u8>>,
) -> impl Future<Output = Option<Vec<u8>>> + Send + 'static {
    let RequestItem {
        call,
        service,
        method,
        body,
    } = request;
    let run = dispatchers.admit(&service, method, body).await;
    async move {
        let payload = run.await;
        encode_reply(call?, payload)
    }
}

/// Encodes a batch holding just the reply to `call`, replacing one over
/// [`DEFAULT_MAX_FRAME_SIZE`] with a protocol error: `write_frame` would refuse
/// it and stop the writer.
fn encode_reply(call: CallId, payload: WireResponse<Vec<u8>>) -> Option<Vec<u8>> {
    let encode = |payload| Batch::of(OutputItem::Reply(ReplyItem { call, payload })).to_bytes();
    let refusal = match encode(payload) {
        Ok(bytes) if bytes.len() <= DEFAULT_MAX_FRAME_SIZE => return Some(bytes),
        Ok(bytes) => format!(
            "response too large: {} bytes, limit {DEFAULT_MAX_FRAME_SIZE}",
            bytes.len()
        ),
        Err(e) => format!("could not send the response: {e}"),
    };
    encode(WireResponse::ProtocolError(refusal)).ok()
}

#[cfg(test)]
pub(crate) mod scripted;

#[cfg(test)]
mod admission_model;
#[cfg(test)]
mod differential_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::VecDeque,
        pin::Pin,
        task::{Context, Poll},
    };
    use tokio::time::Instant;

    /// Records what `write_responses` does to its writer. Writes are held in
    /// a buffer until flushed, like a `BufWriter`, and every write fails once
    /// `fail` is set.
    #[derive(Default)]
    struct Recorder {
        buffered: Vec<u8>,
        flushed: Vec<u8>,
        shut_down: bool,
        fail: bool,
    }

    impl AsyncWrite for Recorder {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            if this.fail {
                return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
            }
            this.buffered.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            this.flushed.append(&mut this.buffered);
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.get_mut().shut_down = true;
            Poll::Ready(Ok(()))
        }
    }

    /// Every response is flushed, even to a writer that buffers, and the
    /// writer is shut down once the responses end.
    #[tokio::test]
    async fn responses_are_flushed_then_the_writer_shut_down() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        tx.send(b"one".to_vec()).unwrap();
        tx.send(b"two".to_vec()).unwrap();
        drop(tx);

        let mut writer = Recorder::default();
        write_responses(&mut writer, &mut rx, None).await;

        let mut expected = Vec::new();
        for body in [&b"one"[..], b"two"] {
            write_frame(&mut expected, body).await.unwrap();
        }
        assert_eq!(writer.flushed, expected);
        assert!(writer.buffered.is_empty());
        assert!(writer.shut_down);
    }

    /// Runs `write_responses` while a sender is still open: it shuts the
    /// writer down at once, but keeps waiting for the sender to go.
    async fn write_until_shut_down(writer: &mut Recorder, frame: Vec<u8>) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        tx.send(frame).unwrap();
        let still_waiting = tokio::time::timeout(
            Duration::from_millis(50),
            write_responses(&mut *writer, &mut rx, None),
        )
        .await
        .is_err();
        assert!(still_waiting, "returned while a sender was open");
        assert!(writer.shut_down);
        drop(tx);
    }

    /// What `write_responses` flushes in `window`, with `send` sending its
    /// responses meanwhile.
    async fn written_within(
        window: Duration,
        send: impl AsyncFnOnce(&UnboundedSender<Vec<u8>>),
    ) -> Vec<u8> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut writer = Recorder::default();
        let write = tokio::time::timeout(
            window,
            write_responses(&mut writer, &mut rx, Some(Duration::from_secs(10))),
        );
        // `tx` is held throughout, so only the window ends the writing.
        let (timed_out, ()) = tokio::join!(write, send(&tx));
        assert!(timed_out.is_err());
        writer.flushed
    }

    /// A heartbeat goes out each time nothing else has for the interval.
    #[tokio::test(start_paused = true)]
    async fn quiet_connections_get_heartbeats() {
        let beat = Batch::of(OutputItem::<Vec<u8>>::Control(ControlItem::Heartbeat))
            .to_bytes()
            .unwrap();
        let mut beats = Vec::new();
        write_frame(&mut beats, &beat).await.unwrap();

        let quiet = written_within(Duration::from_secs(25), async |_| {}).await;
        assert_eq!(quiet, [&beats[..], &beats].concat());

        let busy = written_within(Duration::from_secs(24), async |tx| {
            tokio::time::sleep(Duration::from_secs(5)).await;
            tx.send(b"reply".to_vec()).unwrap();
        })
        .await;
        let mut expected = Vec::new();
        write_frame(&mut expected, b"reply").await.unwrap();
        expected.extend_from_slice(&beats);
        assert_eq!(busy, expected);
    }

    /// Each read that brings bytes restarts the timeout, and once nothing has
    /// arrived for it, reading fails with `TimedOut`.
    #[tokio::test(start_paused = true)]
    async fn a_silent_reader_times_out() {
        use tokio::io::AsyncReadExt;

        let timeout = Duration::from_secs(30);
        let (mut client, server) = tokio::io::duplex(64);
        let mut reader = Silence::new(server, Some(timeout));
        let mut byte = [0];
        for _ in 0..3 {
            let send = async {
                tokio::time::sleep(timeout * 2 / 3).await;
                client.write_all(b"x").await.unwrap();
            };
            let (read, ()) = tokio::join!(reader.read_exact(&mut byte), send);
            read.unwrap();
        }
        let heard = Instant::now();
        let err = reader.read_exact(&mut byte).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert_eq!(heard.elapsed(), timeout);
    }

    /// A response that cannot be written still shuts the writer down, so the
    /// client hears that no more responses are coming.
    #[tokio::test]
    async fn failed_write_shuts_the_writer_down() {
        let mut writer = Recorder {
            fail: true,
            ..Recorder::default()
        };
        write_until_shut_down(&mut writer, b"lost".to_vec()).await;
    }

    /// A frame over the limit is a write failure too. `encode_reply`
    /// replaces oversized responses, so this is only a backstop.
    #[tokio::test]
    async fn oversized_response_shuts_the_writer_down() {
        let mut writer = Recorder::default();
        let frame = vec![0; crate::framing::DEFAULT_MAX_FRAME_SIZE + 1];
        write_until_shut_down(&mut writer, frame).await;
        assert!(writer.flushed.is_empty() && writer.buffered.is_empty());
    }

    #[test]
    fn classifies_accept_errors() {
        let classify = |e: io::Error| classify_accept_error(&e);
        assert_eq!(
            classify(ErrorKind::ConnectionReset.into()),
            AcceptError::Connection
        );
        assert_eq!(
            classify(ErrorKind::OutOfMemory.into()),
            AcceptError::Resources
        );
        assert_eq!(classify(ErrorKind::InvalidInput.into()), AcceptError::Fatal);
        assert_eq!(classify(io::Error::other("custom")), AcceptError::Fatal);

        #[cfg(unix)]
        let emfile = libc::EMFILE;
        #[cfg(windows)]
        let emfile = 10024;
        assert_eq!(
            classify(io::Error::from_raw_os_error(emfile)),
            AcceptError::Resources
        );

        #[cfg(target_os = "linux")]
        assert_eq!(
            classify(io::Error::from_raw_os_error(libc::EPROTO)),
            AcceptError::Connection
        );
    }

    /// Replays scripted accept results, recording when each attempt was made.
    struct Scripted {
        results: VecDeque<io::Result<u32>>,
        attempts: Vec<Instant>,
    }

    impl Scripted {
        fn new(results: impl IntoIterator<Item = io::Result<u32>>) -> Self {
            Self {
                results: results.into_iter().collect(),
                attempts: Vec::new(),
            }
        }

        /// The time between each attempt and the one before it.
        fn gaps(&self) -> Vec<Duration> {
            self.attempts.windows(2).map(|w| w[1] - w[0]).collect()
        }
    }

    impl AcceptOnce for Scripted {
        type Io = u32;

        async fn accept_once(&mut self) -> io::Result<u32> {
            self.attempts.push(Instant::now());
            self.results
                .pop_front()
                .expect("accepted past the end of the script")
        }
    }

    fn ms(ms: u64) -> Duration {
        Duration::from_millis(ms)
    }

    #[tokio::test(start_paused = true)]
    async fn accept_skips_connection_errors_without_waiting() {
        let mut source = Scripted::new([
            Err(ErrorKind::ConnectionReset.into()),
            Err(ErrorKind::Interrupted.into()),
            Ok(7),
        ]);
        assert_eq!(accept_retrying(&mut source).await.unwrap(), 7);
        assert_eq!(source.gaps(), [Duration::ZERO; 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn accept_backs_off_on_resource_errors_doubling_to_a_cap() {
        let out_of_memory = || Err(ErrorKind::OutOfMemory.into());
        let mut source = Scripted::new((0..10).map(|_| out_of_memory()).chain([Ok(7)]));
        assert_eq!(accept_retrying(&mut source).await.unwrap(), 7);
        assert_eq!(
            source.gaps(),
            [5, 10, 20, 40, 80, 160, 320, 640, 1000, 1000].map(ms)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn accept_backoff_starts_over_on_each_call() {
        let out_of_memory = || Err(ErrorKind::OutOfMemory.into());
        let mut source = Scripted::new([
            out_of_memory(),
            out_of_memory(),
            Ok(1),
            out_of_memory(),
            Ok(2),
        ]);
        assert_eq!(accept_retrying(&mut source).await.unwrap(), 1);
        assert_eq!(accept_retrying(&mut source).await.unwrap(), 2);
        assert_eq!(source.gaps(), [ms(5), ms(10), ms(0), ms(5)]);
    }

    #[tokio::test(start_paused = true)]
    async fn accept_returns_fatal_errors() {
        let mut source = Scripted::new([
            Err(ErrorKind::ConnectionReset.into()),
            Err(ErrorKind::InvalidInput.into()),
            Ok(7),
        ]);
        let err = accept_retrying(&mut source).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert_eq!(
            source.results.len(),
            1,
            "kept accepting after a fatal error"
        );
    }

    /// Over a script of retryable errors split into calls, each ended by a
    /// success or a fatal error: the k-th resource error of a call is
    /// followed by a sleep of 5 ms × 2^k capped at 1 s, connection errors
    /// are retried at once, and each call returns its own ending.
    #[tokio::test(start_paused = true)]
    #[hegel::test]
    async fn accept_backoff_follows_the_schedule(tc: hegel::TestCase) {
        use hegel::generators as gs;

        #[cfg(unix)]
        let emfile = libc::EMFILE;
        #[cfg(windows)]
        let emfile = 10024;
        let connection = [
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
            ErrorKind::Interrupted,
            ErrorKind::NetworkDown,
        ];
        let fatal = [
            ErrorKind::InvalidInput,
            ErrorKind::PermissionDenied,
            ErrorKind::AddrInUse,
        ];

        let mut script = Vec::new();
        // The wait expected after each scripted result.
        let mut waits = Vec::new();
        let mut endings = Vec::new();
        for id in 0..tc.draw(gs::integers::<u32>().min_value(1).max_value(4)) {
            let mut k = 0;
            // Mostly resource errors, so calls often reach the cap.
            for resources in tc.draw(gs::vecs(gs::weighted_booleans(0.75)).max_size(16)) {
                if resources {
                    script.push(Err(if tc.draw(gs::booleans()) {
                        ErrorKind::OutOfMemory.into()
                    } else {
                        io::Error::from_raw_os_error(emfile)
                    }));
                    waits.push((ms(5) * 2u32.pow(k)).min(ms(1000)));
                    k += 1;
                } else {
                    script.push(Err(tc.draw(gs::sampled_from(&connection)).into()));
                    // Pins a deliberate choice: a connection error between
                    // resource errors leaves `k` alone, since it says nothing
                    // about whether the shortage has cleared.
                    waits.push(Duration::ZERO);
                }
            }
            let ending = if tc.draw(gs::booleans()) {
                Ok(id)
            } else {
                Err(tc.draw(gs::sampled_from(&fatal)))
            };
            script.push(ending.map_err(io::Error::from));
            waits.push(Duration::ZERO);
            endings.push(ending);
        }
        waits.pop();

        let mut source = Scripted::new(script);
        let mut returned = Vec::new();
        for _ in 0..endings.len() {
            returned.push(accept_retrying(&mut source).await.map_err(|e| e.kind()));
        }
        assert_eq!(returned, endings);
        assert!(source.results.is_empty());
        assert_eq!(source.gaps(), waits);
    }

    /// Serves one connection that cancels at once on shutdown, by
    /// `serve_spawning` or by `serve_connection`. The client sends `batches`
    /// empty batches and does not close. Returns whether it heard
    /// `GoingAway` before the connection closed.
    async fn hears_going_away_on_cancel(spawning: bool, batches: usize) -> bool {
        use crate::{
            framing::{read_hello, write_hello},
            test_format::Bytes,
        };

        let (mut peer, io) = tokio::io::duplex(1 << 16);
        let shutdown = Shutdown::new();
        let serving = async {
            if spawning {
                let dispatchers = Arc::new(Dispatchers::<Bytes>::new());
                let queue = DEFAULT_ADMISSION_QUEUE_BYTES;
                let cancel = InFlight::Cancel;
                serve_spawning(io, dispatchers, shutdown.clone(), cancel, queue, None, None).await;
            } else {
                Server::<Bytes>::new()
                    .shutdown(shutdown.clone(), InFlight::Cancel)
                    .serve_connection(io)
                    .await
                    .unwrap();
            }
        };
        let client = async {
            write_hello(&mut peer, &Hello::of::<Bytes>()).await.unwrap();
            read_hello(&mut peer, &Hello::of::<Bytes>()).await.unwrap();
            let empty = Batch::<RequestItem<Vec<u8>>> {
                origin: None,
                committed: None,
                items: Vec::new(),
            };
            for _ in 0..batches {
                write_frame(&mut peer, &empty.to_bytes().unwrap())
                    .await
                    .unwrap();
            }
            // Time stands still until the server has read them.
            tokio::time::sleep(ms(1)).await;
            shutdown.trigger();
            let going_away = Batch::of(OutputItem::<Vec<u8>>::Control(ControlItem::GoingAway));
            let going_away = going_away.to_bytes().unwrap();
            let mut heard = false;
            while let Ok(frame) = read_frame(&mut peer).await {
                heard |= frame == going_away;
            }
            heard
        };
        tokio::join!(serving, client).1
    }

    /// Even cancelling at once, the server tells a client it is going away
    /// before its connection is dropped.
    #[tokio::test(start_paused = true)]
    async fn cancel_still_sends_going_away() {
        // Each batch read shifts which future `join!` polls first, and with
        // it, whether the writer runs before the deadline.
        for batches in 0..6 {
            for spawning in [false, true] {
                assert!(
                    hears_going_away_on_cancel(spawning, batches).await,
                    "no GoingAway with spawning: {spawning}, batches: {batches}"
                );
            }
        }
    }
}
