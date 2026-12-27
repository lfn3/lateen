use crate::{
    framing::{
        DEFAULT_MAX_FRAME_SIZE, encode_len_prefix, greet, read_frame, read_hello, write_frame,
        write_hello,
    },
    server::DEFAULT_HEARTBEAT_INTERVAL,
};
use futures_util::future::Either;
use lateen_core::{
    Format, InFlight, Shutdown, Shutdownable, WireResponse,
    error::{SourceError, TransportError},
    frame::{Batch, OutputItem, RequestItem, heartbeat_bytes},
    hello::Hello,
    mux::MultiplexedTransport,
    transport::{Body, EncodedTransport, RpcSink, RpcSource},
};
use std::{
    fmt,
    marker::PhantomData,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufWriter},
    net::{TcpStream, ToSocketAddrs, tcp::OwnedReadHalf},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
};

/// A [`Transport`](lateen_core::Transport) over one TCP connection, carrying
/// messages in format `F`: `TcpTransport::<Postcard>::connect(addr)`.
///
/// Clones share the connection.
pub struct TcpTransport<F: Format<Body = Vec<u8>>>(MultiplexedTransport<TcpSink<F>>);

/// The default for [`TcpTransportBuilder::send_queue_bytes`].
pub const DEFAULT_SEND_QUEUE_BYTES: usize = 1024 * 1024;

/// The default for [`TcpTransportBuilder::liveness_timeout`] and
/// [`Server::liveness_timeout`](crate::Server::liveness_timeout): three
/// [`DEFAULT_HEARTBEAT_INTERVAL`]s.
pub const DEFAULT_LIVENESS_TIMEOUT: Duration = Duration::from_secs(30);

/// How many bytes of queued frames the driver gathers into one write.
const WRITE_BUFFER_BYTES: usize = 64 * 1024;

/// Sends length-prefixed frames over a TCP write half, through the
/// connection's driver (see [`TcpTransport::from_stream`]).
///
/// `send` returns once its frame is queued, waiting while the queue is full,
/// and the driver writes the frames queued together in as few writes as it
/// can. [`flush`](RpcSink::flush) waits until the frames queued before it are
/// written. Once [closed](RpcSink::close), it refuses further sends with
/// [`TransportError::ConnectionClosed`].
pub struct TcpSink<F> {
    write_tx: mpsc::UnboundedSender<Write>,
    /// The queue's free space, one permit per byte.
    room: Arc<Semaphore>,
    capacity: u32,
    /// Set by `close`.
    closed: AtomicBool,
    /// See [`SinkQueue::wrote_all`].
    wrote_all: watch::Receiver<bool>,
    format: PhantomData<fn() -> F>,
}

/// The driver's side of a [`TcpSink`].
struct SinkQueue {
    writes: mpsc::UnboundedReceiver<Write>,
    /// Set once the sink has closed, every frame is written and the stream
    /// is shut down; dropped unset if the driver stops short of that.
    wrote_all: watch::Sender<bool>,
}

enum Write {
    /// A framed request, holding its room in the queue until it is taken.
    Frame(Vec<u8>, OwnedSemaphorePermit),
    /// Answered once every frame queued before it is written.
    Flush(oneshot::Sender<()>),
    /// Closes the write half after the frames queued before it.
    Close,
}

impl<F> TcpSink<F> {
    fn new(queue_bytes: usize) -> (Self, SinkQueue) {
        let (write_tx, writes) = mpsc::unbounded_channel();
        let (wrote_all, wrote_all_rx) = watch::channel(false);
        // Permits are taken a u32 at a time, and an empty queue must still
        // have room for a frame.
        let capacity = u32::try_from(queue_bytes).unwrap_or(u32::MAX).max(1);
        let sink = Self {
            write_tx,
            room: Arc::new(Semaphore::new(capacity as usize)),
            capacity,
            closed: AtomicBool::new(false),
            wrote_all: wrote_all_rx,
            format: PhantomData,
        };
        (sink, SinkQueue { writes, wrote_all })
    }

    fn refuse_if_closed(&self) -> Result<(), TransportError> {
        if self.closed.load(Ordering::Acquire) {
            Err(TransportError::ConnectionClosed)
        } else {
            Ok(())
        }
    }
}

/// Reads length-prefixed frames from a TCP read half, after the server's
/// [hello](lateen_core::hello).
pub struct TcpSource<F, R = OwnedReadHalf> {
    read_half: R,
    /// This client's hello, to check the server's against, and whom to tell
    /// once it has been, if it is still to be.
    greeted: Option<(Hello, oneshot::Sender<()>)>,
    format: PhantomData<fn() -> F>,
}

impl<F: Format<Body = Vec<u8>>> RpcSink for TcpSink<F> {
    type Format = F;

    async fn send(&self, batch: Batch<RequestItem<Vec<u8>>>) -> Result<(), TransportError> {
        self.refuse_if_closed()?;
        let encoded = batch
            .to_bytes()
            .map_err(|e| TransportError::Serialization(Box::new(e)))?;
        let prefix = encode_len_prefix(encoded.len(), DEFAULT_MAX_FRAME_SIZE)?;
        let mut framed = Vec::with_capacity(4 + encoded.len());
        framed.extend_from_slice(&prefix);
        framed.extend_from_slice(&encoded);
        // A frame bigger than the whole queue waits for it to empty.
        let size = u32::try_from(framed.len())
            .unwrap_or(u32::MAX)
            .min(self.capacity);
        let room = Arc::clone(&self.room)
            .acquire_many_owned(size)
            .await
            .map_err(|_| TransportError::SendError)?;
        // Again, as the close may have come while this waited. A send that
        // races the close past this check is still written: see
        // `write_queued`.
        self.refuse_if_closed()?;
        self.write_tx
            .send(Write::Frame(framed, room))
            .map_err(|_| TransportError::SendError)
    }

    async fn flush(&self) -> Result<(), TransportError> {
        let (flushed_tx, flushed) = oneshot::channel();
        if self.write_tx.send(Write::Flush(flushed_tx)).is_ok() && flushed.await.is_ok() {
            return Ok(());
        }
        // Unanswered because the sink has closed, or the driver stopped. The
        // driver may still be writing what came before the close: whether it
        // got everything out says whether this flush lost anything.
        match self.wrote_all.clone().wait_for(|&all| all).await {
            Ok(_) => Ok(()),
            Err(_) => Err(TransportError::ConnectionClosed),
        }
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.write_tx.send(Write::Close);
    }
}

impl<F, R> RpcSource for TcpSource<F, R>
where
    F: Format<Body = Vec<u8>>,
    R: AsyncRead + Unpin + Send + 'static,
{
    type Format = F;

    async fn recv(&mut self) -> Result<Batch<OutputItem<Vec<u8>>>, SourceError> {
        if let Some((ours, greeted)) = self.greeted.take() {
            read_hello(&mut self.read_half, &ours)
                .await
                .map_err(|e| match e {
                    TransportError::Incompatible(why) => SourceError::Incompatible(why),
                    TransportError::ConnectionClosed => SourceError::Closed,
                    e => SourceError::Failed(Box::new(e)),
                })?;
            let _ = greeted.send(());
        }
        decode_outputs(read_frame(&mut self.read_half).await?)
    }
}

/// Fails with [`SourceError::Unresponsive`] once `source` has delivered
/// nothing for `timeout`.
struct Liveness<S> {
    source: S,
    timeout: Option<Duration>,
}

impl<S: RpcSource> RpcSource for Liveness<S> {
    type Format = S::Format;

    async fn recv(&mut self) -> Result<Batch<OutputItem<Body<S::Format>>>, SourceError> {
        let Some(timeout) = self.timeout else {
            return self.source.recv().await;
        };
        // Dropping a recv part-way loses data, which no longer matters: the
        // connection is given up.
        tokio::time::timeout(timeout, self.source.recv())
            .await
            .unwrap_or(Err(SourceError::Unresponsive))
    }
}

pub(crate) fn decode_outputs(bytes: Vec<u8>) -> Result<Batch<OutputItem<Vec<u8>>>, SourceError> {
    Batch::<OutputItem<Vec<u8>>>::from_bytes(bytes).map_err(|e| {
        if e.calls().is_empty() {
            SourceError::Failed(Box::new(e))
        } else {
            SourceError::UndecodableResponse {
                calls: e.calls().to_vec(),
                source: Box::new(e),
            }
        }
    })
}

impl<F: Format<Body = Vec<u8>>> TcpTransport<F> {
    /// Settings for a connection other than the defaults.
    pub fn builder() -> TcpTransportBuilder<F> {
        TcpTransportBuilder::default()
    }

    /// Connects to `addr`, checks that the server can talk to this client,
    /// and spawns the connection's driver onto the current tokio runtime. See
    /// [`from_stream`](Self::from_stream) to run the driver yourself.
    ///
    /// Fails with [`TransportError::Incompatible`] if the server uses another
    /// format, or the same one in another byte order, or if either side's
    /// liveness timeout isn't longer than the other's heartbeat interval (see
    /// [`hello`](lateen_core::hello)), and with [`TransportError::Unresponsive`]
    /// if it says nothing for the
    /// [liveness timeout](TcpTransportBuilder::liveness_timeout).
    pub async fn connect(addr: impl ToSocketAddrs) -> Result<Self, TransportError> {
        Self::builder().connect(addr).await
    }

    /// Wraps a connected stream, returning the transport and the future that
    /// drives the connection, without spawning anything.
    ///
    /// The driver writes requests and reads responses, so calls only make
    /// progress while it is being polled. It completes when the connection
    /// closes or fails, or once nothing has arrived for the
    /// [liveness timeout](TcpTransportBuilder::liveness_timeout); dropping
    /// every clone of the transport, or the server shutting down, closes the
    /// sending side, after which the server closes the connection. As with
    /// [`MultiplexedTransport::with_driver`], calls fail once the driver has
    /// completed or been dropped.
    ///
    /// The driver starts with the [peer check](lateen_core::hello) that
    /// [`connect`](Self::connect) makes, and sends requests only once it
    /// passes. If it fails, the calls waiting fail with its error, such as
    /// [`TransportError::Incompatible`], and later calls with
    /// [`TransportError::ConnectionClosed`].
    ///
    /// Set `TCP_NODELAY` on the stream first, as [`connect`](Self::connect)
    /// does.
    pub fn from_stream(stream: TcpStream) -> (Self, impl Future<Output = ()>) {
        Self::builder().from_stream(stream)
    }

    /// The session in the [`CallId`](lateen_core::CallId) of every call this
    /// transport makes.
    pub fn session(&self) -> u64 {
        self.0.session()
    }
}

/// Closes this client's connection as the [`Shutdown`] given to
/// [`TcpTransportBuilder::shutdown`] being triggered does, but leaves that
/// `Shutdown`, and the server, alone. Completes once the driver has.
///
/// The driver does the work, so this completes only while the driver is
/// polled, as it always is after [`connect`](TcpTransport::connect).
impl<F: Format<Body = Vec<u8>>> Shutdownable for TcpTransport<F> {
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        self.0.shutdown()
    }
}

impl<F: Format<Body = Vec<u8>>> Clone for TcpTransport<F> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<F: Format<Body = Vec<u8>>> EncodedTransport for TcpTransport<F> {
    type Format = F;

    fn call_encoded(
        &self,
        service: &str,
        method: u32,
        body: Vec<u8>,
    ) -> impl Future<Output = Result<WireResponse<Vec<u8>>, TransportError>> + Send {
        self.0.call_encoded(service, method, body)
    }

    fn fire_and_forget_encoded(
        &self,
        service: &str,
        method: u32,
        body: Vec<u8>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send {
        self.0.fire_and_forget_encoded(service, method, body)
    }

    fn flush_encoded(&self) -> impl Future<Output = Result<(), TransportError>> + Send {
        self.0.flush_encoded()
    }
}

/// Builds a [`TcpTransport`], from [`TcpTransport::builder`].
pub struct TcpTransportBuilder<F> {
    send_queue_bytes: usize,
    heartbeat_interval: Option<Duration>,
    liveness_timeout: Option<Duration>,
    shutdown: Option<(Shutdown, InFlight)>,
    format: PhantomData<fn() -> F>,
}

impl<F> Clone for TcpTransportBuilder<F> {
    fn clone(&self) -> Self {
        Self {
            send_queue_bytes: self.send_queue_bytes,
            heartbeat_interval: self.heartbeat_interval,
            liveness_timeout: self.liveness_timeout,
            shutdown: self.shutdown.clone(),
            format: PhantomData,
        }
    }
}

impl<F> fmt::Debug for TcpTransportBuilder<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TcpTransportBuilder")
            .field("send_queue_bytes", &self.send_queue_bytes)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("liveness_timeout", &self.liveness_timeout)
            .field("shutdown", &self.shutdown)
            .finish()
    }
}

impl<F> Default for TcpTransportBuilder<F> {
    fn default() -> Self {
        Self {
            send_queue_bytes: DEFAULT_SEND_QUEUE_BYTES,
            heartbeat_interval: Some(DEFAULT_HEARTBEAT_INTERVAL),
            liveness_timeout: Some(DEFAULT_LIVENESS_TIMEOUT),
            shutdown: None,
            format: PhantomData,
        }
    }
}

impl<F: Format<Body = Vec<u8>>> TcpTransportBuilder<F> {
    /// How many bytes of requests may wait to be written before sending them
    /// waits for room. Defaults to [`DEFAULT_SEND_QUEUE_BYTES`]. A request
    /// bigger than this is still sent, once the queue is empty, so with `0`
    /// each request waits for the one before it to be taken for writing.
    pub fn send_queue_bytes(mut self, bytes: usize) -> Self {
        self.send_queue_bytes = bytes;
        self
    }

    /// How long the connection may go without the client sending anything
    /// before it sends a heartbeat, or `None` to send none. Defaults to
    /// [`DEFAULT_HEARTBEAT_INTERVAL`].
    ///
    /// Heartbeats let the server tell a quiet client from a dead one: it stops
    /// reading from a connection once nothing has arrived for its
    /// [liveness timeout](crate::Server::liveness_timeout), which must be
    /// longer than this: a server whose timeout isn't refuses the connection,
    /// with [`Incompatible::TimeoutTooShort`](lateen_core::hello::Incompatible::TimeoutTooShort).
    pub fn heartbeat_interval(mut self, interval: Option<Duration>) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    /// How long the connection may go without anything arriving before it is
    /// given up as dead, or `None` to wait forever. Defaults to
    /// [`DEFAULT_LIVENESS_TIMEOUT`].
    ///
    /// Without it, nothing notices a server that vanishes without closing the
    /// connection, as a network partition or a host losing power makes it.
    /// Once it runs out, the calls waiting fail with
    /// [`TransportError::Unresponsive`], and later calls with
    /// [`TransportError::ConnectionClosed`].
    ///
    /// The server sends a heartbeat whenever it has sent nothing for its
    /// [heartbeat interval](crate::Server::heartbeat_interval), so make this
    /// longer than that interval plus a round trip, and than the time the
    /// largest reply takes to arrive. Connecting fails with
    /// [`Incompatible::HeartbeatTooSlow`](lateen_core::hello::Incompatible::HeartbeatTooSlow)
    /// if it isn't longer than the interval. It also bounds the wait for the
    /// server's [hello](lateen_core::hello). With a timeout, the driver needs a
    /// tokio runtime with its timer enabled.
    pub fn liveness_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.liveness_timeout = timeout;
        self
    }

    /// Shuts the connection down when `shutdown` is triggered, whoever still
    /// holds the transport, settling the calls waiting for replies as
    /// `in_flight` says. Give the same `Shutdown` to a [`Server`](crate::Server)
    /// and its clients to stop them together.
    ///
    /// Once it is triggered, later calls and fire-and-forget requests fail
    /// with [`TransportError::ShuttingDown`] without being sent, and the
    /// client closes its sending side once the requests already queued are
    /// written. With [`InFlight::Continue`], the calls waiting get their
    /// replies: the server answers every request it read, then closes the
    /// connection. [`InFlight::Cancel`] drops the connection at once, failing
    /// them with [`TransportError::ConnectionClosed`], along with requests
    /// not yet written, and [`InFlight::Grace`] waits until its deadline
    /// first. See
    /// [`MultiplexedTransport::with_shutdown`](lateen_core::mux::MultiplexedTransport::with_shutdown).
    ///
    /// The transport listens to a [child](Shutdown::child) of `shutdown`, so
    /// shutting it down through [`Shutdownable`] leaves `shutdown`, and the
    /// server, alone. Without this, `Shutdownable` shuts it down with
    /// [`InFlight::Continue`].
    pub fn shutdown(mut self, shutdown: Shutdown, in_flight: InFlight) -> Self {
        self.shutdown = Some((shutdown, in_flight));
        self
    }

    /// As [`TcpTransport::connect`], with these settings.
    pub async fn connect(
        self,
        addr: impl ToSocketAddrs,
    ) -> Result<TcpTransport<F>, TransportError> {
        let stream = TcpStream::connect(addr).await?;
        // Send each request as soon as it is made, rather than holding it
        // back until the server ACKs the one before.
        stream.set_nodelay(true)?;
        let (read_half, write_half) = stream.into_split();
        let (transport, driver) = self.greet(read_half, write_half).await?;
        tokio::spawn(driver);
        Ok(transport)
    }

    /// As [`TcpTransport::from_stream`], with these settings.
    pub fn from_stream(self, stream: TcpStream) -> (TcpTransport<F>, impl Future<Output = ()>) {
        let (read_half, write_half) = stream.into_split();
        self.with_parts(read_half, write_half, false)
    }

    /// What this client says in its [hello](lateen_core::hello).
    fn hello(&self) -> Hello {
        Hello::of::<F>().with_liveness(self.heartbeat_interval, self.liveness_timeout)
    }

    /// Makes the peer check on a connection's halves, then wraps them as
    /// [`from_stream`](Self::from_stream) does.
    // This and `with_parts` are the seams for streams other than tokio's,
    // such as turmoil's simulated ones in tests.
    pub(crate) async fn greet<R, W>(
        self,
        mut read_half: R,
        mut write_half: W,
    ) -> Result<(TcpTransport<F>, impl Future<Output = ()>), TransportError>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin,
    {
        let hello = self.hello();
        let greeting = greet(&mut read_half, &mut write_half, &hello);
        match self.liveness_timeout {
            Some(timeout) => tokio::time::timeout(timeout, greeting)
                .await
                .unwrap_or(Err(TransportError::Unresponsive))?,
            None => greeting.await?,
        }
        Ok(self.with_parts(read_half, write_half, true))
    }

    /// As [`from_stream`](Self::from_stream), reading responses from
    /// `read_half` and writing requests to `write_half`, after the peer check
    /// unless `greeted`.
    pub(crate) fn with_parts<R, W>(
        self,
        read_half: R,
        mut write_half: W,
        greeted: bool,
    ) -> (TcpTransport<F>, impl Future<Output = ()>)
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin,
    {
        let (greeted_tx, greeted_rx) = oneshot::channel();
        let hello = self.hello();
        let source = TcpSource {
            read_half,
            greeted: (!greeted).then(|| (hello.clone(), greeted_tx)),
            format: PhantomData,
        };
        let (sink, queue) = TcpSink::new(self.send_queue_bytes);
        let source = Liveness {
            source,
            timeout: self.liveness_timeout,
        };
        let (transport, read) = match self.shutdown {
            None => {
                let (transport, read) = MultiplexedTransport::with_driver(sink, source);
                (transport, Either::Left(read))
            }
            Some((shutdown, in_flight)) => {
                let (transport, read) =
                    MultiplexedTransport::with_shutdown(sink, source, shutdown, in_flight);
                (transport, Either::Right(read))
            }
        };
        let transport = TcpTransport(transport);
        let heartbeat = self.heartbeat_interval;

        let driver = async move {
            let write = async {
                // Requests wait for the server's hello, so a server that
                // refuses this client reads none of them. The source drops
                // `greeted_tx` if the check fails, ending the driver.
                if !greeted
                    && (write_hello(&mut write_half, &hello).await.is_err()
                        || greeted_rx.await.is_err())
                {
                    return;
                }
                write_requests(write_half, queue, heartbeat).await;
                // The write half is closed now. Keep reading until the server
                // closes its side, so calls already sent still get answers.
                std::future::pending::<()>().await;
            };
            // Not `biased`: each poll starts with a random branch. Reading
            // first every time would let a stream of responses use up the
            // task's coop budget, leaving none for writing requests.
            tokio::select! {
                () = read => {}
                () = write => {}
            }
        };
        (transport, driver)
    }
}

/// Writes queued frames until every sender is gone, the sink is closed or
/// writing fails, then shuts down the sending side of the stream. Writes a
/// heartbeat whenever nothing has been queued for `heartbeat`.
async fn write_requests(
    write_half: impl AsyncWrite + Unpin,
    mut queue: SinkQueue,
    heartbeat: Option<Duration>,
) {
    let mut writer = BufWriter::with_capacity(WRITE_BUFFER_BYTES, write_half);
    let mut flushes = Vec::new();
    let closed = write_queued(&mut writer, &mut queue.writes, &mut flushes, heartbeat).await;
    // After a failure too, as the server does. Dropping a tokio write half
    // would shut it down anyway, but a writer such as TLS must be told to.
    if writer.shutdown().await.is_ok() && closed.is_some() {
        queue.wrote_all.send_replace(true);
        answer(&mut flushes);
    }
}

/// Writes queued frames until every sender is gone, the sink is closed or
/// writing fails. Returns `Some` if the sink closed, leaving the flushes
/// queued since the last write for the caller to answer.
async fn write_queued(
    writer: &mut (impl AsyncWrite + Unpin),
    queue: &mut mpsc::UnboundedReceiver<Write>,
    flushes: &mut Vec<oneshot::Sender<()>>,
    heartbeat: Option<Duration>,
) -> Option<()> {
    loop {
        let first = match heartbeat {
            Some(interval) => match tokio::time::timeout(interval, queue.recv()).await {
                Ok(first) => first,
                Err(_) => {
                    write_frame(writer, &heartbeat_bytes()).await.ok()?;
                    writer.flush().await.ok()?;
                    continue;
                }
            },
            None => queue.recv().await,
        };
        // `None` once every sender is gone.
        let first = first?;
        let mut closing = false;
        // Take everything already queued before flushing, so frames sent
        // together share writes, with no timer holding any back.
        let mut next = Some(first);
        while let Some(write) = next {
            match write {
                Write::Frame(bytes, _room) => writer.write_all(&bytes).await.ok()?,
                Write::Flush(flushed) => flushes.push(flushed),
                // A send that raced the close past the sink's check has
                // returned `Ok`, so frames queued behind this are written
                // too. Closing the queue fails any later send.
                Write::Close => {
                    queue.close();
                    closing = true;
                }
            }
            // Once closed, `recv` also waits for sends still in flight, and
            // returns `None` once the queue is empty.
            next = if closing {
                queue.recv().await
            } else {
                queue.try_recv().ok()
            };
        }
        if closing {
            return Some(());
        }
        writer.flush().await.ok()?;
        answer(flushes);
    }
}

fn answer(flushes: &mut Vec<oneshot::Sender<()>>) {
    for flushed in flushes.drain(..) {
        let _ = flushed.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_format::Bytes;
    use futures_util::FutureExt;
    use lateen_core::frame::{CallId, ReplyItem};
    use std::{
        io,
        pin::Pin,
        sync::Mutex,
        task::{Context, Poll},
    };

    /// Delivers what is sent on its channel, and never closes.
    struct ChannelSource(mpsc::UnboundedReceiver<Batch<OutputItem<Vec<u8>>>>);

    impl RpcSource for ChannelSource {
        type Format = Bytes;

        async fn recv(&mut self) -> Result<Batch<OutputItem<Vec<u8>>>, SourceError> {
            match self.0.recv().await {
                Some(batch) => Ok(batch),
                None => std::future::pending().await,
            }
        }
    }

    /// Each batch, heartbeats included, restarts the liveness timeout, and
    /// once it runs out the source fails with `Unresponsive`.
    #[tokio::test(start_paused = true)]
    async fn a_silent_source_is_unresponsive() {
        let timeout = Duration::from_secs(30);
        let (batches, rx) = mpsc::unbounded_channel();
        let mut source = Liveness {
            source: ChannelSource(rx),
            timeout: Some(timeout),
        };
        let heartbeat = || {
            Batch::of(OutputItem::Control(
                lateen_core::frame::ControlItem::Heartbeat,
            ))
        };

        for _ in 0..3 {
            let send = async {
                tokio::time::sleep(timeout * 2 / 3).await;
                batches.send(heartbeat()).unwrap();
            };
            let (received, ()) = tokio::join!(source.recv(), send);
            received.unwrap();
        }
        let heard = tokio::time::Instant::now();
        let err = source.recv().await.unwrap_err();
        assert!(matches!(err, SourceError::Unresponsive), "got {err:?}");
        assert_eq!(heard.elapsed(), timeout);
    }

    /// Records each write it is given, and whether it was shut down.
    #[derive(Clone, Default)]
    struct Writes {
        bytes: Arc<Mutex<Vec<Vec<u8>>>>,
        shut_down: Arc<AtomicBool>,
    }

    impl AsyncWrite for Writes {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.bytes.lock().unwrap().push(buf.to_vec());
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.shut_down.store(true, Ordering::Release);
            Poll::Ready(Ok(()))
        }
    }

    /// A heartbeat goes out each time nothing has been queued for the
    /// interval, and a request restarts the wait.
    #[tokio::test(start_paused = true)]
    async fn quiet_clients_send_heartbeats() {
        let (sink, queue) = TcpSink::<Bytes>::new(DEFAULT_SEND_QUEUE_BYTES);
        let writes = Writes::default();
        let write = tokio::time::timeout(
            Duration::from_secs(39),
            write_requests(writes.clone(), queue, Some(Duration::from_secs(10))),
        );
        let request = Batch::of(RequestItem {
            call: None,
            service: "S".into(),
            method: 0,
            body: vec![],
        });
        let mut expected_request = Vec::new();
        write_frame(&mut expected_request, &request.to_bytes().unwrap())
            .await
            .unwrap();
        let send = async {
            tokio::time::sleep(Duration::from_secs(25)).await;
            sink.send(request).await.unwrap();
        };
        let (timed_out, ()) = tokio::join!(write, send);
        assert!(timed_out.is_err());

        let mut beat = Vec::new();
        write_frame(&mut beat, &heartbeat_bytes()).await.unwrap();
        // Beats at 10 s and 20 s, the request at 25 s, a beat at 35 s.
        let expected = [&beat[..], &beat, &expected_request, &beat].concat();
        assert_eq!(writes.bytes.lock().unwrap().concat(), expected);
    }

    /// Requests queued while the driver is busy go out together, in order,
    /// and a flush queued after them is answered once they have.
    #[tokio::test]
    async fn requests_queued_together_are_written_together() {
        let (sink, queue) = TcpSink::<Bytes>::new(DEFAULT_SEND_QUEUE_BYTES);
        let call = |number| CallId { session: 7, number };
        let batch = |number| {
            Batch::of(RequestItem {
                call: Some(call(number)),
                service: "S".into(),
                method: 0,
                body: vec![0; 8],
            })
        };
        for number in 1..100 {
            sink.send(batch(number)).await.unwrap();
        }
        // Polled once, so the flush is queued before the close.
        let mut flushed = std::pin::pin!(sink.flush());
        assert!(flushed.as_mut().now_or_never().is_none());
        sink.close();

        let writes = Writes::default();
        let (_, flushed) = tokio::join!(write_requests(writes.clone(), queue, None), flushed);
        flushed.unwrap();
        // With the driver gone, only a sink that wrote everything is Ok.
        sink.flush().await.unwrap();
        assert!(writes.shut_down.load(Ordering::Acquire));

        let writes = writes.bytes.lock().unwrap();
        assert_eq!(writes.len(), 1);
        let mut written = writes[0].as_slice();
        for number in 1..100 {
            let len = u32::from_be_bytes(written[..4].try_into().unwrap()) as usize;
            let decoded =
                Batch::<RequestItem<_>>::from_bytes(written[4..4 + len].to_vec()).unwrap();
            assert_eq!(decoded.items[0].call, Some(call(number)));
            written = &written[4 + len..];
        }
        assert!(written.is_empty());
    }

    /// A frame queued behind the close, as a send racing it past the sink's
    /// check leaves one, is still written, and so is a flush behind it
    /// answered. Sends after the close are refused.
    #[tokio::test]
    async fn frames_racing_the_close_are_written() {
        let (sink, queue) = TcpSink::<Bytes>::new(DEFAULT_SEND_QUEUE_BYTES);
        let request = Batch::of(RequestItem {
            call: None,
            service: "S".into(),
            method: 0,
            body: vec![1; 8],
        });
        let mut framed = Vec::new();
        write_frame(&mut framed, &request.to_bytes().unwrap())
            .await
            .unwrap();

        sink.close();
        let room = Arc::clone(&sink.room).acquire_many_owned(1).await.unwrap();
        sink.write_tx
            .send(Write::Frame(framed.clone(), room))
            .unwrap_or_else(|_| panic!("the queue closed before the driver ran"));
        let mut flushed = std::pin::pin!(sink.flush());
        assert!(flushed.as_mut().now_or_never().is_none());
        let refused = sink.send(request).await.unwrap_err();
        assert!(
            matches!(refused, TransportError::ConnectionClosed),
            "got {refused:?}"
        );

        let writes = Writes::default();
        let (_, flushed) = tokio::join!(write_requests(writes.clone(), queue, None), flushed);
        flushed.unwrap();
        // With the driver gone, only a sink that wrote everything is Ok.
        sink.flush().await.unwrap();
        assert!(writes.shut_down.load(Ordering::Acquire));
        assert_eq!(writes.bytes.lock().unwrap().concat(), framed);
    }

    /// A request whose encoding is over the frame limit is refused with an
    /// IO error and never handed to the driver to write.
    #[tokio::test]
    async fn send_refuses_oversized_frame() {
        let (sink, mut queue) = TcpSink::<Bytes>::new(DEFAULT_SEND_QUEUE_BYTES);
        let batch = Batch::of(RequestItem {
            call: None,
            service: "S".into(),
            method: 0,
            body: vec![0u8; DEFAULT_MAX_FRAME_SIZE],
        });

        let err = sink.send(batch).await.unwrap_err();
        let TransportError::Io(io_err) = err else {
            panic!("expected TransportError::Io, got {err:?}");
        };
        assert_eq!(io_err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(queue.writes.try_recv().is_err());
    }

    /// A batch holding a reply to `call`, with an unknown status.
    fn garbled_reply(call: CallId) -> Vec<u8> {
        let reply = ReplyItem {
            call,
            payload: WireResponse::Ok(vec![]),
        };
        let mut bytes = Batch::of(OutputItem::Reply(reply)).to_bytes().unwrap();
        // After the batch header, the item's kind and its call id.
        bytes[5 + 1 + 16] = 0xFF;
        bytes
    }

    #[test]
    fn decode_names_the_call_when_only_the_body_is_bad() {
        let call = CallId {
            session: 1,
            number: 42,
        };
        let err = decode_outputs(garbled_reply(call)).unwrap_err();
        assert!(
            matches!(err, SourceError::UndecodableResponse { ref calls, .. } if calls == &[call]),
            "got {err:?}"
        );
    }

    #[test]
    fn decode_without_a_readable_id_fails_the_connection() {
        let err = decode_outputs(vec![0xFF; 3]).unwrap_err();
        assert!(matches!(err, SourceError::Failed(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn undecodable_response_fails_only_its_call() {
        use crate::framing::write_frame;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let accept = async {
            let (mut server, _) = listener.accept().await.unwrap();
            let (mut read, mut write) = server.split();
            greet(&mut read, &mut write, &Hello::of::<Bytes>())
                .await
                .unwrap();
            server
        };
        let (t, mut server) = tokio::join!(
            TcpTransport::<Bytes>::connect(listener.local_addr().unwrap()),
            accept
        );
        let t = t.unwrap();
        let mut next_request_id = async || {
            let raw = read_frame(&mut server).await.unwrap();
            let batch = Batch::<RequestItem<Vec<u8>>>::from_bytes(raw).unwrap();
            batch.items[0].call.unwrap()
        };

        let bad = tokio::spawn({
            let t = t.clone();
            async move { t.call_encoded("S", 0, vec![]).await }
        });
        let bad_id = next_request_id().await;
        let good = tokio::spawn({
            let t = t.clone();
            async move { t.call_encoded("S", 0, vec![]).await }
        });
        let good_id = next_request_id().await;

        write_frame(&mut server, &garbled_reply(bad_id))
            .await
            .unwrap();
        let reply = ReplyItem {
            call: good_id,
            payload: WireResponse::Ok(vec![]),
        };
        let reply = Batch::of(OutputItem::Reply(reply)).to_bytes().unwrap();
        write_frame(&mut server, &reply).await.unwrap();

        let err = bad.await.unwrap().unwrap_err();
        assert!(
            matches!(err, TransportError::UndecodableResponse { .. }),
            "got {err:?}"
        );
        let got = good.await.unwrap();
        assert!(matches!(got, Ok(WireResponse::Ok(_))), "got {got:?}");
    }
}

#[cfg(test)]
mod sink_model_tests;
