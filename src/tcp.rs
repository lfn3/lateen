use crate::{
    error::TransportError,
    frame::{RequestFrame, ResponseFrame},
    framing::{DEFAULT_MAX_FRAME_SIZE, encode_len_prefix, read_frame},
    mux::MultiplexedTransport,
    transport::{RpcSink, RpcSource},
};
use tokio::{
    io::AsyncWriteExt,
    net::{
        TcpStream, ToSocketAddrs,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::mpsc,
};

pub type TcpTransport = MultiplexedTransport<TcpSink>;

/// Sends length-prefixed frames over a TCP write half, through the
/// connection's driver (see [`TcpTransport::from_stream`]).
pub struct TcpSink {
    /// `None` closes the write half after the frames queued before it.
    write_tx: mpsc::UnboundedSender<Option<Vec<u8>>>,
}

/// Reads length-prefixed frames from a TCP read half.
pub struct TcpSource {
    read_half: OwnedReadHalf,
}

impl RpcSink for TcpSink {
    async fn send(&self, frame: RequestFrame) -> Result<(), TransportError> {
        let encoded = postcard::to_allocvec(&frame)?;
        let prefix = encode_len_prefix(encoded.len(), DEFAULT_MAX_FRAME_SIZE)?;
        let mut framed = Vec::with_capacity(4 + encoded.len());
        framed.extend_from_slice(&prefix);
        framed.extend_from_slice(&encoded);
        self.write_tx
            .send(Some(framed))
            .map_err(|_| TransportError::SendError)
    }

    fn close(&self) {
        let _ = self.write_tx.send(None);
    }
}

impl RpcSource for TcpSource {
    async fn recv(&mut self) -> Result<ResponseFrame, TransportError> {
        let bytes = read_frame(&mut self.read_half).await?;
        postcard::from_bytes::<ResponseFrame>(&bytes).map_err(Into::into)
    }
}

impl MultiplexedTransport<TcpSink> {
    /// Connects to `addr` and spawns the connection's driver onto the current
    /// tokio runtime. See [`from_stream`](Self::from_stream) to run the driver
    /// yourself.
    ///
    /// The connection has `TCP_NODELAY` set, so each request is sent as soon
    /// as it is made.
    pub async fn connect(addr: impl ToSocketAddrs) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let (transport, driver) = Self::from_stream(stream);
        tokio::spawn(driver);
        Ok(transport)
    }

    /// Wraps a connected stream, returning the transport and the future that
    /// drives the connection, without spawning anything.
    ///
    /// The driver writes requests and reads responses, so calls only make
    /// progress while it is being polled. It completes when the connection
    /// closes or fails; dropping every clone of the transport, or the server
    /// shutting down, closes the sending side, after which the server closes
    /// the connection. As with
    /// [`with_driver`](Self::with_driver), calls fail once the driver has
    /// completed or been dropped.
    ///
    /// Call `set_nodelay(true)` on the stream first, as
    /// [`connect`](Self::connect) does, unless you want requests batched by
    /// Nagle's algorithm.
    pub fn from_stream(stream: TcpStream) -> (Self, impl Future<Output = ()>) {
        let (read_half, write_half) = stream.into_split();
        let (write_tx, write_rx) = mpsc::unbounded_channel();
        let (transport, read) = Self::with_driver(TcpSink { write_tx }, TcpSource { read_half });

        let driver = async move {
            let write = async {
                write_requests(write_half, write_rx).await;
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

/// Writes framed requests until every sender is gone, the sink is closed or
/// writing fails, then drops the write half, which shuts down the sending side
/// of the stream.
async fn write_requests(
    mut write_half: OwnedWriteHalf,
    mut frames: mpsc::UnboundedReceiver<Option<Vec<u8>>>,
) {
    while let Some(Some(bytes)) = frames.recv().await {
        if write_half.write_all(&bytes).await.is_err() {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A request whose encoding is over the frame limit is refused with an
    /// IO error and never handed to the driver to write.
    #[tokio::test]
    async fn send_refuses_oversized_frame() {
        let (write_tx, mut write_rx) = mpsc::unbounded_channel();
        let sink = TcpSink { write_tx };
        let frame = RequestFrame {
            id: 1,
            service: "S".into(),
            method: "m".into(),
            payload: vec![0u8; DEFAULT_MAX_FRAME_SIZE],
        };

        let err = sink.send(frame).await.unwrap_err();
        let TransportError::Io(io_err) = err else {
            panic!("expected TransportError::Io, got {err:?}");
        };
        assert_eq!(io_err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(write_rx.try_recv().is_err());
    }
}
