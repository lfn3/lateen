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
        decode_response(&read_frame(&mut self.read_half).await?)
    }
}

fn decode_response(bytes: &[u8]) -> Result<ResponseFrame, TransportError> {
    postcard::from_bytes(bytes).map_err(|source| {
        // The id is the frame's first field.
        match postcard::take_from_bytes::<u32>(bytes) {
            Ok((id, _)) => TransportError::UndecodableResponse { id, source },
            Err(_) => source.into(),
        }
    })
}

impl MultiplexedTransport<TcpSink> {
    /// Connects to `addr` and spawns the connection's driver onto the current
    /// tokio runtime. See [`from_stream`](Self::from_stream) to run the driver
    /// yourself.
    pub async fn connect(addr: impl ToSocketAddrs) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        // Send each request as soon as it is made, rather than holding it
        // back until the server ACKs the one before.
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
    /// Set `TCP_NODELAY` on the stream first, as [`connect`](Self::connect)
    /// does.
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

    fn garbled_response(id: u32) -> Vec<u8> {
        let mut bytes = postcard::to_allocvec(&id).unwrap();
        bytes.extend([0xFF; 5]);
        bytes
    }

    #[test]
    fn decode_names_the_call_when_only_the_body_is_bad() {
        let err = decode_response(&garbled_response(42)).unwrap_err();
        assert!(
            matches!(err, TransportError::UndecodableResponse { id: 42, .. }),
            "got {err:?}"
        );
    }

    #[test]
    fn decode_without_a_readable_id_is_a_serialization_error() {
        let err = decode_response(&[0xFF; 5]).unwrap_err();
        assert!(
            matches!(err, TransportError::Serialization(_)),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn undecodable_response_fails_only_its_call() {
        use crate::{Transport, WireResponse, framing::write_frame};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let t = TcpTransport::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        let mut next_request_id = async || {
            let raw = read_frame(&mut server).await.unwrap();
            postcard::from_bytes::<RequestFrame>(&raw).unwrap().id
        };

        let bad = tokio::spawn({
            let t = t.clone();
            async move { t.call("S", "m", vec![]).await }
        });
        let bad_id = next_request_id().await;
        let good = tokio::spawn({
            let t = t.clone();
            async move { t.call("S", "m", vec![]).await }
        });
        let good_id = next_request_id().await;

        write_frame(&mut server, &garbled_response(bad_id))
            .await
            .unwrap();
        let reply = ResponseFrame {
            id: good_id,
            payload: WireResponse::Ok(vec![]),
        };
        write_frame(&mut server, &postcard::to_allocvec(&reply).unwrap())
            .await
            .unwrap();

        let err = bad.await.unwrap().unwrap_err();
        assert!(
            matches!(err, TransportError::UndecodableResponse { .. }),
            "got {err:?}"
        );
        let got = good.await.unwrap();
        assert!(matches!(got, Ok(WireResponse::Ok(_))), "got {got:?}");
    }
}
