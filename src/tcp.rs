use crate::{
    error::TransportError,
    frame::{RequestFrame, ResponseFrame},
    framing::{DEFAULT_MAX_FRAME_SIZE, encode_len_prefix, read_frame},
    mux::MultiplexedTransport,
    transport::{RpcSink, RpcSource},
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpStream, ToSocketAddrs, tcp::OwnedReadHalf},
    sync::mpsc,
};

pub type TcpTransport = MultiplexedTransport<TcpSink>;

/// Sends length-prefixed frames over a TCP write half via a background writer task.
pub struct TcpSink {
    write_tx: mpsc::UnboundedSender<Vec<u8>>,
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
            .send(framed)
            .map_err(|_| TransportError::SendError)
    }
}

impl RpcSource for TcpSource {
    async fn recv(&mut self) -> Result<ResponseFrame, TransportError> {
        let bytes = read_frame(&mut self.read_half).await?;
        postcard::from_bytes::<ResponseFrame>(&bytes).map_err(Into::into)
    }
}

impl MultiplexedTransport<TcpSink> {
    pub async fn connect(addr: impl ToSocketAddrs) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        let (read_half, mut write_half) = stream.into_split();

        let (write_tx, mut write_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        tokio::spawn(async move {
            while let Some(bytes) = write_rx.recv().await {
                if write_half.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        });

        Ok(MultiplexedTransport::new(
            TcpSink { write_tx },
            TcpSource { read_half },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A request whose encoding is over the frame limit is refused with an
    /// IO error and never handed to the writer task.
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
