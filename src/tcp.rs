use crate::{
    error::TransportError,
    frame::{RequestFrame, ResponseFrame},
    framing::read_frame,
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
    fn send(
        &self,
        frame: RequestFrame,
    ) -> impl std::future::Future<Output = Result<(), TransportError>> + Send + '_ {
        async move {
            let encoded = postcard::to_allocvec(&frame)?;
            let mut framed = Vec::with_capacity(4 + encoded.len());
            framed.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
            framed.extend_from_slice(&encoded);
            self.write_tx
                .send(framed)
                .map_err(|_| TransportError::SendError)
        }
    }
}

impl RpcSource for TcpSource {
    fn recv(
        &mut self,
    ) -> impl std::future::Future<Output = Result<ResponseFrame, TransportError>> + Send + '_ {
        async move {
            let bytes = read_frame(&mut self.read_half).await?;
            postcard::from_bytes::<ResponseFrame>(&bytes).map_err(Into::into)
        }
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
