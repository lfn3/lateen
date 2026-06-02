use thiserror::Error;

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Serialization(#[from] postcard::Error),
    #[error("connection closed")]
    ConnectionClosed,
    #[error("unknown service: {0}")]
    UnknownService(String),
    #[error("channel send error")]
    SendError,
}

/// Error returned by generated client methods.
///
/// `E` is the service-specific error type declared in the `#[rpc]` trait.
#[derive(Debug)]
pub enum CallError<E> {
    /// The underlying transport failed.
    Transport(TransportError),
    /// Postcard could not serialize or deserialize a value.
    Serialization(postcard::Error),
    /// The handler returned `Err(E)`.
    Service(E),
    /// The server reported a protocol-level failure (unknown method, etc.).
    Protocol(String),
}

impl<E: std::fmt::Display> std::fmt::Display for CallError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(e) => write!(f, "transport error: {e}"),
            Self::Serialization(e) => write!(f, "serialization error: {e}"),
            Self::Service(e) => write!(f, "service error: {e}"),
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
        }
    }
}

impl<E: std::fmt::Debug + std::fmt::Display> std::error::Error for CallError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(e) => Some(e),
            Self::Serialization(e) => Some(e),
            _ => None,
        }
    }
}

impl<E> From<TransportError> for CallError<E> {
    fn from(e: TransportError) -> Self {
        Self::Transport(e)
    }
}
