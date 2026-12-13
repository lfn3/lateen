use thiserror::Error;

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Serialization(#[from] postcard::Error),
    #[error("connection closed")]
    ConnectionClosed,
    /// The server is shutting down, so the call was not run. Retrying it on a
    /// new connection is safe.
    #[error("server shutting down; the call was not run")]
    ShuttingDown,
    #[error("unknown service: {0}")]
    UnknownService(String),
    #[error("channel send error")]
    SendError,
    /// A thread panicked while holding an internal lock, so the transport's
    /// state can no longer be trusted.
    #[error("internal lock poisoned")]
    LockPoisoned,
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as _;

    type E = CallError<String>;

    fn postcard_error() -> postcard::Error {
        postcard::from_bytes::<String>(&[]).unwrap_err()
    }

    /// Display names the kind of failure before the wrapped message.
    #[test]
    fn display_prefixes_each_variant() {
        let transport: E = CallError::Transport(TransportError::ConnectionClosed);
        assert_eq!(transport.to_string(), "transport error: connection closed");

        let service: E = CallError::Service("nope".into());
        assert_eq!(service.to_string(), "service error: nope");

        let protocol: E = CallError::Protocol("unknown method: x".into());
        assert_eq!(protocol.to_string(), "protocol error: unknown method: x");

        let ser: E = CallError::Serialization(postcard_error());
        assert!(
            ser.to_string().starts_with("serialization error: "),
            "got {ser}"
        );
    }

    /// Only variants that wrap another error expose it as the source.
    #[test]
    fn source_is_set_for_wrapped_errors_only() {
        let transport: E = CallError::Transport(TransportError::SendError);
        assert_eq!(
            transport.source().unwrap().to_string(),
            "channel send error"
        );

        let ser: E = CallError::Serialization(postcard_error());
        assert!(ser.source().is_some());

        let service: E = CallError::Service("nope".into());
        assert!(service.source().is_none());

        let protocol: E = CallError::Protocol("bad".into());
        assert!(protocol.source().is_none());
    }

    /// A TransportError converts into CallError::Transport.
    #[test]
    fn from_transport_error_wraps_it() {
        let err: E = TransportError::ConnectionClosed.into();
        assert!(matches!(
            err,
            CallError::Transport(TransportError::ConnectionClosed)
        ));
    }
}
