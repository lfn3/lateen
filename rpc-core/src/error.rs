use crate::frame::CallId;
use thiserror::Error;

/// Any error, boxed: what a [`Format`](crate::Format) or a frame reports.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

// Variants that wrap another error leave its message out of their own
// `Display` and expose it through `source()` instead, so reporters that walk
// the chain (such as anyhow's `{:#}`) print each message once.

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TransportError {
    #[error("IO error")]
    Io(#[from] std::io::Error),
    /// A request could not be encoded, so it was not sent.
    #[error("serialization error")]
    Serialization(#[source] BoxError),
    /// A batch holding the replies to `calls` arrived but would not decode.
    /// Other calls on the connection are unaffected.
    #[error("undecodable response")]
    UndecodableResponse {
        calls: Vec<CallId>,
        #[source]
        source: BoxError,
    },
    #[error("connection closed")]
    ConnectionClosed,
    /// The peer's [hello](crate::hello) did not match this side's, so the
    /// connection was refused before any call was sent on it.
    #[error("incompatible peer")]
    Incompatible(#[from] crate::hello::Incompatible),
    /// Nothing arrived on the connection for its liveness timeout, so it was
    /// closed. As with `ConnectionClosed`, the call may have run.
    #[error("connection unresponsive")]
    Unresponsive,
    /// The server is shutting down, so the call was not run. Retrying it on a
    /// new connection is safe.
    #[error("server shutting down; the call was not run")]
    ShuttingDown,
    #[error("channel send error")]
    SendError,
    /// A thread panicked while holding an internal lock, so the transport's
    /// state can no longer be trusted.
    #[error("internal lock poisoned")]
    LockPoisoned,
}

/// Why an [`RpcSource`](crate::RpcSource) could not deliver a batch.
///
/// [`MultiplexedTransport`](crate::MultiplexedTransport) gives the calls it
/// fails the [`TransportError`] each variant names.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SourceError {
    /// A batch holding the replies to `calls` arrived but would not decode.
    /// Only those calls fail, with [`TransportError::UndecodableResponse`];
    /// the connection carries on.
    #[error("undecodable response")]
    UndecodableResponse {
        calls: Vec<CallId>,
        #[source]
        source: BoxError,
    },
    /// Nothing arrived for too long, so the connection is given up. The calls
    /// waiting fail with [`TransportError::Unresponsive`].
    #[error("connection unresponsive")]
    Unresponsive,
    /// The peer's [hello](crate::hello) did not match this side's. The calls
    /// waiting fail with [`TransportError::Incompatible`].
    #[error("incompatible peer")]
    Incompatible(#[from] crate::hello::Incompatible),
    /// The peer closed the connection. The calls waiting fail with
    /// [`TransportError::ConnectionClosed`].
    #[error("connection closed")]
    Closed,
    /// The connection failed, or sent something that is not a batch. The
    /// calls waiting fail with [`TransportError::ConnectionClosed`].
    #[error("connection failed")]
    Failed(#[source] BoxError),
}

impl From<std::io::Error> for SourceError {
    fn from(e: std::io::Error) -> Self {
        Self::Failed(Box::new(e))
    }
}

/// Error returned by generated client methods.
///
/// `E` is the service-specific error type declared in the `#[rpc]` trait.
#[derive(Debug)]
pub enum CallError<E> {
    /// The underlying transport failed.
    Transport(TransportError),
    /// The transport's format could not read the reply. One that could not
    /// write the argument is [`TransportError::Serialization`].
    Serialization(BoxError),
    /// The handler returned `Err(E)`.
    Service(E),
    /// The server reported a protocol-level failure (unknown method, etc.), or
    /// answered with the reply to a different method.
    Protocol(String),
}

impl<E: std::fmt::Display> std::fmt::Display for CallError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            // The wrapped error is the `source()`, so it is not repeated here.
            Self::Transport(_) => f.write_str("transport error"),
            Self::Serialization(_) => f.write_str("serialization error"),
            Self::Service(e) => write!(f, "service error: {e}"),
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
        }
    }
}

impl<E: std::fmt::Debug + std::fmt::Display> std::error::Error for CallError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Transport(e) => Some(e),
            Self::Serialization(e) => Some(&**e),
            _ => None,
        }
    }
}

impl CallError<!> {
    /// Converts this into the error of a method that can fail with `E`.
    pub fn widen<E>(self) -> CallError<E> {
        match self {
            Self::Transport(e) => CallError::Transport(e),
            Self::Serialization(e) => CallError::Serialization(e),
            Self::Protocol(msg) => CallError::Protocol(msg),
            Self::Service(never) => never,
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
    use std::{error::Error as _, io};

    type E = CallError<String>;

    fn format_error() -> BoxError {
        Box::new(io::Error::other("bad bytes"))
    }

    fn io_error() -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "unexpected end of file")
    }

    /// Display names the kind of failure. Variants that wrap another error
    /// leave its message to `source()`; the others include their own detail.
    #[test]
    fn display_prefixes_each_variant() {
        let transport: E = CallError::Transport(TransportError::ConnectionClosed);
        assert_eq!(transport.to_string(), "transport error");

        let ser: E = CallError::Serialization(format_error());
        assert_eq!(ser.to_string(), "serialization error");

        let service: E = CallError::Service("nope".into());
        assert_eq!(service.to_string(), "service error: nope");

        let protocol: E = CallError::Protocol("unknown method: x".into());
        assert_eq!(protocol.to_string(), "protocol error: unknown method: x");
    }

    /// TransportError variants that wrap another error do not repeat it.
    #[test]
    fn transport_error_display_omits_wrapped_message() {
        assert_eq!(TransportError::Io(io_error()).to_string(), "IO error");
        assert_eq!(
            TransportError::Serialization(format_error()).to_string(),
            "serialization error"
        );
        assert_eq!(
            TransportError::ConnectionClosed.to_string(),
            "connection closed"
        );
        assert_eq!(TransportError::SendError.to_string(), "channel send error");
    }

    /// Collects each error's own message, following `source()` to the end.
    fn chain(err: &(dyn std::error::Error + 'static)) -> Vec<String> {
        std::iter::successors(Some(err), |&e| e.source())
            .map(ToString::to_string)
            .collect()
    }

    /// Walking the source chain gives each message once: no error's message
    /// contains the message of anything below it.
    #[test]
    fn source_chain_does_not_repeat_messages() {
        let cases: Vec<(E, Vec<&str>)> = vec![
            (
                CallError::Transport(TransportError::Io(io_error())),
                vec!["transport error", "IO error", "unexpected end of file"],
            ),
            (
                CallError::Transport(TransportError::Serialization(format_error())),
                vec!["transport error", "serialization error", "bad bytes"],
            ),
            (
                CallError::Transport(TransportError::ConnectionClosed),
                vec!["transport error", "connection closed"],
            ),
            (
                CallError::Serialization(format_error()),
                vec!["serialization error", "bad bytes"],
            ),
        ];

        for (err, expected) in &cases {
            let messages = chain(err);
            assert_eq!(messages, *expected);
            for (i, outer) in messages.iter().enumerate() {
                for inner in &messages[i + 1..] {
                    assert!(
                        !outer.contains(inner.as_str()),
                        "{outer:?} repeats {inner:?} from further down the chain"
                    );
                }
            }
        }
    }

    /// Only variants that wrap another error expose it as the source.
    #[test]
    fn source_is_set_for_wrapped_errors_only() {
        let transport: E = CallError::Transport(TransportError::SendError);
        assert_eq!(
            transport.source().unwrap().to_string(),
            "channel send error"
        );

        let ser: E = CallError::Serialization(format_error());
        assert!(ser.source().is_some());

        let service: E = CallError::Service("nope".into());
        assert!(service.source().is_none());

        let protocol: E = CallError::Protocol("bad".into());
        assert!(protocol.source().is_none());
    }

    #[test]
    fn widen_keeps_the_variant() {
        let err: E = CallError::<!>::Protocol("bad".into()).widen();
        assert!(matches!(err, CallError::Protocol(msg) if msg == "bad"));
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
