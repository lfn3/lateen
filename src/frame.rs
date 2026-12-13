//! The messages exchanged for each call. Over TCP, each is postcard-encoded
//! and sent as one length-prefixed frame (see [`crate::framing`]).
//!
//! - A request is a [`RequestFrame`], where `payload` is the postcard-encoded
//!   argument (empty for methods without one). A fire-and-forget request
//!   has no `id`, and gets no response.
//! - A response is a [`ResponseFrame`], where `id` matches the request and
//!   `payload` is a [`WireResponse`].
//! - When the server starts shutting down it sends [`ResponseFrame::GOING_AWAY`]
//!   first. Call IDs start at 1 and skip 0, so it never answers a call; as with
//!   stream 0 in HTTP/2, ID 0 is the connection itself.

use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct RequestFrame {
    /// `None` for a fire-and-forget request, which expects no reply.
    pub id: Option<u32>,
    pub service: String,
    pub method: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResponseFrame {
    pub id: u32,
    pub payload: WireResponse,
}

impl ResponseFrame {
    /// The ID of [`GOING_AWAY`](Self::GOING_AWAY), which no call uses.
    pub const CONNECTION_ID: u32 = 0;

    /// Tells the client the server is shutting down: it will run no request
    /// it reads from now on, and closes the connection once the client closes
    /// its sending side.
    pub const GOING_AWAY: Self = Self {
        id: Self::CONNECTION_ID,
        payload: WireResponse::ShuttingDown,
    };
}

/// The result of dispatching a single RPC call, carried inside a [`ResponseFrame`].
#[derive(Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub enum WireResponse {
    /// Handler returned `Ok(T)` — bytes are postcard-serialized `T`.
    Ok(Vec<u8>),
    /// Handler returned `Err(E)` — bytes are postcard-serialized `E`.
    ServiceError(Vec<u8>),
    /// Protocol-level failure (unknown service/method, deserialization error,
    /// handler panic).
    ProtocolError(String),
    /// The server is shutting down and did not run the call. Only the server
    /// sends this: one returned by a [`ServiceDispatcher`] reaches its caller
    /// as a `ProtocolError`.
    ///
    /// [`ServiceDispatcher`]: crate::ServiceDispatcher
    ShuttingDown,
}

impl WireResponse {
    /// The response to send a call, given its dispatcher's reply. `None`
    /// means the method is fire-and-forget, so client and server disagree
    /// about it.
    /// `ShuttingDown` would tell the caller its call did not run, and so was
    /// safe to retry, after it had.
    pub(crate) fn handler_reply(reply: Option<Self>, service: &str, method: &str) -> Self {
        match reply {
            None => Self::ProtocolError(format!(
                "{service}.{method} is fire-and-forget, which sends no reply"
            )),
            Some(Self::ShuttingDown) => Self::ProtocolError(format!(
                "{service}.{method} returned ShuttingDown, which only the server may send"
            )),
            Some(other) => other,
        }
    }
}
