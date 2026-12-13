//! The messages exchanged for each call. Over TCP, each is postcard-encoded
//! and sent as one length-prefixed frame (see [`crate::framing`]).
//!
//! - A request is a [`RequestFrame`], where `payload` is the postcard-encoded
//!   argument (empty for methods without one).
//! - A response is a [`ResponseFrame`], where `id` matches the request and
//!   `payload` is a [`WireResponse`].

use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct RequestFrame {
    pub id: u32,
    pub service: String,
    pub method: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResponseFrame {
    pub id: u32,
    pub payload: WireResponse,
}

/// The result of dispatching a single RPC call, carried inside a [`ResponseFrame`].
#[derive(Debug, Serialize, Deserialize)]
pub enum WireResponse {
    /// Handler returned `Ok(T)` — bytes are postcard-serialized `T`.
    Ok(Vec<u8>),
    /// Handler returned `Err(E)` — bytes are postcard-serialized `E`.
    ServiceError(Vec<u8>),
    /// Protocol-level failure (unknown service/method, deserialization error,
    /// handler panic).
    ProtocolError(String),
}
