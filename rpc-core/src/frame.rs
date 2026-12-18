//! The messages exchanged for each call: a fixed header, then a body that
//! holds one value, written in the transport's [`Format`](crate::Format).
//!
//! - A request is a [`RequestFrame`]: the call's `id`, the `service`, the
//!   index of the `method` in the service, and the method's argument. A
//!   fire-and-forget request has no `id`, and gets no response.
//! - A response is a [`ResponseFrame`], where `id` matches the request and
//!   `payload` is a [`WireResponse`]: the handler's `Ok` value or its `Err`,
//!   or why the call was not answered.
//! - When the server starts shutting down it sends [`ResponseFrame::GOING_AWAY`]
//!   first. Call IDs start at 1 and skip 0, so it never answers a call; as with
//!   stream 0 in HTTP/2, ID 0 ([`CONNECTION_ID`]) is the connection itself.
//!
//! # Byte layout
//!
//! Byte streams such as TCP carry frames whose bodies are bytes, with
//! [`RequestFrame::to_bytes`] and [`ResponseFrame::to_bytes`] (and
//! `from_bytes` to read them). Integers are little-endian.
//!
//! | Frame | Header | Body |
//! | --- | --- | --- |
//! | Request | `id: u32` (0 for fire-and-forget), `method: u32`, `service_len: u16`, the service name in UTF-8 | the argument |
//! | Response | `id: u32`, `status: u8`: 0 `Ok`, 1 `Err`, 2 `ProtocolError`, 3 `ShuttingDown` | the value, the error, the message in UTF-8, or nothing |

use std::fmt;

/// The ID of [`ResponseFrame::GOING_AWAY`], which no call uses.
pub const CONNECTION_ID: u32 = 0;

/// A request to one method of a service, carrying its argument in `body`.
#[derive(Debug)]
pub struct RequestFrame<B> {
    /// `None` for a fire-and-forget request, which expects no reply. A call's
    /// id is never 0.
    pub id: Option<u32>,
    pub service: String,
    /// The method's index in the service.
    pub method: u32,
    pub body: B,
}

/// The answer to the request with the same `id`.
#[derive(Debug)]
pub struct ResponseFrame<B> {
    pub id: u32,
    pub payload: WireResponse<B>,
}

impl<B> ResponseFrame<B> {
    /// Tells the client the server is shutting down: it will run no request
    /// it reads from now on, and closes the connection once the client closes
    /// its sending side.
    pub const GOING_AWAY: Self = Self {
        id: CONNECTION_ID,
        payload: WireResponse::ShuttingDown,
    };
}

/// The result of dispatching a single RPC call, carried inside a [`ResponseFrame`].
///
/// `B` is the format's body: one encoded value.
#[derive(Debug)]
#[non_exhaustive]
pub enum WireResponse<B> {
    /// The handler's result: its `Ok` value, or the whole value of a method
    /// that cannot fail.
    Ok(B),
    /// The error the handler returned.
    Err(B),
    /// Protocol-level failure (unknown service or method, deserialization
    /// error, handler panic).
    ProtocolError(String),
    /// The server is shutting down and did not run the call.
    ShuttingDown,
}

/// A frame whose bytes are not laid out as the [byte layout](self#byte-layout)
/// says.
#[derive(Debug)]
pub struct FrameError {
    id: Option<u32>,
    reason: String,
}

impl FrameError {
    fn new(id: Option<u32>, reason: impl Into<String>) -> Self {
        Self {
            id,
            reason: reason.into(),
        }
    }

    /// The frame's id, if it could be read. For a request, `None` also when
    /// the request wants no reply.
    pub fn id(&self) -> Option<u32> {
        self.id
    }
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid frame: {}", self.reason)
    }
}

impl std::error::Error for FrameError {}

const STATUS_OK: u8 = 0;
const STATUS_ERR: u8 = 1;
const STATUS_PROTOCOL_ERROR: u8 = 2;
const STATUS_SHUTTING_DOWN: u8 = 3;

/// Splits `N` bytes off the front of `bytes`.
fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(*head)
}

impl RequestFrame<Vec<u8>> {
    /// The frame laid out as bytes. Fails if the service name is longer than
    /// `u16::MAX` bytes.
    pub fn to_bytes(&self) -> Result<Vec<u8>, FrameError> {
        let service_len = u16::try_from(self.service.len()).map_err(|_| {
            FrameError::new(
                self.id,
                format!("service name of {} bytes", self.service.len()),
            )
        })?;
        let mut bytes = Vec::with_capacity(10 + self.service.len() + self.body.len());
        bytes.extend_from_slice(&self.id.unwrap_or(0).to_le_bytes());
        bytes.extend_from_slice(&self.method.to_le_bytes());
        bytes.extend_from_slice(&service_len.to_le_bytes());
        bytes.extend_from_slice(self.service.as_bytes());
        bytes.extend_from_slice(&self.body);
        Ok(bytes)
    }

    /// Reads a frame laid out by [`to_bytes`](Self::to_bytes).
    pub fn from_bytes(mut bytes: Vec<u8>) -> Result<Self, FrameError> {
        let mut rest = bytes.as_slice();
        let id = take::<4>(&mut rest)
            .map(u32::from_le_bytes)
            .ok_or_else(|| FrameError::new(None, "too short for a request id"))?;
        let id = (id != 0).then_some(id);
        let fail = |reason: &str| FrameError::new(id, reason);
        let method = take::<4>(&mut rest)
            .map(u32::from_le_bytes)
            .ok_or_else(|| fail("too short for a method index"))?;
        let service_len = take::<2>(&mut rest)
            .map(u16::from_le_bytes)
            .ok_or_else(|| fail("too short for a service name length"))?;
        let service = rest
            .get(..usize::from(service_len))
            .ok_or_else(|| fail("too short for its service name"))?;
        let service = std::str::from_utf8(service)
            .map_err(|_| fail("the service name is not UTF-8"))?
            .to_string();
        let header = bytes.len() - rest.len() + service.len();
        bytes.drain(..header);
        Ok(Self {
            id,
            service,
            method,
            body: bytes,
        })
    }
}

impl ResponseFrame<Vec<u8>> {
    /// The frame laid out as bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        let (status, body): (u8, &[u8]) = match &self.payload {
            WireResponse::Ok(body) => (STATUS_OK, body),
            WireResponse::Err(body) => (STATUS_ERR, body),
            WireResponse::ProtocolError(msg) => (STATUS_PROTOCOL_ERROR, msg.as_bytes()),
            WireResponse::ShuttingDown => (STATUS_SHUTTING_DOWN, &[]),
        };
        let mut bytes = Vec::with_capacity(5 + body.len());
        bytes.extend_from_slice(&self.id.to_le_bytes());
        bytes.push(status);
        bytes.extend_from_slice(body);
        bytes
    }

    /// Reads a frame laid out by [`to_bytes`](Self::to_bytes).
    pub fn from_bytes(mut bytes: Vec<u8>) -> Result<Self, FrameError> {
        let mut rest = bytes.as_slice();
        let id = take::<4>(&mut rest)
            .map(u32::from_le_bytes)
            .ok_or_else(|| FrameError::new(None, "too short for a response id"))?;
        let [status] = take::<1>(&mut rest)
            .ok_or_else(|| FrameError::new(Some(id), "too short for a status"))?;
        bytes.drain(..5);
        let payload = match status {
            STATUS_OK => WireResponse::Ok(bytes),
            STATUS_ERR => WireResponse::Err(bytes),
            STATUS_PROTOCOL_ERROR => {
                WireResponse::ProtocolError(String::from_utf8_lossy(&bytes).into_owned())
            }
            STATUS_SHUTTING_DOWN => WireResponse::ShuttingDown,
            other => return Err(FrameError::new(Some(id), format!("unknown status {other}"))),
        };
        Ok(Self { id, payload })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_round_trip() {
        for id in [Some(7), None] {
            let frame = RequestFrame {
                id,
                service: "Svc".into(),
                method: 3,
                body: vec![1, 2, 3],
            };
            let read = RequestFrame::from_bytes(frame.to_bytes().unwrap()).unwrap();
            assert_eq!(read.id, id);
            assert_eq!(read.service, "Svc");
            assert_eq!(read.method, 3);
            assert_eq!(read.body, [1, 2, 3]);
        }
    }

    #[test]
    fn responses_round_trip() {
        let payloads = [
            WireResponse::Ok(vec![1]),
            WireResponse::Err(vec![2]),
            WireResponse::ProtocolError("boom".into()),
            WireResponse::ShuttingDown,
        ];
        for payload in payloads {
            let expected = format!("{payload:?}");
            let frame = ResponseFrame { id: 9, payload };
            let read = ResponseFrame::from_bytes(frame.to_bytes()).unwrap();
            assert_eq!(read.id, 9);
            assert_eq!(format!("{:?}", read.payload), expected);
        }
    }

    #[test]
    fn a_short_request_keeps_its_id() {
        let err = RequestFrame::from_bytes(vec![42, 0, 0, 0, 1]).unwrap_err();
        assert_eq!(err.id(), Some(42));
        assert_eq!(RequestFrame::from_bytes(vec![42]).unwrap_err().id(), None);
    }

    #[test]
    fn a_service_name_running_past_the_end_is_refused() {
        let mut bytes = vec![1, 0, 0, 0, 0, 0, 0, 0, 9, 0];
        bytes.extend_from_slice(b"Svc");
        let err = RequestFrame::from_bytes(bytes).unwrap_err();
        assert_eq!(err.id(), Some(1));
    }

    #[test]
    fn an_unknown_status_keeps_the_response_id() {
        let err = ResponseFrame::from_bytes(vec![5, 0, 0, 0, 9]).unwrap_err();
        assert_eq!(err.id(), Some(5));
    }
}
