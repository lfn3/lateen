//! What goes over the wire: [`Batch`]es of items, each item a header and at
//! most one body, written in the transport's [`Format`](crate::Format).
//!
//! A client sends batches of [`RequestItem`]s, and a server sends batches of
//! [`OutputItem`]s:
//!
//! - A **request** names the service, the index of the method in it, and
//!   carries the method's argument. A call also carries a [`CallId`]; a
//!   fire-and-forget request has none, and gets no reply.
//! - A **reply** carries the [`CallId`] of the call it answers, and a
//!   [`WireResponse`]: the handler's `Ok` value or its `Err`, or why the call
//!   was not answered.
//! - An **event** is something a service emitted: a method index and a body.
//!   Nothing sends events yet; clients skip them.
//! - A **control** item is about the connection itself, such as
//!   [`ControlItem::GoingAway`], which the server sends when it starts
//!   shutting down, and [`ControlItem::Heartbeat`], which either side sends
//!   while it has nothing else to send. A client sends its heartbeat as a
//!   batch of its own, laid out exactly as [`heartbeat_bytes`] lays it out:
//!   a batch of requests holds no control items.
//!
//! A batch's items are sent, and arrive, together. Over TCP every batch has
//! one item.
//!
//! # Byte layout
//!
//! Byte streams such as TCP carry batches whose bodies are bytes, with
//! `Batch::to_bytes` and `Batch::from_bytes`. Integers are little-endian, and
//! every body is preceded by its length as a `u32`.
//!
//! Before its first batch, each side of a connection sends a
//! [`Hello`](crate::hello::Hello), and refuses the connection if the other's
//! names another protocol version, format or byte order, or a heartbeat
//! interval its liveness timeout doesn't outlast (see
//! [`hello`](crate::hello)).
//!
//! | Part | Layout |
//! | --- | --- |
//! | Hello | `magic: [u8; 4]` = `RPC\0`, `version: u16` = 2, `byte_order: u8` (0 if the format's bytes don't depend on it, 1 little-endian, 2 big-endian), `heartbeat_interval_ms: u32` (rounded up), `liveness_timeout_ms: u32` (rounded down), each 0 for none, then the format's name in UTF-8, to the end |
//! | Batch header | `flags: u8` (bit 0: has an origin, bit 1: has a committed position), then if set `origin_stream: u64`, `origin_position: u64`, then if set `committed: u64`, then `count: u32` |
//! | Request item | `kind: u8` = 0, `method: u32`, `service_len: u16`, the service name in UTF-8, the argument |
//! | Call item | `kind: u8` = 1, `session: u64`, `call: u64`, then as a request item |
//! | Reply item | `kind: u8` = 2, `session: u64`, `call: u64`, `status: u8` (0 `Ok`, 1 `Err`, 2 `ProtocolError`, 3 `ShuttingDown`), the value, the error, the message in UTF-8, or an empty body |
//! | Event item | `kind: u8` = 3, `method: u32`, the body |
//! | Control item | `kind: u8` = 4, `code: u8` (0 going away, 1 heartbeat) |

use std::{fmt, ops::Range};

/// Identifies one call: the session of the client that made it, and the
/// call's number within the session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CallId {
    /// Chosen afresh each time a client starts, so a reply meant for an
    /// earlier run never matches a new call.
    pub session: u64,
    /// Counts the session's calls. It does not wrap.
    pub number: u64,
}

/// The input a batch was produced from: a stream, and the input's position
/// in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Origin {
    pub stream: u64,
    pub position: u64,
}

/// The unit sent over a connection: items that are sent, and arrive,
/// together.
#[derive(Debug)]
pub struct Batch<I> {
    /// The input the batch was produced from, if it came from one.
    pub origin: Option<Origin>,
    /// The producer's committed position in the origin's stream when the
    /// batch was sent.
    pub committed: Option<u64>,
    pub items: Vec<I>,
}

impl<I> Batch<I> {
    /// A batch holding just `item`, with no origin.
    pub fn of(item: I) -> Self {
        Self {
            origin: None,
            committed: None,
            items: vec![item],
        }
    }
}

/// A request to one method of a service, carrying its argument in `body`.
#[derive(Debug)]
pub struct RequestItem<B> {
    /// Set for a call, whose reply carries the same id. `None` for a
    /// fire-and-forget request, which gets no reply.
    pub call: Option<CallId>,
    pub service: String,
    /// The method's index in the service.
    pub method: u32,
    pub body: B,
}

/// An item a server sends.
#[derive(Debug)]
#[non_exhaustive]
pub enum OutputItem<B> {
    Reply(ReplyItem<B>),
    Event(EventItem<B>),
    Control(ControlItem),
}

/// The answer to the call with the same [`CallId`].
#[derive(Debug)]
pub struct ReplyItem<B> {
    pub call: CallId,
    pub payload: WireResponse<B>,
}

/// Something a service emitted. Each output stream carries one service, so
/// an event names only the method.
#[derive(Debug)]
pub struct EventItem<B> {
    pub method: u32,
    pub body: B,
}

/// An item about the connection itself rather than a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ControlItem {
    /// The server is shutting down: it will run no call it reads from now
    /// on, and closes the connection once the client closes its sending
    /// side.
    GoingAway,
    /// The server is still there. It sends one whenever it has sent nothing
    /// else for its heartbeat interval, so a client can tell a quiet
    /// connection from a dead one.
    Heartbeat,
}

/// The result of dispatching a single RPC call, carried inside a
/// [`ReplyItem`].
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

/// A batch whose bytes are not laid out as the [byte layout](self#byte-layout)
/// says, or that cannot be laid out that way.
#[derive(Debug)]
pub struct FrameError {
    calls: Vec<CallId>,
    reason: String,
}

impl FrameError {
    fn new(calls: Vec<CallId>, reason: impl Into<String>) -> Self {
        Self {
            calls,
            reason: reason.into(),
        }
    }

    /// The ids of the calls and replies in the batch that could be read, so
    /// each can be answered or failed rather than left waiting.
    pub fn calls(&self) -> &[CallId] {
        &self.calls
    }
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid frame: {}", self.reason)
    }
}

impl std::error::Error for FrameError {}

const HAS_ORIGIN: u8 = 1;
const HAS_COMMITTED: u8 = 2;

const KIND_REQUEST: u8 = 0;
const KIND_CALL: u8 = 1;
const KIND_REPLY: u8 = 2;
const KIND_EVENT: u8 = 3;
const KIND_CONTROL: u8 = 4;

const STATUS_OK: u8 = 0;
const STATUS_ERR: u8 = 1;
const STATUS_PROTOCOL_ERROR: u8 = 2;
const STATUS_SHUTTING_DOWN: u8 = 3;

const CONTROL_GOING_AWAY: u8 = 0;
const CONTROL_HEARTBEAT: u8 = 1;

/// A batch holding just a [`ControlItem::Heartbeat`], laid out as bytes.
/// Either side of a connection may send it.
pub fn heartbeat_bytes() -> Vec<u8> {
    HEARTBEAT.to_vec()
}

/// Whether `bytes` are a heartbeat as [`heartbeat_bytes`] lays it out. A
/// server checks this before reading a batch of requests, which cannot hold
/// one.
pub fn is_heartbeat(bytes: &[u8]) -> bool {
    bytes == HEARTBEAT
}

// The header with no origin and a count of one, then the item.
const HEARTBEAT: [u8; 7] = [0, 1, 0, 0, 0, KIND_CONTROL, CONTROL_HEARTBEAT];

impl Batch<RequestItem<Vec<u8>>> {
    /// The batch laid out as bytes. Fails if a service name is longer than
    /// `u16::MAX` bytes, or a count or a body does not fit in a `u32`.
    pub fn to_bytes(&self) -> Result<Vec<u8>, FrameError> {
        let mut out = Vec::new();
        self.write(&mut out)
            .map_err(|reason| FrameError::new(Vec::new(), reason))?;
        Ok(out)
    }

    fn write(&self, out: &mut Vec<u8>) -> Result<(), String> {
        write_header(self, out)?;
        for item in &self.items {
            match item.call {
                Some(call) => {
                    out.push(KIND_CALL);
                    write_call(call, out);
                }
                None => out.push(KIND_REQUEST),
            }
            let service_len = u16::try_from(item.service.len())
                .map_err(|_| format!("service name of {} bytes", item.service.len()))?;
            out.extend_from_slice(&item.method.to_le_bytes());
            out.extend_from_slice(&service_len.to_le_bytes());
            out.extend_from_slice(item.service.as_bytes());
            write_body(&item.body, out)?;
        }
        Ok(())
    }

    /// Reads a batch laid out by [`to_bytes`](Self::to_bytes).
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, FrameError> {
        let (origin, committed, raw) = read_batch(&bytes, Direction::Requests)?;
        let mut bodies = Bodies::new(bytes, raw.len());
        let items = raw
            .into_iter()
            .filter_map(|item| match item {
                Raw::Request {
                    call,
                    service,
                    method,
                    body,
                } => Some(RequestItem {
                    call,
                    service,
                    method,
                    body: bodies.take(body),
                }),
                // `read_batch` refuses the others among requests.
                _ => None,
            })
            .collect();
        Ok(Self {
            origin,
            committed,
            items,
        })
    }
}

impl Batch<OutputItem<Vec<u8>>> {
    /// The batch laid out as bytes. Fails if a count or a body does not fit
    /// in a `u32`.
    pub fn to_bytes(&self) -> Result<Vec<u8>, FrameError> {
        let mut out = Vec::new();
        self.write(&mut out)
            .map_err(|reason| FrameError::new(Vec::new(), reason))?;
        Ok(out)
    }

    fn write(&self, out: &mut Vec<u8>) -> Result<(), String> {
        write_header(self, out)?;
        for item in &self.items {
            match item {
                OutputItem::Reply(reply) => {
                    out.push(KIND_REPLY);
                    write_call(reply.call, out);
                    let (status, body): (u8, &[u8]) = match &reply.payload {
                        WireResponse::Ok(body) => (STATUS_OK, body),
                        WireResponse::Err(body) => (STATUS_ERR, body),
                        WireResponse::ProtocolError(msg) => (STATUS_PROTOCOL_ERROR, msg.as_bytes()),
                        WireResponse::ShuttingDown => (STATUS_SHUTTING_DOWN, &[]),
                    };
                    out.push(status);
                    write_body(body, out)?;
                }
                OutputItem::Event(event) => {
                    out.push(KIND_EVENT);
                    out.extend_from_slice(&event.method.to_le_bytes());
                    write_body(&event.body, out)?;
                }
                OutputItem::Control(control) => {
                    let code = match control {
                        ControlItem::GoingAway => CONTROL_GOING_AWAY,
                        ControlItem::Heartbeat => CONTROL_HEARTBEAT,
                    };
                    out.extend_from_slice(&[KIND_CONTROL, code]);
                }
            }
        }
        Ok(())
    }

    /// Reads a batch laid out by [`to_bytes`](Self::to_bytes).
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, FrameError> {
        let (origin, committed, raw) = read_batch(&bytes, Direction::Outputs)?;
        let mut bodies = Bodies::new(bytes, raw.len());
        let items = raw
            .into_iter()
            .filter_map(|item| match item {
                Raw::Reply { call, payload } => {
                    let payload = match payload {
                        WireResponse::Ok(body) => WireResponse::Ok(bodies.take(body)),
                        WireResponse::Err(body) => WireResponse::Err(bodies.take(body)),
                        WireResponse::ProtocolError(msg) => WireResponse::ProtocolError(msg),
                        WireResponse::ShuttingDown => WireResponse::ShuttingDown,
                    };
                    Some(OutputItem::Reply(ReplyItem { call, payload }))
                }
                Raw::Event { method, body } => Some(OutputItem::Event(EventItem {
                    method,
                    body: bodies.take(body),
                })),
                Raw::Control(control) => Some(OutputItem::Control(control)),
                // `read_batch` refuses requests among outputs.
                Raw::Request { .. } => None,
            })
            .collect();
        Ok(Self {
            origin,
            committed,
            items,
        })
    }
}

fn write_header<I>(batch: &Batch<I>, out: &mut Vec<u8>) -> Result<(), String> {
    let mut flags = 0;
    if batch.origin.is_some() {
        flags |= HAS_ORIGIN;
    }
    if batch.committed.is_some() {
        flags |= HAS_COMMITTED;
    }
    out.push(flags);
    if let Some(origin) = batch.origin {
        out.extend_from_slice(&origin.stream.to_le_bytes());
        out.extend_from_slice(&origin.position.to_le_bytes());
    }
    if let Some(committed) = batch.committed {
        out.extend_from_slice(&committed.to_le_bytes());
    }
    let count =
        u32::try_from(batch.items.len()).map_err(|_| format!("{} items", batch.items.len()))?;
    out.extend_from_slice(&count.to_le_bytes());
    Ok(())
}

fn write_call(call: CallId, out: &mut Vec<u8>) {
    out.extend_from_slice(&call.session.to_le_bytes());
    out.extend_from_slice(&call.number.to_le_bytes());
}

fn write_body(body: &[u8], out: &mut Vec<u8>) -> Result<(), String> {
    let len = u32::try_from(body.len()).map_err(|_| format!("a body of {} bytes", body.len()))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(body);
    Ok(())
}

#[derive(Clone, Copy)]
enum Direction {
    Requests,
    Outputs,
}

/// An item read from a batch, its body still a range of the batch's bytes.
enum Raw {
    Request {
        call: Option<CallId>,
        service: String,
        method: u32,
        body: Range<usize>,
    },
    Reply {
        call: CallId,
        payload: WireResponse<Range<usize>>,
    },
    Event {
        method: u32,
        body: Range<usize>,
    },
    Control(ControlItem),
}

type RawBatch = (Option<Origin>, Option<u64>, Vec<Raw>);

/// Reads a batch's header and items, refusing items that don't travel in
/// `direction`. A failure keeps the call ids read so far.
fn read_batch(bytes: &[u8], direction: Direction) -> Result<RawBatch, FrameError> {
    let mut calls = Vec::new();
    let mut reader = Reader { bytes, pos: 0 };
    read_raw(&mut reader, direction, &mut calls).map_err(|reason| FrameError::new(calls, reason))
}

fn read_raw(
    r: &mut Reader<'_>,
    direction: Direction,
    calls: &mut Vec<CallId>,
) -> Result<RawBatch, String> {
    let flags = r.u8("a batch header")?;
    if flags & !(HAS_ORIGIN | HAS_COMMITTED) != 0 {
        return Err(format!("unknown batch flags {flags:#04x}"));
    }
    let origin = if flags & HAS_ORIGIN != 0 {
        Some(Origin {
            stream: r.u64("an origin stream")?,
            position: r.u64("an origin position")?,
        })
    } else {
        None
    };
    let committed = if flags & HAS_COMMITTED != 0 {
        Some(r.u64("a committed position")?)
    } else {
        None
    };
    let count = r.u32("an item count")?;
    let mut items = Vec::new();
    for _ in 0..count {
        let kind = r.u8("an item kind")?;
        let item = match (direction, kind) {
            (Direction::Requests, KIND_REQUEST | KIND_CALL) => {
                let call = if kind == KIND_CALL {
                    let call = r.call()?;
                    calls.push(call);
                    Some(call)
                } else {
                    None
                };
                let method = r.u32("a method index")?;
                let service_len = r.u16("a service name length")?;
                let service = r.slice(usize::from(service_len), "its service name")?;
                let service = std::str::from_utf8(&r.bytes[service])
                    .map_err(|_| "the service name is not UTF-8")?
                    .to_string();
                Raw::Request {
                    call,
                    service,
                    method,
                    body: r.body()?,
                }
            }
            (Direction::Outputs, KIND_REPLY) => {
                let call = r.call()?;
                calls.push(call);
                // Each payload has one encoding, so a reply re-encodes to the
                // bytes it was read from.
                let payload = match r.u8("a status")? {
                    STATUS_OK => WireResponse::Ok(r.body()?),
                    STATUS_ERR => WireResponse::Err(r.body()?),
                    STATUS_PROTOCOL_ERROR => {
                        let msg = r.body()?;
                        let msg = std::str::from_utf8(&r.bytes[msg])
                            .map_err(|_| "the protocol error message is not UTF-8")?;
                        WireResponse::ProtocolError(msg.to_string())
                    }
                    STATUS_SHUTTING_DOWN => {
                        if !r.body()?.is_empty() {
                            return Err("a body on a shutting-down reply".into());
                        }
                        WireResponse::ShuttingDown
                    }
                    other => return Err(format!("unknown status {other}")),
                };
                Raw::Reply { call, payload }
            }
            (Direction::Outputs, KIND_EVENT) => Raw::Event {
                method: r.u32("a method index")?,
                body: r.body()?,
            },
            (Direction::Outputs, KIND_CONTROL) => match r.u8("a control code")? {
                CONTROL_GOING_AWAY => Raw::Control(ControlItem::GoingAway),
                CONTROL_HEARTBEAT => Raw::Control(ControlItem::Heartbeat),
                other => return Err(format!("unknown control code {other}")),
            },
            (Direction::Requests, KIND_REPLY | KIND_EVENT | KIND_CONTROL) => {
                return Err(format!("an item of kind {kind} among requests"));
            }
            (Direction::Outputs, KIND_REQUEST | KIND_CALL) => {
                return Err(format!("an item of kind {kind} among outputs"));
            }
            (_, other) => return Err(format!("unknown item kind {other}")),
        };
        items.push(item);
    }
    let left = r.bytes.len() - r.pos;
    if left > 0 {
        return Err(format!("{left} bytes after its last item"));
    }
    Ok((origin, committed, items))
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl Reader<'_> {
    /// The range of the next `len` bytes, which it moves past.
    fn slice(&mut self, len: usize, what: &str) -> Result<Range<usize>, String> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|&end| end <= self.bytes.len())
            .ok_or_else(|| format!("too short for {what}"))?;
        let range = self.pos..end;
        self.pos = end;
        Ok(range)
    }

    fn array<const N: usize>(&mut self, what: &str) -> Result<[u8; N], String> {
        let range = self.slice(N, what)?;
        let mut array = [0; N];
        array.copy_from_slice(&self.bytes[range]);
        Ok(array)
    }

    fn u8(&mut self, what: &str) -> Result<u8, String> {
        self.array::<1>(what).map(|[b]| b)
    }

    fn u16(&mut self, what: &str) -> Result<u16, String> {
        self.array(what).map(u16::from_le_bytes)
    }

    fn u32(&mut self, what: &str) -> Result<u32, String> {
        self.array(what).map(u32::from_le_bytes)
    }

    fn u64(&mut self, what: &str) -> Result<u64, String> {
        self.array(what).map(u64::from_le_bytes)
    }

    fn call(&mut self) -> Result<CallId, String> {
        Ok(CallId {
            session: self.u64("a session")?,
            number: self.u64("a call number")?,
        })
    }

    fn body(&mut self) -> Result<Range<usize>, String> {
        let len = self.u32("a body length")?;
        let len = usize::try_from(len).map_err(|_| "a body too large for this platform")?;
        self.slice(len, "its body")
    }
}

/// Hands out the bodies of a batch's items, reusing the batch's buffer when
/// it holds a single item.
struct Bodies {
    bytes: Vec<u8>,
    reuse: bool,
}

impl Bodies {
    fn new(bytes: Vec<u8>, items: usize) -> Self {
        Self {
            bytes,
            reuse: items == 1,
        }
    }

    fn take(&mut self, range: Range<usize>) -> Vec<u8> {
        if self.reuse {
            let mut body = std::mem::take(&mut self.bytes);
            body.truncate(range.end);
            body.drain(..range.start);
            body
        } else {
            self.bytes[range].to_vec()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CALL: CallId = CallId {
        session: 0x0102_0304_0506_0708,
        number: 42,
    };

    fn request(call: Option<CallId>, body: &[u8]) -> RequestItem<Vec<u8>> {
        RequestItem {
            call,
            service: "Svc".into(),
            method: 3,
            body: body.to_vec(),
        }
    }

    /// Generators of well-formed batches and their parts.
    pub(super) mod arbitrary {
        use super::super::*;
        use hegel::generators::{self as gs, PrintableGenerator};

        pub fn call_ids() -> impl PrintableGenerator<CallId> {
            hegel::compose!(|tc| {
                CallId {
                    session: tc.draw(gs::integers()),
                    number: tc.draw(gs::integers()),
                }
            })
        }

        pub fn bodies() -> impl PrintableGenerator<Vec<u8>> {
            gs::vecs(gs::integers::<u8>()).max_size(64)
        }

        /// At most 4 bytes a character, so well within the `u16` limit.
        pub fn service_names() -> impl PrintableGenerator<String> {
            gs::text().max_size(32)
        }

        pub fn requests() -> impl PrintableGenerator<RequestItem<Vec<u8>>> {
            hegel::compose!(|tc| {
                RequestItem {
                    call: tc.draw(gs::optional(call_ids())),
                    service: tc.draw(service_names()),
                    method: tc.draw(gs::integers()),
                    body: tc.draw(bodies()),
                }
            })
        }

        pub fn responses() -> impl PrintableGenerator<WireResponse<Vec<u8>>> {
            hegel::compose!(|tc| {
                match tc.draw(gs::integers::<u8>().max_value(3)) {
                    0 => WireResponse::Ok(tc.draw(bodies())),
                    1 => WireResponse::Err(tc.draw(bodies())),
                    2 => WireResponse::ProtocolError(tc.draw(gs::text().max_size(32))),
                    _ => WireResponse::ShuttingDown,
                }
            })
        }

        pub fn outputs() -> impl PrintableGenerator<OutputItem<Vec<u8>>> {
            hegel::compose!(|tc| {
                match tc.draw(gs::integers::<u8>().max_value(3)) {
                    0 => OutputItem::Reply(ReplyItem {
                        call: tc.draw(call_ids()),
                        payload: tc.draw(responses()),
                    }),
                    1 => OutputItem::Event(EventItem {
                        method: tc.draw(gs::integers()),
                        body: tc.draw(bodies()),
                    }),
                    2 => OutputItem::Control(ControlItem::GoingAway),
                    _ => OutputItem::Control(ControlItem::Heartbeat),
                }
            })
        }

        /// Batches with or without an origin and a committed position, and
        /// zero to several items.
        pub fn batches<I, G>(items: G) -> impl PrintableGenerator<Batch<I>>
        where
            I: fmt::Debug,
            G: PrintableGenerator<I> + Send + Sync,
        {
            let items = gs::vecs(items).max_size(8);
            hegel::compose!(|tc| {
                Batch {
                    origin: tc.draw(gs::optional(hegel::compose!(|tc| {
                        Origin {
                            stream: tc.draw(gs::integers()),
                            position: tc.draw(gs::integers()),
                        }
                    }))),
                    committed: tc.draw(gs::optional(gs::integers())),
                    items: tc.draw(&items),
                }
            })
        }
    }

    // Batches and items have no `PartialEq`: these compare them field by
    // field without adding one to the public API.
    mod round_trip {
        use super::super::*;
        use super::arbitrary;
        use hegel::TestCase;
        use hegel::generators as gs;

        #[derive(Debug, PartialEq)]
        enum Output<'a> {
            Ok(CallId, &'a [u8]),
            Err(CallId, &'a [u8]),
            ProtocolError(CallId, &'a str),
            ShuttingDown(CallId),
            Event(u32, &'a [u8]),
            GoingAway,
            Heartbeat,
        }

        fn output(item: &OutputItem<Vec<u8>>) -> Output<'_> {
            match item {
                OutputItem::Reply(ReplyItem { call, payload }) => match payload {
                    WireResponse::Ok(body) => Output::Ok(*call, body),
                    WireResponse::Err(body) => Output::Err(*call, body),
                    WireResponse::ProtocolError(msg) => Output::ProtocolError(*call, msg),
                    WireResponse::ShuttingDown => Output::ShuttingDown(*call),
                },
                OutputItem::Event(EventItem { method, body }) => Output::Event(*method, body),
                OutputItem::Control(ControlItem::GoingAway) => Output::GoingAway,
                OutputItem::Control(ControlItem::Heartbeat) => Output::Heartbeat,
            }
        }

        fn request(item: &RequestItem<Vec<u8>>) -> (Option<CallId>, &str, u32, &[u8]) {
            (item.call, &item.service, item.method, &item.body)
        }

        fn assert_same<'a, I, T: fmt::Debug + PartialEq>(
            read: &'a Batch<I>,
            sent: &'a Batch<I>,
            fields: impl Fn(&'a I) -> T,
        ) {
            assert_eq!(read.origin, sent.origin);
            assert_eq!(read.committed, sent.committed);
            let read: Vec<_> = read.items.iter().map(&fields).collect();
            let sent: Vec<_> = sent.items.iter().map(&fields).collect();
            assert_eq!(read, sent);
        }

        #[hegel::test]
        fn requests(tc: TestCase) {
            let batch = tc.draw(arbitrary::batches(arbitrary::requests()));
            let read = Batch::<RequestItem<Vec<u8>>>::from_bytes(batch.to_bytes().unwrap());
            assert_same(&read.unwrap(), &batch, request);
        }

        #[hegel::test]
        fn outputs(tc: TestCase) {
            let batch = tc.draw(arbitrary::batches(arbitrary::outputs()));
            let read = Batch::<OutputItem<Vec<u8>>>::from_bytes(batch.to_bytes().unwrap());
            assert_same(&read.unwrap(), &batch, output);
        }

        /// A service name round-trips up to `u16::MAX` bytes, and past that
        /// the whole batch is refused rather than the name truncated,
        /// whichever item it is in.
        #[hegel::test]
        fn service_names_up_to_the_limit(tc: TestCase) {
            let mut batch = tc.draw(arbitrary::batches(arbitrary::requests()));
            tc.assume(!batch.items.is_empty());
            let at = tc.draw(gs::integers::<usize>().max_value(batch.items.len() - 1));
            let limit = usize::from(u16::MAX);
            let len = tc.draw(
                gs::integers::<usize>()
                    .min_value(limit - 4)
                    .max_value(limit + 4),
            );
            // Characters of every UTF-8 width, so the limit is in bytes and
            // not characters.
            let unit = tc.draw(gs::sampled_from(vec!["a", "é", "€", "𝄞"]));
            let name = unit.repeat(len.div_ceil(unit.len()));
            batch.items[at].service = name;
            let len = batch.items[at].service.len();

            match batch.to_bytes() {
                Ok(bytes) => {
                    assert!(len <= limit, "a name of {len} bytes was encoded");
                    let read = Batch::<RequestItem<Vec<u8>>>::from_bytes(bytes).unwrap();
                    assert_same(&read, &batch, request);
                }
                Err(err) => {
                    assert!(len > limit, "a name of {len} bytes was refused: {err}");
                    assert_eq!(err.calls(), []);
                }
            }
        }
    }

    #[test]
    fn requests_round_trip() {
        for call in [Some(CALL), None] {
            let bytes = Batch::of(request(call, &[1, 2, 3])).to_bytes().unwrap();
            let read = Batch::<RequestItem<Vec<u8>>>::from_bytes(bytes).unwrap();
            let [item] = &read.items[..] else {
                panic!("got {read:?}")
            };
            assert_eq!(item.call, call);
            assert_eq!(item.service, "Svc");
            assert_eq!(item.method, 3);
            assert_eq!(item.body, [1, 2, 3]);
        }
    }

    #[test]
    fn batches_keep_their_origin_and_every_item() {
        let batch = Batch {
            origin: Some(Origin {
                stream: 7,
                position: 1 << 40,
            }),
            committed: Some(99),
            items: vec![request(Some(CALL), b"one"), request(None, b"two")],
        };
        let read = Batch::<RequestItem<Vec<u8>>>::from_bytes(batch.to_bytes().unwrap()).unwrap();
        assert_eq!(read.origin, batch.origin);
        assert_eq!(read.committed, Some(99));
        let bodies: Vec<_> = read.items.iter().map(|item| &item.body[..]).collect();
        assert_eq!(bodies, [b"one", b"two"]);
    }

    #[test]
    fn outputs_round_trip() {
        let payloads = [
            WireResponse::Ok(vec![1]),
            WireResponse::Err(vec![2]),
            WireResponse::ProtocolError("boom".into()),
            WireResponse::ShuttingDown,
        ];
        let mut items: Vec<_> = payloads
            .into_iter()
            .map(|payload| {
                OutputItem::Reply(ReplyItem {
                    call: CALL,
                    payload,
                })
            })
            .collect();
        items.push(OutputItem::Event(EventItem {
            method: 5,
            body: vec![9, 9],
        }));
        items.push(OutputItem::Control(ControlItem::GoingAway));
        items.push(OutputItem::Control(ControlItem::Heartbeat));
        let batch = Batch {
            origin: None,
            committed: None,
            items,
        };
        let expected = format!("{:?}", batch.items);
        let read = Batch::<OutputItem<Vec<u8>>>::from_bytes(batch.to_bytes().unwrap()).unwrap();
        assert_eq!(format!("{:?}", read.items), expected);
    }

    #[test]
    fn a_short_request_keeps_its_call_id() {
        let mut bytes = Batch::of(request(Some(CALL), b"body")).to_bytes().unwrap();
        bytes.truncate(bytes.len() - 2);
        let err = Batch::<RequestItem<Vec<u8>>>::from_bytes(bytes).unwrap_err();
        assert_eq!(err.calls(), [CALL]);

        let err =
            Batch::<RequestItem<Vec<u8>>>::from_bytes(vec![0, 1, 0, 0, 0, 1, 42]).unwrap_err();
        assert_eq!(err.calls(), []);
    }

    #[test]
    fn a_failed_batch_keeps_the_calls_read_before_it_failed() {
        let other = CallId { number: 43, ..CALL };
        let batch = Batch {
            origin: None,
            committed: None,
            items: vec![request(Some(CALL), b"ok"), request(Some(other), b"cut")],
        };
        let mut bytes = batch.to_bytes().unwrap();
        bytes.truncate(bytes.len() - 1);
        let err = Batch::<RequestItem<Vec<u8>>>::from_bytes(bytes).unwrap_err();
        assert_eq!(err.calls(), [CALL, other]);
    }

    #[test]
    fn a_service_name_running_past_the_end_is_refused() {
        let mut bytes = vec![0, 1, 0, 0, 0, KIND_REQUEST, 0, 0, 0, 0, 9, 0];
        bytes.extend_from_slice(b"Svc");
        assert!(Batch::<RequestItem<Vec<u8>>>::from_bytes(bytes).is_err());
    }

    #[test]
    fn an_unknown_status_keeps_the_reply_call_id() {
        let reply = OutputItem::Reply(ReplyItem {
            call: CALL,
            payload: WireResponse::Ok(vec![]),
        });
        let mut bytes = Batch::of(reply).to_bytes().unwrap();
        // The status follows the batch header (5 bytes), kind and call id.
        bytes[5 + 1 + 16] = 9;
        let err = Batch::<OutputItem<Vec<u8>>>::from_bytes(bytes).unwrap_err();
        assert_eq!(err.calls(), [CALL]);
    }

    /// Replies with more than one encoding of the same payload are refused.
    #[test]
    fn a_reply_payload_has_one_encoding() {
        let reply = |payload| {
            Batch::of(OutputItem::Reply(ReplyItem {
                call: CALL,
                payload,
            }))
            .to_bytes()
            .unwrap()
        };
        // The status follows the batch header (5 bytes), kind and call id.
        let status = 5 + 1 + 16;

        let mut not_utf8 = reply(WireResponse::ProtocolError("x".into()));
        *not_utf8.last_mut().unwrap() = 0xFF;
        let err = Batch::<OutputItem<Vec<u8>>>::from_bytes(not_utf8).unwrap_err();
        assert_eq!(err.calls(), [CALL]);

        let mut shutting_down_with_body = reply(WireResponse::Ok(vec![1]));
        shutting_down_with_body[status] = STATUS_SHUTTING_DOWN;
        let err = Batch::<OutputItem<Vec<u8>>>::from_bytes(shutting_down_with_body).unwrap_err();
        assert_eq!(err.calls(), [CALL]);
    }

    #[test]
    fn items_travel_one_way() {
        let control = Batch::of(OutputItem::<Vec<u8>>::Control(ControlItem::GoingAway));
        let err = Batch::<RequestItem<Vec<u8>>>::from_bytes(control.to_bytes().unwrap());
        assert!(err.is_err());

        let request = Batch::of(request(None, b"")).to_bytes().unwrap();
        assert!(Batch::<OutputItem<Vec<u8>>>::from_bytes(request).is_err());
    }

    /// A heartbeat reads as one among outputs. Among requests it is
    /// recognised by its bytes, and is no batch of requests.
    #[test]
    fn heartbeats_travel_both_ways() {
        let read = Batch::<OutputItem<Vec<u8>>>::from_bytes(heartbeat_bytes()).unwrap();
        assert!(matches!(
            read.items[..],
            [OutputItem::Control(ControlItem::Heartbeat)]
        ));

        assert!(is_heartbeat(&heartbeat_bytes()));
        assert!(Batch::<RequestItem<Vec<u8>>>::from_bytes(heartbeat_bytes()).is_err());
    }

    #[test]
    fn trailing_bytes_are_refused() {
        let mut bytes = Batch::of(request(None, b"")).to_bytes().unwrap();
        bytes.push(0);
        assert!(Batch::<RequestItem<Vec<u8>>>::from_bytes(bytes).is_err());
    }

    /// Decoding bytes a peer could send: garbage, and valid batches with a
    /// few edits, which get past the header checks.
    mod arbitrary_bytes {
        use super::*;
        use hegel::TestCase;
        use hegel::generators as gs;

        /// Requests decode without panicking, re-encode to exactly the bytes
        /// they were read from, and on failure name only calls in the input.
        #[hegel::test(test_cases = 1000)]
        fn request_bytes(tc: TestCase) {
            check::<RequestItem<Vec<u8>>>(&tc);
        }

        /// As `request_bytes`, for a server's outputs.
        #[hegel::test(test_cases = 1000)]
        fn output_bytes(tc: TestCase) {
            check::<OutputItem<Vec<u8>>>(&tc);
        }

        /// Lets each property run on requests and outputs alike.
        trait Item: Sized + fmt::Debug {
            fn draw(tc: &TestCase) -> Self;
            fn call(&self) -> Option<CallId>;
            fn encode(batch: &Batch<Self>) -> Vec<u8>;
            fn decode(bytes: Vec<u8>) -> Result<Batch<Self>, FrameError>;
        }

        impl Item for RequestItem<Vec<u8>> {
            fn draw(tc: &TestCase) -> Self {
                RequestItem {
                    call: tc.draw(gs::booleans()).then(|| draw_call(tc)),
                    service: tc.draw(gs::text().max_size(8)),
                    method: tc.draw(gs::integers()),
                    body: draw_body(tc),
                }
            }

            fn call(&self) -> Option<CallId> {
                self.call
            }

            fn encode(batch: &Batch<Self>) -> Vec<u8> {
                batch.to_bytes().unwrap()
            }

            fn decode(bytes: Vec<u8>) -> Result<Batch<Self>, FrameError> {
                Batch::<Self>::from_bytes(bytes)
            }
        }

        impl Item for OutputItem<Vec<u8>> {
            fn draw(tc: &TestCase) -> Self {
                let reply = |payload| {
                    OutputItem::Reply(ReplyItem {
                        call: draw_call(tc),
                        payload,
                    })
                };
                match tc.draw(gs::integers::<u8>().max_value(6)) {
                    0 => reply(WireResponse::Ok(draw_body(tc))),
                    1 => reply(WireResponse::Err(draw_body(tc))),
                    2 => reply(WireResponse::ProtocolError(tc.draw(gs::text().max_size(8)))),
                    3 => reply(WireResponse::ShuttingDown),
                    4 => OutputItem::Event(EventItem {
                        method: tc.draw(gs::integers()),
                        body: draw_body(tc),
                    }),
                    5 => OutputItem::Control(ControlItem::GoingAway),
                    _ => OutputItem::Control(ControlItem::Heartbeat),
                }
            }

            fn call(&self) -> Option<CallId> {
                match self {
                    OutputItem::Reply(reply) => Some(reply.call),
                    _ => None,
                }
            }

            fn encode(batch: &Batch<Self>) -> Vec<u8> {
                batch.to_bytes().unwrap()
            }

            fn decode(bytes: Vec<u8>) -> Result<Batch<Self>, FrameError> {
                Batch::<Self>::from_bytes(bytes)
            }
        }

        fn draw_call(tc: &TestCase) -> CallId {
            CallId {
                session: tc.draw(gs::integers()),
                number: tc.draw(gs::integers()),
            }
        }

        fn draw_body(tc: &TestCase) -> Vec<u8> {
            tc.draw(gs::binary().max_size(8))
        }

        struct Input {
            bytes: Vec<u8>,
            /// The calls of a valid batch that lie wholly before its first
            /// edit, so the decoder must read them.
            intact: Vec<CallId>,
            /// The only edit cut the batch short, so `intact` are all the
            /// calls the decoder can read.
            truncated: bool,
        }

        fn draw_input<I: Item>(tc: &TestCase) -> Input {
            let unknown = |bytes| Input {
                bytes,
                intact: Vec::new(),
                truncated: false,
            };
            match tc.draw(gs::integers::<u8>().max_value(9)) {
                0 => return unknown(tc.draw(gs::binary().max_size(64))),
                1..5 => return unknown(draw_shaped(tc)),
                _ => {}
            }
            let (mut bytes, calls) = draw_valid::<I>(tc);
            let edits = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
            let mut first = bytes.len();
            let mut truncated = false;
            for _ in 0..edits {
                let len = bytes.len();
                let at = tc.draw(gs::integers::<usize>().max_value(len));
                let kind = tc.draw(gs::integers::<u8>().max_value(3));
                match kind {
                    // Kinds, statuses, flags and most lengths are small.
                    0 if at < len => {
                        bytes[at] = if tc.draw(gs::booleans()) {
                            tc.draw(gs::integers::<u8>().max_value(4))
                        } else {
                            tc.draw(gs::integers())
                        }
                    }
                    1 => bytes.truncate(at),
                    2 => {
                        let extra = tc.draw(gs::binary().max_size(8));
                        bytes.splice(at..at, extra);
                    }
                    _ => {
                        let n = tc.draw(gs::integers::<usize>().max_value(len - at));
                        bytes.drain(at..at + n);
                    }
                }
                first = first.min(at);
                truncated = edits == 1 && kind == 1 && at < len;
            }
            let intact = calls
                .into_iter()
                .filter(|&(end, _)| end <= first)
                .map(|(_, call)| call)
                .collect();
            Input {
                bytes,
                intact,
                truncated,
            }
        }

        /// Bytes laid out field by field as a batch, of either direction, but
        /// with each tag, status and length drawn on its own, so that fields
        /// disagree with each other in ways few byte edits would reach.
        fn draw_shaped(tc: &TestCase) -> Vec<u8> {
            let small = |max: u8| tc.draw(gs::integers::<u8>().max_value(max));
            let any = |out: &mut Vec<u8>, n: usize| {
                out.extend(tc.draw(gs::binary().min_size(n).max_size(n)));
            };
            let lied = |honest: usize| {
                if tc.draw(gs::weighted_booleans(0.1)) {
                    usize::from(small(10))
                } else {
                    honest
                }
            };
            let body = |out: &mut Vec<u8>| {
                let data = tc.draw(gs::binary().max_size(8));
                let len = u32::try_from(lied(data.len())).unwrap();
                out.extend_from_slice(&len.to_le_bytes());
                out.extend(data);
            };

            let mut out = Vec::new();
            let flags = small(4);
            out.push(flags);
            if flags & HAS_ORIGIN != 0 {
                any(&mut out, 16);
            }
            if flags & HAS_COMMITTED != 0 {
                any(&mut out, 8);
            }
            let items = usize::from(small(4));
            let count = u32::try_from(lied(items)).unwrap();
            out.extend_from_slice(&count.to_le_bytes());
            for _ in 0..items {
                let kind = small(5);
                out.push(kind);
                if matches!(kind, KIND_CALL | KIND_REPLY) {
                    any(&mut out, 16);
                }
                match kind {
                    KIND_REQUEST | KIND_CALL => {
                        any(&mut out, 4);
                        let service = if tc.draw(gs::booleans()) {
                            tc.draw(gs::text().max_size(4)).into_bytes()
                        } else {
                            tc.draw(gs::binary().max_size(4))
                        };
                        let len = u16::try_from(lied(service.len())).unwrap();
                        out.extend_from_slice(&len.to_le_bytes());
                        out.extend(service);
                        body(&mut out);
                    }
                    KIND_REPLY => {
                        out.push(small(4));
                        body(&mut out);
                    }
                    KIND_EVENT => {
                        any(&mut out, 4);
                        body(&mut out);
                    }
                    _ => out.push(small(1)),
                }
            }
            out
        }

        /// A valid batch's bytes, and each call id with the offset just past
        /// it.
        fn draw_valid<I: Item>(tc: &TestCase) -> (Vec<u8>, Vec<(usize, CallId)>) {
            let mut batch = Batch::<I> {
                origin: tc.draw(gs::booleans()).then(|| Origin {
                    stream: tc.draw(gs::integers()),
                    position: tc.draw(gs::integers()),
                }),
                committed: tc.draw(gs::optional(gs::integers())),
                items: Vec::new(),
            };
            let mut calls = Vec::new();
            for _ in 0..tc.draw(gs::integers::<usize>().max_value(4)) {
                let item = I::draw(tc);
                if let Some(call) = item.call() {
                    // The count has a fixed width, so the encoding so far ends
                    // where this item starts; its id follows its kind byte.
                    calls.push((I::encode(&batch).len() + 1 + 16, call));
                }
                batch.items.push(item);
            }
            (I::encode(&batch), calls)
        }

        fn check<I: Item>(tc: &TestCase) {
            let input = draw_input::<I>(tc);
            match I::decode(input.bytes.clone()) {
                Ok(batch) => {
                    assert!(!input.truncated, "accepted a cut batch: {batch:?}");
                    assert_eq!(I::encode(&batch), input.bytes, "accepted {batch:?}");
                }
                Err(err) => {
                    let calls = err.calls();
                    if input.truncated {
                        assert_eq!(calls, input.intact);
                    } else {
                        assert!(calls.starts_with(&input.intact), "{err}: {calls:?}");
                    }
                    assert!(occur_in_order(calls, &input.bytes), "{err}: {calls:?}");
                }
            }
        }

        /// Whether each call's id occurs in `bytes`, after the previous one's.
        fn occur_in_order(calls: &[CallId], bytes: &[u8]) -> bool {
            let mut rest = bytes;
            calls.iter().all(|call| {
                let mut id = [0; 16];
                id[..8].copy_from_slice(&call.session.to_le_bytes());
                id[8..].copy_from_slice(&call.number.to_le_bytes());
                match rest.windows(16).position(|window| window == id) {
                    Some(at) => {
                        rest = &rest[at + 16..];
                        true
                    }
                    None => false,
                }
            })
        }
    }
}
