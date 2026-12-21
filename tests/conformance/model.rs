//! The operations the suite draws, and what a transport with given
//! capabilities should do with each.

// `DefaultGenerator` builds an enum's generator from one per variant.
#![allow(clippy::too_many_arguments)]

use super::service::{Entry, KitchenSinkRequest, KitchenSinkResponse, answers};
use super::{Caps, Delivery, OVERSIZED, Panics};
use hegel::DefaultGenerator;
use lateen::ServiceRequest;
use std::fmt::Debug;

/// A call to one of the kitchen sink's methods.
#[derive(Debug, Clone, PartialEq, DefaultGenerator)]
pub enum Call {
    Halve(u32),
    Shout(String),
    Negate(i64),
    Reverse(Vec<u8>),
    Sum(u16, u16),
    Note(u32),
    Ping,
    Count,
    Blob(u16),
    Boom(u32),
}

/// The index of `shout`, which the strays send bytes that aren't text.
pub const SHOUT: u32 = 1;

impl Call {
    pub fn request(&self) -> KitchenSinkRequest {
        match self.clone() {
            Self::Halve(n) => KitchenSinkRequest::Halve(n),
            Self::Shout(text) => KitchenSinkRequest::Shout(text),
            Self::Negate(n) => KitchenSinkRequest::Negate(n),
            Self::Reverse(bytes) => KitchenSinkRequest::Reverse(bytes),
            Self::Sum(a, b) => KitchenSinkRequest::Sum((a, b)),
            Self::Note(n) => KitchenSinkRequest::Note(n),
            Self::Ping => KitchenSinkRequest::Ping,
            Self::Count => KitchenSinkRequest::Count,
            Self::Blob(len) => KitchenSinkRequest::Blob(len.into()),
            Self::Boom(n) => KitchenSinkRequest::Boom(n),
        }
    }

    pub fn from_request(request: KitchenSinkRequest) -> Self {
        match request {
            KitchenSinkRequest::Halve(n) => Self::Halve(n),
            KitchenSinkRequest::Shout(text) => Self::Shout(text),
            KitchenSinkRequest::Negate(n) => Self::Negate(n),
            KitchenSinkRequest::Reverse(bytes) => Self::Reverse(bytes),
            KitchenSinkRequest::Sum((a, b)) => Self::Sum(a, b),
            KitchenSinkRequest::Note(n) => Self::Note(n),
            KitchenSinkRequest::Ping => Self::Ping,
            KitchenSinkRequest::Count => Self::Count,
            KitchenSinkRequest::Blob(len) => {
                Self::Blob(u16::try_from(len).expect("a blob length drawn as u16"))
            }
            KitchenSinkRequest::Boom(n) => Self::Boom(n),
        }
    }

    pub fn method(&self) -> &'static str {
        Model::entry(self).0
    }
}

/// A reply to one of the kitchen sink's methods.
#[derive(Debug, Clone, PartialEq, DefaultGenerator)]
pub enum Reply {
    Halved(u32),
    Odd(String),
    Shouted(String),
    OddLength(u32),
    Negated(i64),
    Reversed(Vec<u8>),
    Sum(u32),
    Noted,
    Pong,
    Count(u64),
    Blob(String),
    Boom(u32),
}

impl Reply {
    pub fn response(&self) -> KitchenSinkResponse {
        use KitchenSinkResponse as R;
        match self.clone() {
            Self::Halved(n) => R::Halve(Ok(n)),
            Self::Odd(e) => R::Halve(Err(e)),
            Self::Shouted(text) => R::Shout(Ok(text)),
            Self::OddLength(len) => R::Shout(Err(len)),
            Self::Negated(n) => R::Negate(n),
            Self::Reversed(bytes) => R::Reverse(bytes),
            Self::Sum(n) => R::Sum(n),
            Self::Noted => R::Note(()),
            Self::Pong => R::Ping(()),
            Self::Count(n) => R::Count(n),
            Self::Blob(text) => R::Blob(text),
            Self::Boom(n) => R::Boom(n),
        }
    }

    pub fn from_response(response: KitchenSinkResponse) -> Self {
        use KitchenSinkResponse as R;
        match response {
            R::Halve(Ok(n)) => Self::Halved(n),
            R::Halve(Err(e)) => Self::Odd(e),
            R::Shout(Ok(text)) => Self::Shouted(text),
            R::Shout(Err(len)) => Self::OddLength(len),
            R::Negate(n) => Self::Negated(n),
            R::Reverse(bytes) => Self::Reversed(bytes),
            R::Sum(n) => Self::Sum(n),
            R::Note(()) => Self::Noted,
            R::Ping(()) => Self::Pong,
            R::Count(n) => Self::Count(n),
            R::Blob(text) => Self::Blob(text),
            R::Boom(n) => Self::Boom(n),
        }
    }

    /// The index of the method this replies to.
    pub fn method_index(&self) -> u32 {
        let method = match self {
            Self::Halved(_) | Self::Odd(_) => "halve",
            Self::Shouted(_) | Self::OddLength(_) => "shout",
            Self::Negated(_) => "negate",
            Self::Reversed(_) => "reverse",
            Self::Sum(_) => "sum",
            Self::Noted => "note",
            Self::Pong => "ping",
            Self::Count(_) => "count",
            Self::Blob(_) => "blob",
            Self::Boom(_) => "boom",
        };
        let index = KitchenSinkRequest::METHODS
            .iter()
            .position(|&m| m == method);
        index.expect("a method of the kitchen sink") as u32
    }
}

/// A call the server can't answer as the client expects.
#[derive(Debug, Clone, DefaultGenerator)]
pub enum Stray {
    /// A service the transport doesn't serve.
    UnknownService,
    /// `halve`, from a client that thinks it can't fail.
    AssumesInfallible(u32),
    /// `shout`, with bytes that aren't text: they always end in `0xff`.
    Undecodable(Vec<u8>),
    /// `negate`, from a client that reads its reply as another type.
    Misread(i64),
    /// A method the service doesn't have.
    UnknownMethod(u32),
}

/// A request sent with `EncodedTransport::call_encoded`, which only encoded
/// transports run.
#[derive(Debug, Clone, DefaultGenerator)]
pub enum Raw {
    UnknownService,
    /// The method this many places past the service's last one.
    UnknownMethod(u16),
    /// `shout`, with bytes that aren't text.
    Undecodable(Vec<u8>),
}

#[derive(Debug, Clone, DefaultGenerator)]
pub enum Op {
    Call(Call),
    Stray(Stray),
    Raw(Raw),
    /// Sends each call fire-and-forget, then flushes.
    Forget(Vec<Call>),
    ForgetStray(Stray),
    /// `blob`, with a reply as large as the transport's limit.
    Oversized,
}

/// What a call gave its caller, with values as their `Debug`.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Ok(String),
    Service(String),
    Protocol(String),
    Serialization,
    Transport(String),
    /// The call's future panicked.
    Panicked,
}

impl Outcome {
    pub fn of<T: Debug, E: Debug>(result: Result<T, lateen::CallError<E>>) -> Self {
        use lateen::CallError;
        match result {
            Ok(value) => Self::Ok(format!("{value:?}")),
            Err(CallError::Service(e)) => Self::Service(format!("{e:?}")),
            Err(CallError::Protocol(msg)) => Self::Protocol(msg),
            Err(CallError::Serialization(_)) => Self::Serialization,
            Err(CallError::Transport(e)) => Self::Transport(format!("{e:?}")),
        }
    }

    fn ok<T: Debug>(value: T) -> Self {
        Self::Ok(format!("{value:?}"))
    }

    fn answer<T: Debug, E: Debug>(answer: Result<T, E>) -> Self {
        match answer {
            Ok(value) => Self::Ok(format!("{value:?}")),
            Err(e) => Self::Service(format!("{e:?}")),
        }
    }
}

/// What the model expects of a call.
#[derive(Debug, Clone)]
pub enum Expected {
    Is(Outcome),
    /// A protocol error whose message starts with this.
    ProtocolStarting(String),
}

impl Expected {
    pub fn matches(&self, got: &Outcome) -> bool {
        match self {
            Self::Is(want) => want == got,
            Self::ProtocolStarting(prefix) => {
                matches!(got, Outcome::Protocol(msg) if msg.starts_with(prefix.as_str()))
            }
        }
    }
}

/// The outcome of a `blob` call that answered `text`: its length, and
/// whether it is all `x`.
// Megabytes of text would swamp a failure message.
pub fn blob_outcome(text: &str) -> Outcome {
    // Compared a page at a time: byte by byte takes most of a second in a
    // debug build.
    const PAGE: &[u8] = &[b'x'; 4096];
    let all_x = text
        .as_bytes()
        .chunks(PAGE.len())
        .all(|chunk| chunk == &PAGE[..chunk.len()]);
    match all_x {
        true => Outcome::Ok(format!("{} x", text.len())),
        false => Outcome::Ok(format!("{} bytes, not all x", text.len())),
    }
}

/// The name `KitchenSink` gives method `index`.
fn method(index: usize) -> &'static str {
    KitchenSinkRequest::METHODS[index]
}

fn protocol(msg: String) -> Expected {
    Expected::Is(Outcome::Protocol(msg))
}

fn unknown_method(index: usize) -> Expected {
    let methods = KitchenSinkRequest::METHODS.len();
    protocol(format!(
        "KitchenSink has no method #{index}; it has {methods}"
    ))
}

fn undecodable(index: u32) -> Expected {
    Expected::ProtocolStarting(format!(
        "could not decode the arguments of KitchenSink method #{index} ({}): ",
        method(index as usize)
    ))
}

/// What one transport should do, given its capabilities.
pub struct Model {
    pub caps: Caps,
}

impl Model {
    /// The request the handler records for `call`.
    pub fn entry(call: &Call) -> Entry {
        match call {
            Call::Halve(n) => ("halve", format!("{n:?}")),
            Call::Shout(text) => ("shout", format!("{text:?}")),
            Call::Negate(n) => ("negate", format!("{n:?}")),
            Call::Reverse(bytes) => ("reverse", format!("{bytes:?}")),
            Call::Sum(a, b) => ("sum", format!("{:?}", (a, b))),
            Call::Note(n) => ("note", format!("{n:?}")),
            Call::Ping => ("ping", String::new()),
            Call::Count => ("count", String::new()),
            Call::Blob(len) => ("blob", format!("{:?}", u32::from(*len))),
            Call::Boom(n) => ("boom", format!("{n:?}")),
        }
    }

    /// What awaiting `call` gives, `ran` requests after the handler started.
    pub fn call(&self, call: &Call, ran: usize) -> Expected {
        Expected::Is(match call {
            Call::Halve(n) => Outcome::answer(answers::halve(*n)),
            Call::Shout(text) => Outcome::answer(answers::shout(text)),
            Call::Negate(n) => Outcome::ok(answers::negate(*n)),
            Call::Reverse(bytes) => Outcome::ok(answers::reverse(bytes.clone())),
            Call::Sum(a, b) => Outcome::ok(answers::sum((*a, *b))),
            Call::Note(_) | Call::Ping => Outcome::ok(()),
            Call::Count => Outcome::ok(ran as u64),
            Call::Blob(len) => blob_outcome(&answers::blob(u32::from(*len))),
            Call::Boom(_) => return self.panicked(),
        })
    }

    /// What a call whose handler panics gives.
    fn panicked(&self) -> Expected {
        match self.caps.panics {
            Panics::ReachCaller => Expected::Is(Outcome::Panicked),
            Panics::FailTheCall => protocol("handler panicked: KitchenSink.boom".into()),
        }
    }

    /// What sending `call` fire-and-forget gives.
    pub fn forget(&self, call: &Call) -> Expected {
        match (call, self.caps.fire_and_forget, self.caps.panics) {
            // The handler runs before sending returns, so its panic does too.
            (Call::Boom(_), Delivery::Inline, Panics::ReachCaller) => {
                Expected::Is(Outcome::Panicked)
            }
            _ => Expected::Is(Outcome::ok(())),
        }
    }

    /// What `stray` gives, and the request the handler records, if it runs.
    pub fn stray(&self, stray: &Stray) -> (Expected, Option<Entry>) {
        match stray {
            Stray::UnknownService => (protocol("unknown service: Elsewhere".into()), None),
            Stray::AssumesInfallible(n) => {
                let entry = Model::entry(&Call::Halve(*n));
                let expected = match answers::halve(*n) {
                    Ok(half) => Expected::Is(Outcome::ok(half)),
                    // `WrongReply` from the generated code.
                    Err(_) => protocol(
                        "the server answered `halve`, which cannot fail, with an error, \
                         so client and server disagree on the service"
                            .into(),
                    ),
                };
                (expected, Some(entry))
            }
            Stray::Undecodable(_) => (undecodable(SHOUT), None),
            // A format error reading the reply.
            Stray::Misread(n) => (
                Expected::Is(Outcome::Serialization),
                Some(Model::entry(&Call::Negate(*n))),
            ),
            Stray::UnknownMethod(_) => (unknown_method(KitchenSinkRequest::METHODS.len()), None),
        }
    }

    /// What `call_encoded` gives for `raw`.
    pub fn raw(&self, raw: &Raw) -> Expected {
        match raw {
            Raw::UnknownService => protocol("unknown service: Elsewhere".into()),
            Raw::UnknownMethod(past) => {
                unknown_method(KitchenSinkRequest::METHODS.len() + usize::from(*past))
            }
            Raw::Undecodable(_) => undecodable(SHOUT),
        }
    }

    /// How long the oversized reply is: at the transport's limit, or past
    /// what any other transport allows.
    pub fn oversized_len(&self) -> usize {
        self.caps.reply_limit.unwrap_or(OVERSIZED)
    }

    /// What `blob` gives with a reply of [`oversized_len`](Self::oversized_len).
    pub fn oversized(&self) -> Expected {
        match self.caps.reply_limit {
            // The message is the transport's own.
            Some(_) => Expected::ProtocolStarting(String::new()),
            None => Expected::Is(Outcome::Ok(format!("{OVERSIZED} x"))),
        }
    }
}
