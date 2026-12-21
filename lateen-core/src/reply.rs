//! Replies as a client receives them: still encoded, then read.
//!
//! [`Transport::call`](crate::Transport::call) returns an [`EncodedReply`],
//! which holds the reply's body. Reading it lends the service's response
//! enum, borrowed from the body. A generated client goes on to the method's
//! own result: awaiting its [`Call`](crate::Call) copies that out, and
//! [`Call::in_place`](crate::Call::in_place) keeps it borrowed in a
//! [`Received`](crate::Received).

use crate::{
    Body, CallError, Format, TransportError, WireResponse,
    transport::{CarryError, CarryRequest, Response, ServiceRequest, method_name},
};

/// Holds a received message in format `F` while it is read: a frame's body,
/// or a buffer a transport lends, such as a shared-memory sample.
///
/// Every format's [`Body`](Format::Body) holds its own messages: a format
/// implements this for its body by calling [`Format::incoming`]. A transport
/// that lends its buffers implements it for its loan, and names that as its
/// [`Transport::Held`](crate::Transport::Held).
pub trait Holds<F: Format>: Send + 'static {
    /// The message held, ready to read, using `scratch` for any memory
    /// reading it needs. As with [`Format::incoming`], read it once.
    fn incoming<'a>(&'a mut self, scratch: &'a F::Scratch) -> F::Incoming<'a>;
}

/// A reply to one call, still encoded: the handler's `Ok` value or its
/// `Err`, held in `H`.
///
/// A transport builds one from the reply it receives. Read it with
/// [`read`](Self::read), which lends the service's response enum borrowed
/// from it.
pub struct EncodedReply<F: Format, H = Body<F>> {
    method: u32,
    reply: Result<H, H>,
    scratch: F::Scratch,
}

impl<F: Format, H> EncodedReply<F, H> {
    /// The reply to method `method`: `Ok` holds the handler's `Ok` value, or
    /// the whole value of a method that cannot fail, and `Err` its error.
    pub fn new(method: u32, reply: Result<H, H>) -> Self {
        Self {
            method,
            reply,
            scratch: F::Scratch::default(),
        }
    }

    /// The reply to method `method` as a server sent it. A reply with no
    /// value, saying the call failed or was not run, is the call's error.
    pub fn from_wire(method: u32, wire: WireResponse<H>) -> Result<Self, CallError<!>> {
        let reply = match wire {
            WireResponse::Ok(held) => Ok(held),
            WireResponse::Err(held) => Err(held),
            WireResponse::ProtocolError(msg) => return Err(CallError::Protocol(msg)),
            WireResponse::ShuttingDown => {
                return Err(CallError::Transport(TransportError::ShuttingDown));
            }
        };
        Ok(Self::new(method, reply))
    }

    /// The index of the method this replies to.
    pub fn method(&self) -> u32 {
        self.method
    }

    /// The method's index and what holds its reply.
    pub fn into_parts(self) -> (u32, Result<H, H>) {
        (self.method, self.reply)
    }
}

impl<F: Format, H: Holds<F>> EncodedReply<F, H> {
    /// Reads the reply as `R`'s response, borrowed from this.
    ///
    /// A reply that is not one the method gives, such as an error from a
    /// method that cannot fail, is a [`CallError::Protocol`]: client and
    /// server disagree on the service. Read it once: a format that moves
    /// values, such as [`Direct`](crate::Direct), has nothing left to read
    /// the second time.
    pub fn read<'r, R: CarryRequest<F> + 'r>(
        &'r mut self,
    ) -> Result<Response<'r, R>, CallError<!>> {
        let Self {
            method,
            reply,
            scratch,
        } = self;
        let msg = match reply {
            Ok(held) => Ok(held.incoming(scratch)),
            Err(held) => Err(held.incoming(scratch)),
        };
        R::read_reply(*method, msg).map_err(|e| read_error::<F, R>(*method, e))
    }
}

// Bodies are opaque here, so only what the reply is shows.
impl<F: Format, H> std::fmt::Debug for EncodedReply<F, H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self.reply {
            Ok(_) => "Ok",
            Err(_) => "Err",
        };
        f.debug_struct("EncodedReply")
            .field("method", &self.method)
            .field("reply", &format_args!("{kind}(..)"))
            .finish()
    }
}

/// The error for a reply to method `method` of `R` that could not be read.
pub(crate) fn read_error<F: Format, R: ServiceRequest>(
    method: u32,
    e: CarryError<F::Error>,
) -> CallError<!> {
    match e {
        CarryError::Format(e) => CallError::Serialization(Box::new(e)),
        CarryError::UnknownMethod => CallError::Protocol(format!(
            "{} has no method #{method}; it has {}",
            R::SERVICE,
            R::METHODS.len()
        )),
        // Only an error can be the wrong reply to a method, when it cannot fail.
        CarryError::WrongReply => CallError::Protocol(format!(
            "the server answered `{}`, which cannot fail, with an error, \
             so client and server disagree on the service",
            method_name::<R>(method)
        )),
    }
}

/// One method of a service, as its client reads the method's reply.
///
/// `#[rpc]` generates a type for each method that implements this, in the
/// module `{service}_methods` (`desk_methods::Place`), and names it in the
/// [`Call`](crate::Call) the client's method returns.
pub trait Method: 'static {
    /// The service's request type, with no borrowed arguments.
    type Request: ServiceRequest;

    /// The method's result, borrowed for `'r` from the reply it was read
    /// from if its type borrows (`Order<'r>`), and otherwise the same type
    /// for every `'r`.
    type Ok<'r>;

    /// The method's error, or `!` if it cannot fail.
    type Err;

    /// The method's result, from the service's response. A response to
    /// another method is a [`CallError::Protocol`].
    // Bounded, as `CarryRequest::read_reply` is, so implementations can
    // name `'r`.
    fn reply<'r>(
        response: Response<'r, Self::Request>,
    ) -> Result<Self::Ok<'r>, CallError<Self::Err>>
    where
        Self: 'r;

    /// The result, borrowed for less long: `{ ok }`, for a result whose type
    /// borrows covariantly, as almost all do.
    fn shorten<'a: 'b, 'b>(ok: &'b Self::Ok<'a>) -> &'b Self::Ok<'b>;
}

/// A [`Method`] whose result borrows nothing from its reply, so awaiting its
/// [`Call`](crate::Call) returns the result itself.
#[diagnostic::on_unimplemented(
    message = "the reply of `{Self}` borrows from the frame it arrives in, so the call can't be awaited for it",
    note = "read it in place with `.in_place().await`, which returns a `Received` lending it"
)]
pub trait OwnedReply: Method {
    /// The result.
    type Owned;

    /// The result, no longer tied to the reply it was read from.
    fn owned(ok: Self::Ok<'_>) -> Self::Owned;
}
