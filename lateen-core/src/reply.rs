//! Replies as a client receives them, and how they are read.
//!
//! [`Transport::call`](crate::Transport::call) returns a reply that
//! [`ReadReply`] reads: a transport that encodes returns an [`EncodedReply`],
//! which holds the reply's body, and one that moves values returns an
//! [`Owned`]. Reading either lends the service's response enum, which may
//! borrow from the reply. A generated client goes on to the method's own
//! result: awaiting its [`Call`](crate::Call) copies that out, and
//! [`Call::in_place`](crate::Call::in_place) keeps it borrowed in a
//! [`Received`](crate::Received).

use crate::{
    Body, CallError, Format, TransportError, WireResponse,
    transport::{CarryError, CarryRequest, Response, ServiceRequest, method_name},
};

/// A reply to a request of `R`, as a transport returns it: it lends `R`'s
/// response, which may borrow from it.
///
/// [`EncodedReply`] and [`Owned`] implement this. A sender can return a reply
/// of its own, such as one that lends from data it shares: a generated
/// client reads any reply that implements this, and
/// [`Call::in_place`](crate::Call::in_place) keeps it in a
/// [`Received`](crate::Received) with the result it lends.
pub trait ReadReply<R: ServiceRequest>: Send + 'static {
    /// The response, borrowed from this.
    ///
    /// A reply that is not one the method gives, such as an error from a
    /// method that cannot fail, is a [`CallError::Protocol`]: client and
    /// server disagree on the service. Read it once: a reply that moves its
    /// response out, such as an [`Owned`] or one in the
    /// [`Direct`](crate::Direct) format, has nothing left the second time.
    fn read<'r>(&'r mut self) -> Result<Response<'r, R>, CallError<!>>
    where
        R: 'r;
}

/// Holds a received message in format `F` while it is read: a frame's body,
/// or a buffer a transport lends, such as a shared-memory sample.
///
/// Every format's [`Body`](Format::Body) holds its own messages: a format
/// implements this for its body by calling [`Format::incoming`]. A transport
/// that lends its buffers implements it for its loan, and returns each reply
/// as an [`EncodedReply`] holding one.
pub trait Holds<F: Format>: Send + 'static {
    /// The message held, ready to read, using `scratch` for any memory
    /// reading it needs. As with [`Format::incoming`], read it once.
    fn incoming<'a>(&'a mut self, scratch: &'a F::Scratch) -> F::Incoming<'a>;
}

/// A reply to one call, still encoded: the handler's `Ok` value or its
/// `Err`, held in `H`.
///
/// A transport builds one from the reply it receives. Read it with
/// [`ReadReply::read`], or with [`read`](Self::read) to name the request.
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
    /// Reads the reply as `R`'s response, borrowed from this, as
    /// [`ReadReply::read`] does.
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
impl<F: Format, H: Holds<F>, R: CarryRequest<F>> ReadReply<R> for EncodedReply<F, H> {
    fn read<'r>(&'r mut self) -> Result<Response<'r, R>, CallError<!>>
    where
        R: 'r,
    {
        EncodedReply::read::<R>(self)
    }
}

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

/// A service whose responses borrow nothing, so one can be handed over as a
/// value: an [`Owned`] reply.
///
/// `#[rpc]` implements this for a service none of whose methods' results
/// borrow. Both functions return their argument, which compiles only then.
pub trait OwnedResponse: ServiceRequest {
    /// The response, as a value: the service's response enum. An [`Owned`]
    /// reply holds one that is `Send`.
    type Owned;

    /// The response, no longer tied to what it was read from.
    fn own(response: Response<'_, Self>) -> Self::Owned;

    /// The response, as `Response<'r, Self>` for any `'r`.
    // Bounded, as `CarryRequest::read_reply` is, so implementations can
    // name `'r`.
    fn lend<'r>(owned: Self::Owned) -> Response<'r, Self>
    where
        Self: 'r;
}

/// A reply that is the response itself, as a value: what a sender that
/// moves values returns, with nothing encoded or boxed.
///
/// `V` is the service's [`OwnedResponse::Owned`]: it is not generic over the
/// request, so it holds no borrow of the request's arguments.
pub struct Owned<V>(Option<V>);

impl<V> Owned<V> {
    /// The reply `response`, to a request of `R`.
    pub fn new<R: OwnedResponse<Owned = V>>(response: Response<'_, R>) -> Self {
        Self(Some(R::own(response)))
    }
}

impl<V: Send + 'static, R: OwnedResponse<Owned = V>> ReadReply<R> for Owned<V> {
    fn read<'r>(&'r mut self) -> Result<Response<'r, R>, CallError<!>>
    where
        R: 'r,
    {
        self.0.take().map(R::lend).ok_or_else(|| {
            CallError::Protocol(format!(
                "a reply from {} was read twice; it holds its response only once",
                R::SERVICE
            ))
        })
    }
}

impl<V> std::fmt::Debug for Owned<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = if self.0.is_some() { "unread" } else { "read" };
        f.debug_tuple("Owned")
            .field(&format_args!("{state}"))
            .finish()
    }
}

/// One method of a service, as its client reads the method's reply.
///
/// `#[rpc]` generates a type for each method that implements this, in the
/// module `{service}_methods` (`desk_methods::Place`), and names it in the
/// [`Call`](crate::Call) the client's method returns.
pub trait Method: 'static {
    /// The service's request type, its arguments borrowing for `'x` if any
    /// do: `DeskRequest<'x>`, or `KvRequest` for every `'x`.
    type Request<'x>: ServiceRequest;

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
    ///
    /// The response is to a request whose arguments borrowed for `'x`; the
    /// result can't borrow them.
    fn reply<'r, 'x>(
        response: Response<'r, Self::Request<'x>>,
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
