//! Methods as types: each method of a service is a type implementing
//! [`Method`], which ties together what it is sent as, its argument and its
//! reply.
//!
//! A client calls one method at a time: [`Transport::call`](crate::Transport::call)
//! and [`Call`](crate::Call) are generic over it, so the argument sent and the
//! reply read are that method's. On the server, a request carries a
//! [`ReplyTo`] for its method, and [`ReplyTo::send`] is the only way to make
//! the [`Replied`] a dispatcher returns, so a dispatcher answers each request
//! with its own method's reply.

use crate::{
    CallError, CarryFrom, Format,
    transport::{Response, ServiceRequest},
};
use std::{fmt, marker::PhantomData};

/// One method of a service: where it is sent, what it takes and what it
/// returns.
///
/// `#[rpc]` generates a type for each method that implements this, in the
/// module `{service}_methods` (`desk_methods::Place`), and names it in the
/// [`Call`](crate::Call) the client's method returns and in the [`ReplyTo`]
/// each request carries.
pub trait Method: 'static {
    /// The method's name, for messages and logs.
    const NAME: &'static str;

    /// The method's index in its service's
    /// [`METHODS`](ServiceRequest::METHODS): what is sent to call it.
    const INDEX: u32;

    /// The name of the method's service on the wire.
    const SERVICE: &'static str = <Self::Request as ServiceRequest>::SERVICE;

    /// The service's request type, with no borrowed arguments.
    type Request: ServiceRequest;

    /// The argument, which may borrow for `'a` from the frame it is read from.
    /// A method without one takes `()`.
    type Arg<'a>: Send;

    /// The method's result, borrowed for `'r` if its type borrows
    /// (`Order<'r>`): on the client from the reply it was read from, on the
    /// server from the handler and the request. Otherwise the same type for
    /// every `'r`.
    type Ok<'r>;

    /// The method's error, or `!` if it cannot fail.
    type Err;

    /// The handler's value, as the service's response.
    // Bounded, as `read_reply` is, so implementations can name `'r`.
    fn wrap<'r>(outcome: Outcome<'r, Self>) -> Response<'r, Self::Request>
    where
        Self: 'r;

    /// The result, borrowed for less long: `{ ok }`, for a result whose type
    /// borrows covariantly, as almost all do.
    fn shorten<'a: 'b, 'b>(ok: &'b Self::Ok<'a>) -> &'b Self::Ok<'b>;
}

/// The value of method `M`'s handler, borrowing for `'r`: its result or its
/// error.
pub type Outcome<'r, M> = Result<<M as Method>::Ok<'r>, <M as Method>::Err>;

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

/// How format `F` writes and reads a method's reply.
///
/// A reply carries one value: `Ok` holds the handler's result, and `Err` its
/// error. `#[rpc]` implements this for every format that carries the method's
/// result and error. Written by hand, it is [`write_outcome`] and
/// [`read_outcome`], or [`write_infallible`] and [`read_infallible`] for a
/// method that cannot fail.
pub trait CarryReply<F: Format>: Method {
    /// Writes the handler's value.
    #[allow(clippy::type_complexity)]
    fn write_reply(outcome: Outcome<'_, Self>) -> Result<Result<F::Body, F::Body>, F::Error>;

    /// Reads a reply, as [`write_reply`](Self::write_reply) wrote it. It may
    /// borrow from the message for `'r`.
    ///
    /// Write the `where` clause in an implementation too.
    // The bound makes `'r` early-bound, as it already is in the trait, where
    // it appears only in projections, so implementations can name it.
    #[allow(clippy::type_complexity)]
    fn read_reply<'r>(
        reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
    ) -> Result<Outcome<'r, Self>, ReadReplyError<F::Error>>
    where
        Self: 'r;
}

/// Why a [`CarryReply`] could not read a reply.
#[derive(Debug)]
#[non_exhaustive]
pub enum ReadReplyError<E> {
    /// The reply is an error, from a method that cannot fail.
    WrongReply,
    /// The format could not read the value.
    Format(E),
}

/// [`CarryReply::write_reply`] for a method that can fail.
#[allow(clippy::type_complexity)]
pub fn write_outcome<'a, F: Format, T: CarryFrom<'a, F>, E: CarryFrom<'a, F>>(
    outcome: Result<T, E>,
) -> Result<Result<F::Body, F::Body>, F::Error> {
    match outcome {
        Ok(value) => F::encode(value).map(Ok),
        Err(error) => F::encode(error).map(Err),
    }
}

/// [`CarryReply::read_reply`] for a method that can fail.
#[allow(clippy::type_complexity)]
pub fn read_outcome<'r, F: Format, T: CarryFrom<'r, F>, E: CarryFrom<'r, F>>(
    reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
) -> Result<Result<T, E>, ReadReplyError<F::Error>> {
    match reply {
        Ok(msg) => T::read(msg).map(Ok),
        Err(msg) => E::read(msg).map(Err),
    }
    .map_err(ReadReplyError::Format)
}

/// [`CarryReply::write_reply`] for a method that cannot fail.
#[allow(clippy::type_complexity)]
pub fn write_infallible<'a, F: Format, T: CarryFrom<'a, F>>(
    outcome: Result<T, !>,
) -> Result<Result<F::Body, F::Body>, F::Error> {
    let Ok(value) = outcome;
    F::encode(value).map(Ok)
}

/// [`CarryReply::read_reply`] for a method that cannot fail: an error in
/// its place is [`ReadReplyError::WrongReply`].
#[allow(clippy::type_complexity)]
pub fn read_infallible<'r, F: Format, T: CarryFrom<'r, F>>(
    reply: Result<F::Incoming<'r>, F::Incoming<'r>>,
) -> Result<Result<T, !>, ReadReplyError<F::Error>> {
    match reply {
        Ok(msg) => T::read(msg).map(Ok).map_err(ReadReplyError::Format),
        Err(_) => Err(ReadReplyError::WrongReply),
    }
}

/// A method whose arguments and replies format `F` carries: what a client
/// needs to call it. Every [`CarryReply<F>`] whose argument is
/// [`CarryFrom<'a, F>`](CarryFrom) for every `'a` is one.
// Not generic over the argument's lifetime: futures holding a bound on one
// trip rust-lang/rust#100013 when checked for `Send`.
pub trait CarryMethod<F: Format>: CarryReply<F> {
    /// Writes the argument as a request body.
    fn write_arg(arg: Self::Arg<'_>) -> Result<F::Body, F::Error>;
}

impl<F: Format, M: CarryReply<F>> CarryMethod<F> for M
where
    for<'a> M::Arg<'a>: CarryFrom<'a, F>,
{
    fn write_arg(arg: Self::Arg<'_>) -> Result<F::Body, F::Error> {
        F::encode(arg)
    }
}

/// The right to reply to one request to method `M`. A request read on the
/// server carries one, and [`send`](Self::send) is the only way to make a
/// [`Replied`], so a dispatcher cannot answer with another method's reply.
///
/// [`codec::read_call`](crate::codec::read_call) makes one, with the
/// request's argument.
#[must_use = "a request is answered by sending its reply"]
pub struct ReplyTo<M>(PhantomData<fn() -> M>);

impl<M: Method> ReplyTo<M> {
    // Crate-private: only reading a request to `M` makes one.
    pub(crate) fn new() -> Self {
        Self(PhantomData)
    }

    /// The reply holding the handler's value.
    pub fn send<'r>(self, outcome: Outcome<'r, M>) -> Replied<Response<'r, M::Request>> {
        Replied(M::wrap(outcome))
    }
}

impl<M> fmt::Debug for ReplyTo<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReplyTo")
    }
}

/// A dispatcher's reply to a request: one of its service's responses,
/// made by the request's [`ReplyTo`].
pub struct Replied<Resp>(Resp);

impl<Resp> Replied<Resp> {
    /// The response it holds.
    pub fn into_inner(self) -> Resp {
        self.0
    }
}

/// The error for a reply to method `M` that could not be read.
pub(crate) fn read_error<M: Method, E: std::error::Error + Send + Sync + 'static>(
    e: ReadReplyError<E>,
) -> CallError<!> {
    match e {
        ReadReplyError::Format(e) => CallError::Serialization(Box::new(e)),
        ReadReplyError::WrongReply => CallError::Protocol(format!(
            "the server answered `{}`, which cannot fail, with an error, \
             so client and server disagree on the service",
            M::NAME
        )),
    }
}
