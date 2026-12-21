//! Replies as a client receives them: still encoded, then read.
//!
//! [`Transport::call`](crate::Transport::call) returns an [`EncodedReply`],
//! which holds the reply's body. Reading it lends the method's
//! [`Outcome`], borrowed from the body. A generated client goes on to the
//! method's result: awaiting its [`Call`](crate::Call) copies that out, and
//! [`Call::in_place`](crate::Call::in_place) keeps it borrowed in a
//! [`Received`](crate::Received).

use crate::{
    Body, CallError, Format, TransportError, WireResponse,
    method::{CarryReply, Method, Outcome, read_error},
};
use std::marker::PhantomData;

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

/// The reply to one call to method `M`, still encoded: the handler's `Ok`
/// value or its `Err`, held in `H`.
///
/// A transport builds one from the reply it receives. Read it with
/// [`read`](Self::read), which lends the method's [`Outcome`] borrowed from
/// it.
pub struct EncodedReply<M, F: Format, H = Body<F>> {
    reply: Result<H, H>,
    scratch: F::Scratch,
    method: PhantomData<fn() -> M>,
}

impl<M: Method, F: Format, H> EncodedReply<M, F, H> {
    /// A reply to `M`: `Ok` holds the handler's `Ok` value, or the whole
    /// value of a method that cannot fail, and `Err` its error.
    pub fn new(reply: Result<H, H>) -> Self {
        Self {
            reply,
            scratch: F::Scratch::default(),
            method: PhantomData,
        }
    }

    /// The reply to `M` as a server sent it. A reply with no value, saying
    /// the call failed or was not run, is the call's error.
    pub fn from_wire(wire: WireResponse<H>) -> Result<Self, CallError<!>> {
        let reply = match wire {
            WireResponse::Ok(held) => Ok(held),
            WireResponse::Err(held) => Err(held),
            WireResponse::ProtocolError(msg) => return Err(CallError::Protocol(msg)),
            WireResponse::ShuttingDown => {
                return Err(CallError::Transport(TransportError::ShuttingDown));
            }
        };
        Ok(Self::new(reply))
    }

    /// What holds the reply: `Ok` for the handler's `Ok` value, `Err` for its
    /// error.
    pub fn into_inner(self) -> Result<H, H> {
        self.reply
    }
}

impl<M: CarryReply<F>, F: Format, H: Holds<F>> EncodedReply<M, F, H> {
    /// Reads the reply as `M`'s outcome, borrowed from this.
    ///
    /// A reply that is not one the method gives, an error from a method that
    /// cannot fail, is a [`CallError::Protocol`]: client and server disagree
    /// on the service. Read it once: a format that moves values, such as
    /// [`Direct`](crate::Direct), has nothing left to read the second time.
    pub fn read(&mut self) -> Result<Outcome<'_, M>, CallError<!>> {
        let Self { reply, scratch, .. } = self;
        let msg = match reply {
            Ok(held) => Ok(held.incoming(scratch)),
            Err(held) => Err(held.incoming(scratch)),
        };
        M::read_reply(msg).map_err(read_error::<M, F::Error>)
    }
}

// Bodies are opaque here, so only what the reply is shows.
impl<M: Method, F: Format, H> std::fmt::Debug for EncodedReply<M, F, H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self.reply {
            Ok(_) => "Ok",
            Err(_) => "Err",
        };
        f.debug_struct("EncodedReply")
            .field("method", &M::NAME)
            .field("reply", &format_args!("{kind}(..)"))
            .finish()
    }
}
