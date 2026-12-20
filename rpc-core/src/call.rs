use crate::{
    BoxFuture, CallError, Calls, Received, Tell, TransportError,
    reply::{Method, OwnedReply, ReadReply},
    transport::Transport,
};
use std::{future::IntoFuture, marker::PhantomData};

/// A request to one method. Awaiting it calls the method and returns the
/// reply; [`in_place`](Self::in_place) calls it and lends the reply where it
/// arrived instead, and [`fire_and_forget`](Self::fire_and_forget) sends it
/// with no reply wanted.
///
/// A generated client's methods return one. `M` is the method, which says
/// what is sent and how its reply is read; the request's arguments borrow for
/// `'a`, as the transport is borrowed.
#[must_use = "a Call does nothing until it is awaited or sent with fire_and_forget"]
pub struct Call<'a, T, M: Method> {
    transport: &'a T,
    req: M::Request<'a>,
    method: PhantomData<fn() -> M>,
}

impl<'a, T, M: Method> Call<'a, T, M> {
    /// A call that sends `req` over `transport`, whose reply is `M`'s.
    pub fn new(transport: &'a T, req: M::Request<'a>) -> Self {
        Self {
            transport,
            req,
            method: PhantomData,
        }
    }
}

/// The reply `T` returns for `M`'s request.
type ReplyOf<'a, T, M> = <T as Transport<<M as Method>::Request<'a>>>::Response;

impl<'a, T: Calls<M::Request<'a>>, M: Method> Call<'a, T, M> {
    /// Queues the request to be sent and returns, without waiting for the
    /// method to run. The server sends no reply.
    ///
    /// `Ok` means the request was queued, not that it ran: every error is
    /// local. The request could not be encoded, or the transport could not
    /// send it. [`Flush::flush`](crate::Flush::flush) waits until it has been
    /// sent.
    pub async fn fire_and_forget(self) -> Result<(), TransportError> {
        self.transport.call(Tell(self.req)).await
    }

    /// Calls the method and returns its result still in the reply it arrived
    /// in, which the [`Received`] holds: a result that borrows, such as
    /// `Order<'_>`, points into the reply rather than being copied out.
    ///
    /// Its errors are those of awaiting the call. A method whose result
    /// borrows can only be called this way.
    pub async fn in_place(self) -> Result<Received<M, ReplyOf<'a, T, M>>, CallError<M::Err>> {
        let reply = self
            .transport
            .call(self.req)
            .await
            .map_err(CallError::widen)?;
        Received::new::<'a>(reply)
    }
}

impl<'a, T: Calls<M::Request<'a>>, M: OwnedReply> IntoFuture for Call<'a, T, M>
where
    M::Request<'a>: 'a,
{
    type Output = Result<M::Owned, CallError<M::Err>>;
    // Boxed: the transport's future has no name to put here on stable Rust.
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let mut reply = self
                .transport
                .call(self.req)
                .await
                .map_err(CallError::widen)?;
            let response = reply.read().map_err(CallError::widen)?;
            M::reply(response).map(M::owned)
        })
    }
}
