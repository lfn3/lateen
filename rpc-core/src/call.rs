use crate::{
    BoxFuture, CallError, CarryRequest, Received, Transport, TransportError,
    reply::{Method, OwnedReply},
};
use std::{future::IntoFuture, marker::PhantomData};

/// A request to one method. Awaiting it calls the method and returns the
/// reply; [`in_place`](Self::in_place) calls it and lends the reply where it
/// arrived instead, and [`fire_and_forget`](Self::fire_and_forget) sends it
/// with no reply wanted.
///
/// A generated client's methods return one. `R` is the request sent, and
/// `M` the method, which says how its reply is read.
#[must_use = "a Call does nothing until it is awaited or sent with fire_and_forget"]
pub struct Call<'a, T, R, M> {
    transport: &'a T,
    req: R,
    method: PhantomData<fn() -> M>,
}

impl<'a, T: Transport, R, M: Method> Call<'a, T, R, M> {
    /// A call that sends `req` over `transport`, whose reply is `M`'s.
    pub fn new(transport: &'a T, req: R) -> Self {
        Self {
            transport,
            req,
            method: PhantomData,
        }
    }
}

impl<T: Transport, R: CarryRequest<T::Format>, M: Method> Call<'_, T, R, M>
where
    M::Request: CarryRequest<T::Format>,
{
    /// Queues the request to be sent and returns, without waiting for the
    /// method to run. The server sends no reply.
    ///
    /// `Ok` means the request was queued, not that it ran: every error is
    /// local. The request could not be encoded, or the transport could not
    /// send it. [`Transport::flush`] waits until it has been sent.
    pub async fn fire_and_forget(self) -> Result<(), TransportError> {
        self.transport.fire_and_forget(self.req).await
    }

    /// Calls the method and returns its result still in the reply it arrived
    /// in, which the [`Received`] holds: a result that borrows, such as
    /// `Order<'_>`, points into the reply rather than being copied out.
    ///
    /// Its errors are those of awaiting the call. A method whose result
    /// borrows can only be called this way.
    pub async fn in_place(self) -> Result<Received<M, T::Format, T::Held>, CallError<M::Err>> {
        let reply = self
            .transport
            .call(self.req)
            .await
            .map_err(CallError::widen)?;
        Received::new(reply)
    }
}

impl<'a, T: Transport, R: CarryRequest<T::Format> + 'a, M: OwnedReply> IntoFuture
    for Call<'a, T, R, M>
where
    M::Request: CarryRequest<T::Format>,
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
            let response = reply.read::<M::Request>().map_err(CallError::widen)?;
            M::reply(response).map(M::owned)
        })
    }
}
