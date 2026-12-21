use crate::{
    BoxFuture, CallError, Received, Transport, TransportError,
    method::{CarryMethod, Method, OwnedReply},
};
use std::future::{Future, IntoFuture};

/// A call to method `M`, with its argument. Awaiting it calls the method and
/// returns the reply; [`in_place`](Self::in_place) calls it and lends the
/// reply where it arrived instead, and
/// [`fire_and_forget`](Self::fire_and_forget) sends it with no reply wanted.
///
/// A generated client's methods return one. `M` says what the argument is
/// and how the reply is read, so a `Call` carries only its own method's.
#[must_use = "a Call does nothing until it is awaited or sent with fire_and_forget"]
pub struct Call<'a, T, M: Method> {
    transport: &'a T,
    arg: M::Arg<'a>,
}

impl<'a, T: Transport, M: Method> Call<'a, T, M> {
    /// A call to `M` with `arg`, over `transport`.
    pub fn new(transport: &'a T, arg: M::Arg<'a>) -> Self {
        Self { transport, arg }
    }
}

impl<'a, T: Transport, M: CarryMethod<T::Format>> Call<'a, T, M> {
    /// Queues the request to be sent and returns, without waiting for the
    /// method to run. The server sends no reply.
    ///
    /// `Ok` means the request was queued, not that it ran: every error is
    /// local. The request could not be encoded, or the transport could not
    /// send it. [`Transport::flush`] waits until it has been sent.
    // Not an `async fn`, whose future would hold the bound on `M::Arg<'a>`
    // and trip rust-lang/rust#100013 where it is spawned.
    pub fn fire_and_forget(self) -> impl Future<Output = Result<(), TransportError>> + Send + 'a {
        self.transport.fire_and_forget::<M>(self.arg)
    }

    /// Calls the method and returns its result still in the reply it arrived
    /// in, which the [`Received`] holds: a result that borrows, such as
    /// `Order<'_>`, points into the reply rather than being copied out.
    ///
    /// Its errors are those of awaiting the call. A method whose result
    /// borrows can only be called this way.
    // Not an `async fn`, as with `fire_and_forget`.
    #[allow(clippy::type_complexity)]
    pub fn in_place(
        self,
    ) -> impl Future<Output = Result<Received<M, T::Format, T::Held>, CallError<M::Err>>> + Send + 'a
    {
        let reply = self.transport.call::<M>(self.arg);
        async move { Received::new(reply.await.map_err(CallError::widen)?) }
    }
}

impl<'a, T: Transport, M: CarryMethod<T::Format> + OwnedReply> IntoFuture for Call<'a, T, M> {
    type Output = Result<M::Owned, CallError<M::Err>>;
    // Boxed: the transport's future has no name to put here on stable Rust.
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        let reply = self.transport.call::<M>(self.arg);
        Box::pin(async move {
            let mut reply = reply.await.map_err(CallError::widen)?;
            let outcome = reply.read().map_err(CallError::widen)?;
            outcome.map(M::owned).map_err(CallError::Service)
        })
    }
}
