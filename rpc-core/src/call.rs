use crate::{
    BoxFuture, CallError, Transport, TransportError,
    transport::{CarryMethod, ErrOf, Method, OkOf},
};
use std::future::{Future, IntoFuture};

/// A request to method `M`. Awaiting it calls the method and returns its
/// reply; [`fire_and_forget`](Self::fire_and_forget) sends it with no reply
/// wanted instead.
///
/// A generated client's methods return one. The argument may borrow for
/// `'a`, as long as the transport is borrowed.
#[must_use = "a Call does nothing until it is awaited or sent with fire_and_forget"]
pub struct Call<'a, T, M: Method> {
    transport: &'a T,
    arg: M::Arg<'a>,
}

impl<'a, T: Transport, M: Method> Call<'a, T, M> {
    /// A call to method `M` with `arg`, over `transport`.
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
    // Not `async fn`: its future would hold the argument's lifetime, and
    // proving it `Send` where it is awaited trips rust-lang/rust#100013.
    pub fn fire_and_forget(self) -> impl Future<Output = Result<(), TransportError>> + Send + 'a {
        self.transport.fire_and_forget::<M>(self.arg)
    }
}

impl<'a, T: Transport, M: CarryMethod<T::Format>> IntoFuture for Call<'a, T, M> {
    type Output = Result<OkOf<M>, CallError<ErrOf<M>>>;
    // Boxed: the transport's future has no name to put here on stable Rust.
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.transport.call::<M>(self.arg))
    }
}
