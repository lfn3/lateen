use crate::{BoxFuture, CallError, Response, ServiceRequest, Tell, Transport, TransportError};
use std::future::IntoFuture;

/// A request to one method. Awaiting it calls the method and returns the
/// reply; [`fire_and_forget`](Self::fire_and_forget) sends it with no reply
/// wanted instead.
///
/// A generated client's methods return one.
#[must_use = "a Call does nothing until it is awaited or sent with fire_and_forget"]
pub struct Call<'a, T, R: ServiceRequest, Resp, E> {
    transport: &'a T,
    req: R,
    decode: fn(Response<R>) -> Result<Resp, CallError<E>>,
}

impl<'a, T, R: ServiceRequest, Resp, E> Call<'a, T, R, Resp, E> {
    /// A call that sends `req` over `transport`. Awaiting it turns the
    /// service's reply into the method's result with `decode`.
    pub fn new(
        transport: &'a T,
        req: R,
        decode: fn(Response<R>) -> Result<Resp, CallError<E>>,
    ) -> Self {
        Self {
            transport,
            req,
            decode,
        }
    }
}

impl<T, R: ServiceRequest, Resp, E> Call<'_, T, R, Resp, E>
where
    T: Transport<Tell<R>, Response = (), Error = TransportError>,
{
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
}

impl<'a, T, R: ServiceRequest + 'a, Resp: 'a, E: 'a> IntoFuture for Call<'a, T, R, Resp, E>
where
    T: Transport<R, Response = Response<R>, Error = CallError<!>>,
{
    type Output = Result<Resp, CallError<E>>;
    // Boxed: the transport's future has no name to put here on stable Rust.
    type IntoFuture = BoxFuture<'a, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let reply = self
                .transport
                .call(self.req)
                .await
                .map_err(CallError::widen)?;
            (self.decode)(reply)
        })
    }
}
