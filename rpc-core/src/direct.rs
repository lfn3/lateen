use crate::{
    BoxFuture, CallError, Direct, Dispatchers, TransportError, codec,
    local::Local,
    transport::{CarryRequest, ServiceDispatcher, Transport},
};
use futures_channel::mpsc::{self, Sender};
use futures_util::{Stream, StreamExt, lock::Mutex, stream::FuturesUnordered};
use std::{
    future::{Future, poll_fn},
    sync::{Arc, Weak},
    task::Poll,
};

/// The default for [`DirectBuilder::queue_len`].
pub const DEFAULT_QUEUE_LEN: usize = 1024;

/// An in-process [`Transport`] that moves requests and replies to their
/// handlers without encoding them, and queues fire-and-forget requests
/// rather than running them.
///
/// It serves local services (`#[rpc(local)]`) and portable ones alike, over
/// the [`Direct`] format. Use it in production, between tasks of one
/// process; to test a service with the encoding a server uses, use
/// [`InMemoryTransport`](crate::InMemoryTransport) instead.
///
/// A fire-and-forget request returns once its service has admitted it and
/// there is room for it in the transport's queue, and its handler runs on
/// the transport's driver (see [`DirectBuilder::build`]). So a handler can
/// send to itself, or to a service that sends back to it, without waiting
/// for itself. The requests to one service are admitted one at a time (see
/// [`ServiceDispatcher::dispatch`]), so those from one task are admitted in
/// the order it sent them; clones share one queue per service.
///
/// A handler that sends to its own transport should hold a
/// [`WeakDirectTransport`] (see [`downgrade`](Self::downgrade)): a
/// `DirectTransport` held by one of its own handlers keeps the transport,
/// and its driver, running for good.
///
/// A call runs its handler on the caller's task, and dropping the call
/// cancels it. Its errors are those a TCP server gives: a panicking handler,
/// say, fails the call with [`CallError::Protocol`].
///
/// # Example
/// ```rust
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/doc_support/greeter.rs"));
/// use rpc_core::{DirectTransport, Transport};
///
/// # #[tokio::main]
/// # async fn main() {
/// let (transport, driver) = DirectTransport::builder().register(Greeter).build();
/// tokio::spawn(driver);
///
/// let Ok(GreeterResponse::Greet(reply)) =
///     transport.call(GreeterRequest::Greet("ferris".into())).await
/// else {
///     panic!("the call failed");
/// };
/// assert_eq!(reply, "hello, ferris");
/// # }
/// ```
#[derive(Clone)]
pub struct DirectTransport {
    inner: Arc<Inner>,
}

/// A [`DirectTransport`] that does not keep it alive, for a handler to send
/// to its own transport.
///
/// Once every `DirectTransport` clone has been dropped, its requests fail
/// with [`TransportError::ConnectionClosed`].
#[derive(Clone)]
pub struct WeakDirectTransport {
    inner: Weak<Inner>,
}

type Run = BoxFuture<'static, ()>;

struct Inner {
    local: Local<Direct>,
    // Fire-and-forget requests admitted and waiting to run on the driver.
    // Shared, since every sender of a bounded channel has a slot of its own.
    runs: Mutex<Sender<Run>>,
    // Never sent on: says whether the driver has gone without taking `runs`.
    driver: Sender<Run>,
}

/// Builder for [`DirectTransport`].
pub struct DirectBuilder {
    dispatchers: Dispatchers<Direct>,
    queue_len: usize,
}

impl Default for DirectBuilder {
    fn default() -> Self {
        Self {
            dispatchers: Dispatchers::default(),
            queue_len: DEFAULT_QUEUE_LEN,
        }
    }
}

impl DirectBuilder {
    /// Adds `dispatcher`, replacing any already registered for its service.
    pub fn register<D: ServiceDispatcher>(mut self, dispatcher: D) -> Self
    where
        D::Request: CarryRequest<Direct>,
    {
        self.dispatchers = self.dispatchers.register(dispatcher);
        self
    }

    /// Sets about how many fire-and-forget requests can wait for the driver
    /// at once. Once that many are waiting, sending one waits for room.
    /// Defaults to [`DEFAULT_QUEUE_LEN`].
    pub fn queue_len(mut self, len: usize) -> Self {
        self.queue_len = len;
        self
    }

    /// Creates the transport and the future that drives it, without
    /// spawning anything.
    ///
    /// The driver runs the handlers of fire-and-forget requests, all on
    /// whichever task polls it: spawn it, or poll it alongside the senders.
    /// It completes once every clone of the transport has been dropped and
    /// the handlers it was running have finished. Once it completes or is
    /// dropped, fire-and-forget requests fail with
    /// [`TransportError::ConnectionClosed`]; calls don't need it.
    pub fn build(self) -> (DirectTransport, impl Future<Output = ()> + Send + 'static) {
        let (runs, queued) = mpsc::channel(self.queue_len);
        let transport = DirectTransport {
            inner: Arc::new(Inner {
                local: self.dispatchers.into(),
                driver: runs.clone(),
                runs: Mutex::new(runs),
            }),
        };
        (transport, drive(queued, self.queue_len.max(1)))
    }
}

impl DirectTransport {
    pub fn builder() -> DirectBuilder {
        DirectBuilder::default()
    }

    /// A handle to this transport that does not keep it alive.
    pub fn downgrade(&self) -> WeakDirectTransport {
        WeakDirectTransport {
            inner: Arc::downgrade(&self.inner),
        }
    }
}

impl WeakDirectTransport {
    /// The transport, if any clone of it is still alive.
    pub fn upgrade(&self) -> Option<DirectTransport> {
        self.inner.upgrade().map(|inner| DirectTransport { inner })
    }
}

/// Runs each queued handler to completion, concurrently, until the queue
/// closes and none is left. Takes at most `batch` from the queue per poll.
async fn drive(mut queued: impl Stream<Item = Run> + Unpin, batch: usize) {
    let mut running = FuturesUnordered::new();
    let mut open = true;
    poll_fn(|cx| {
        // Take what is queued before running any, so a burst runs together,
        // but no more than `batch`: senders that keep the queue full must
        // not keep the handlers from running.
        let mut taken = 0;
        while open && taken < batch {
            match queued.poll_next_unpin(cx) {
                Poll::Ready(Some(run)) => {
                    running.push(run);
                    taken += 1;
                }
                Poll::Ready(None) => open = false,
                Poll::Pending => break,
            }
        }
        while let Poll::Ready(Some(())) = running.poll_next_unpin(cx) {}
        if taken == batch {
            // The queue may hold more, and nothing else will wake us for it.
            cx.waker().wake_by_ref();
        }
        if open || !running.is_empty() {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
}

impl Transport for DirectTransport {
    type Format = Direct;

    async fn call<R: CarryRequest<Direct>>(&self, req: R) -> Result<R::Response, CallError<!>> {
        // `Direct` moves the value into its body, so this costs no encoding.
        let method = req.method_index();
        let body = codec::encode_request(req)?;
        let wire = self.inner.local.admit(R::SERVICE, method, body).await.await;
        codec::decode_reply::<Direct, R>(method, wire)
    }

    /// Returns once the request is admitted and queued for the driver. One
    /// the server would drop, to an unknown service or method, is dropped
    /// here too.
    async fn fire_and_forget<R: CarryRequest<Direct>>(&self, req: R) -> Result<(), TransportError> {
        if self.inner.driver.is_closed() {
            return Err(TransportError::ConnectionClosed);
        }
        let method = req.method_index();
        let body = req
            .write_request()
            .map_err(|e| TransportError::Serialization(Box::new(e)))?;
        // Admitting catches a handler's panic, so one can't stop the driver
        // running the others.
        let reply = self.inner.local.admit(R::SERVICE, method, body).await;
        let run: Run = Box::pin(async move {
            reply.await;
        });
        // Fails if the driver went while this was admitted, so the handler
        // will not run.
        let mut runs = self.inner.runs.lock().await;
        poll_fn(|cx| runs.poll_ready(cx))
            .await
            .and_then(|()| runs.start_send(run))
            .map_err(|_| TransportError::ConnectionClosed)
    }

    /// Requests are sent once admitted, so this returns at once.
    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}

impl Transport for WeakDirectTransport {
    type Format = Direct;

    async fn call<R: CarryRequest<Direct>>(&self, req: R) -> Result<R::Response, CallError<!>> {
        let transport = self
            .upgrade()
            .ok_or(CallError::Transport(TransportError::ConnectionClosed))?;
        transport.call(req).await
    }

    async fn fire_and_forget<R: CarryRequest<Direct>>(&self, req: R) -> Result<(), TransportError> {
        let transport = self.upgrade().ok_or(TransportError::ConnectionClosed)?;
        transport.fire_and_forget(req).await
    }

    async fn flush(&self) -> Result<(), TransportError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        task::{Context, Waker},
    };

    #[test]
    fn a_queue_that_never_runs_dry_still_runs_handlers() {
        let ran = Arc::new(AtomicUsize::new(0));
        let runs = {
            let ran = Arc::clone(&ran);
            futures_util::stream::repeat_with(move || -> Run {
                let ran = Arc::clone(&ran);
                Box::pin(async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                })
            })
        };
        let mut driver = std::pin::pin!(drive(runs, 8));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(driver.as_mut().poll(&mut cx).is_pending());
        assert_eq!(ran.load(Ordering::SeqCst), 8);
    }
}
