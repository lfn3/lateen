use crate::BoxFuture;
use futures_channel::oneshot;
use futures_util::future::{FutureExt, Shared};
use std::{
    fmt,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

/// Starts a graceful shutdown of every server and transport given it. Clones
/// share one trigger.
///
/// To shut down on a signal, trigger it from wherever you wait for the
/// signal:
///
/// ```rust,no_run
/// # async fn f() -> std::io::Result<()> {
/// let shutdown = lateen_core::Shutdown::new();
/// // Give `shutdown` to the server and start it, then:
/// tokio::signal::ctrl_c().await?;
/// shutdown.trigger();
/// # Ok(())
/// # }
/// ```
///
/// Shutdowns form a tree: a [`child`](Self::child) is triggered with its
/// parent, but triggering it leaves the parent alone. Each server and
/// transport given a `Shutdown` listens to a child of it, so shutting one
/// down through [`Shutdownable`] stops only that one.
#[derive(Clone, Debug)]
pub struct Shutdown(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    state: Mutex<State>,
    triggered: Shared<oneshot::Receiver<()>>,
    // Set by the first trigger, so checking needs no lock.
    is_triggered: AtomicBool,
}

#[derive(Debug)]
struct State {
    /// Taken by the first trigger.
    trigger: Option<oneshot::Sender<()>>,
    /// Triggered with this one. Weak, so a child no one holds is not kept.
    children: Vec<Weak<Inner>>,
}

impl Default for Shutdown {
    fn default() -> Self {
        Self::new()
    }
}

impl Shutdown {
    pub fn new() -> Self {
        let (trigger, triggered) = oneshot::channel();
        Self(Arc::new(Inner {
            state: Mutex::new(State {
                trigger: Some(trigger),
                children: Vec::new(),
            }),
            triggered: triggered.shared(),
            is_triggered: AtomicBool::new(false),
        }))
    }

    /// Starts the shutdown, and that of every child. Triggering it again does
    /// nothing.
    pub fn trigger(&self) {
        let mut state = self.state();
        let Some(trigger) = state.trigger.take() else {
            return;
        };
        self.0.is_triggered.store(true, Ordering::Release);
        let children = std::mem::take(&mut state.children);
        drop(state);
        let _ = trigger.send(());
        // Each child takes its own lock, so none is held here.
        for child in children.iter().filter_map(Weak::upgrade) {
            Self(child).trigger();
        }
    }

    pub fn is_triggered(&self) -> bool {
        self.0.is_triggered.load(Ordering::Acquire)
    }

    /// Completes once the shutdown is triggered, at once if it already was.
    pub fn triggered(&self) -> impl Future<Output = ()> + Send + use<> {
        let triggered = self.0.triggered.clone();
        async move {
            // Errs once every handle is dropped, after which nothing can
            // trigger it.
            if triggered.await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// A new `Shutdown` that is triggered when this one is, at once if this
    /// one already was. Triggering the child leaves this one alone.
    pub fn child(&self) -> Shutdown {
        let child = Shutdown::new();
        self.adopt(&child);
        child
    }

    /// Triggers `child` when this is triggered, at once if it already was,
    /// as for a [`child`](Self::child). `child` keeps any parents it had, and
    /// is triggered by whichever is triggered first.
    pub fn adopt(&self, child: &Shutdown) {
        let mut state = self.state();
        if state.trigger.is_none() {
            drop(state);
            child.trigger();
            return;
        }
        // Children no one holds are dropped here, so a parent that outlives
        // many short-lived children doesn't keep a slot for each.
        state.children.retain(|c| c.strong_count() > 0);
        state.children.push(Arc::downgrade(&child.0));
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // Nothing panics while the lock is held, so a poisoned one is still
        // consistent.
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Something that can be shut down: a transport, a server (through its
/// `ServerHandle`), the [`Dispatchers`](crate::Dispatchers) of a service
/// host, or a service's handler.
///
/// [`shutdown`](Self::shutdown) shuts this down, passing the shutdown on to
/// what it owns, and completes once it is done. It never passes it up: shutting
/// a client transport down leaves its server running, and shutting a transport
/// down leaves alone the [`Shutdown`] it was given, and so the other
/// transports given that `Shutdown`.
///
/// What each passes it on to:
///
/// - A server, or an in-process transport, which hosts services: once it has
///   settled the requests in flight, as its [`InFlight`] says, it shuts down
///   each service it hosts (see
///   [`ServiceDispatcher::shutdown`](crate::ServiceDispatcher::shutdown)).
/// - A dispatcher generated by `#[rpc]`: its handler, if it was made with
///   `on_shutdown`, which requires the handler to implement this trait.
/// - A handler: whatever its implementation shuts down, such as the clients
///   it holds. A handler that implements nothing passes it on to nothing.
/// - A wrapping transport, such as [`CancelOn`](crate::CancelOn), or a
///   generated client: the transport it wraps.
///
/// The implementations in this crate start shutting down as soon as
/// `shutdown` is called, before its future is polled. A handler must not
/// await the shutdown of the server or transport running it, which waits for
/// that handler to finish: call `shutdown` and drop the future instead.
pub trait Shutdownable {
    /// Shuts this down, with what it owns, and completes once it has.
    fn shutdown(&self) -> impl Future<Output = ()> + Send;
}

impl<T: Shutdownable + ?Sized> Shutdownable for Arc<T> {
    fn shutdown(&self) -> impl Future<Output = ()> + Send {
        (**self).shutdown()
    }
}

/// `it`'s [`shutdown`](Shutdownable::shutdown), boxed, for keeping the
/// shutdowns of different types together.
pub fn boxed<T: Shutdownable + ?Sized>(it: &T) -> BoxFuture<'_, ()> {
    Box::pin(it.shutdown())
}

/// Completes once its [`Closer`] is dropped. Clones complete together.
#[derive(Clone)]
pub(crate) struct Closed(Shared<oneshot::Receiver<()>>);

/// Held by whatever is closing, such as a driver, until it has closed.
pub(crate) struct Closer(#[allow(dead_code)] oneshot::Sender<()>);

pub(crate) fn closed() -> (Closer, Closed) {
    let (closer, closed) = oneshot::channel();
    (Closer(closer), Closed(closed.shared()))
}

impl Closed {
    pub(crate) fn wait(&self) -> impl Future<Output = ()> + Send + use<> {
        let closed = self.0.clone();
        async move {
            // Nothing is ever sent: the `Closer` is only dropped.
            let _ = closed.await;
        }
    }
}

/// What a transport does with the requests it is running when its
/// [`Shutdown`] is triggered. Requests that arrive later are refused with
/// [`TransportError::ShuttingDown`](crate::TransportError::ShuttingDown).
///
/// Clones share one deadline maker, so one mode can serve many transports.
#[derive(Clone)]
pub enum InFlight {
    /// Lets them run to completion.
    Continue,
    /// Drops them at once.
    Cancel,
    /// Lets them run until a deadline, then drops the rest. See
    /// [`grace`](Self::grace).
    Grace(Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>),
}

impl InFlight {
    /// Lets requests run until the future `deadline` returns completes, then
    /// drops the rest. Each transport calls `deadline` when its shutdown is
    /// triggered, so `|| tokio::time::sleep(grace)` gives them `grace` from
    /// then.
    pub fn grace<D>(deadline: impl Fn() -> D + Send + Sync + 'static) -> Self
    where
        D: Future<Output = ()> + Send + 'static,
    {
        Self::Grace(Arc::new(move || Box::pin(deadline())))
    }

    /// Completes when the requests in flight are to be dropped: at once for
    /// [`Cancel`](Self::Cancel), at the deadline for [`Grace`](Self::Grace),
    /// and never for [`Continue`](Self::Continue). For a transport to call
    /// when its shutdown is triggered, and to await before dropping them.
    pub fn until_cancelled(&self) -> BoxFuture<'static, ()> {
        match self {
            Self::Continue => Box::pin(std::future::pending()),
            Self::Cancel => Box::pin(std::future::ready(())),
            Self::Grace(deadline) => deadline(),
        }
    }
}

impl fmt::Debug for InFlight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Continue => "Continue",
            Self::Cancel => "Cancel",
            Self::Grace(_) => "Grace",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::timeout;

    const SOON: Duration = Duration::from_millis(50);

    #[tokio::test]
    async fn trigger_wakes_every_waiter() {
        let shutdown = Shutdown::new();
        let a = tokio::spawn(shutdown.triggered());
        let b = tokio::spawn(shutdown.clone().triggered());
        tokio::task::yield_now().await;
        assert!(!shutdown.is_triggered());

        shutdown.trigger();
        assert!(shutdown.is_triggered());
        timeout(SOON, a).await.unwrap().unwrap();
        timeout(SOON, b).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn triggering_again_does_nothing() {
        let shutdown = Shutdown::new();
        shutdown.trigger();
        shutdown.trigger();
        assert!(shutdown.is_triggered());
        timeout(SOON, shutdown.triggered()).await.unwrap();
    }

    #[tokio::test]
    async fn never_completes_once_every_handle_is_dropped() {
        let shutdown = Shutdown::new();
        let waiting = shutdown.triggered();
        drop(shutdown);
        assert!(timeout(SOON, waiting).await.is_err());
    }

    #[tokio::test]
    async fn a_dropped_waiter_does_not_stop_the_others() {
        let shutdown = Shutdown::new();
        let mut first = Box::pin(shutdown.triggered());
        assert!(timeout(SOON, &mut first).await.is_err());
        drop(first);

        let second = tokio::spawn(shutdown.triggered());
        shutdown.trigger();
        timeout(SOON, second).await.unwrap().unwrap();
    }
}

#[cfg(test)]
mod model_tests {
    use super::*;
    use hegel::TestCase;
    use hegel::generators as gs;
    use hegel::stateful::machine;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Wake, Waker};
    use std::thread::Thread;
    use std::time::{Duration, Instant};

    type Triggered = Pin<Box<dyn Future<Output = ()> + Send>>;

    /// A waker that records being woken.
    #[derive(Default)]
    struct Flag(AtomicBool);

    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    /// A waker that unparks the thread waiting on it.
    struct Unpark(Thread);

    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    fn poll_once(future: &mut Triggered, waker: &Waker) -> bool {
        future
            .as_mut()
            .poll(&mut Context::from_waker(waker))
            .is_ready()
    }

    // A fresh `triggered()` may be pending for a moment even once triggered:
    // `Shared` makes a clone wait while another thread polls. Hence this
    // only means "not yet" while a trigger may be running.
    fn is_ready_now(shutdown: &Shutdown) -> bool {
        poll_once(
            &mut (Box::pin(shutdown.triggered()) as Triggered),
            Waker::noop(),
        )
    }

    /// Whether `triggered()` completes on this thread within a second.
    fn completes(shutdown: &Shutdown) -> bool {
        let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut future: Triggered = Box::pin(shutdown.triggered());
        let deadline = Instant::now() + Duration::from_secs(1);
        while !poll_once(&mut future, &waker) {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            std::thread::park_timeout(left);
        }
        true
    }

    /// Clones of one `Shutdown`, triggered and watched from Hegel's worker
    /// threads.
    struct Model {
        handles: Mutex<Vec<Shutdown>>,
        // Bracket every trigger call: `started` is set before one, `done`
        // once it returns. Between them, either answer is allowed.
        started: AtomicBool,
        done: AtomicBool,
        /// Waiters that were pending when polled, with their wakers.
        waiters: Mutex<Vec<(Triggered, Arc<Flag>)>>,
    }

    impl Model {
        fn pick(&self, tc: &TestCase) -> Shutdown {
            let handles = self.handles.lock().unwrap();
            let i = tc.draw(gs::integers::<usize>().max_value(handles.len() - 1));
            handles[i].clone()
        }
    }

    #[hegel::concurrent_state_machine]
    impl Model {
        #[rule]
        fn clone_handle(&self, tc: TestCase) {
            let handle = self.pick(&tc);
            self.handles.lock().unwrap().push(handle);
        }

        #[rule]
        fn trigger(&self, tc: TestCase) {
            let handle = self.pick(&tc);
            self.started.store(true, Ordering::SeqCst);
            handle.trigger();
            self.done.store(true, Ordering::SeqCst);
            assert!(handle.is_triggered());
            assert!(completes(&handle));
        }

        #[rule]
        fn observe(&self, tc: TestCase) {
            let handle = self.pick(&tc);
            let done = self.done.load(Ordering::SeqCst);
            let ready = is_ready_now(&handle);
            let triggered = handle.is_triggered();
            let started = self.started.load(Ordering::SeqCst);
            if done {
                assert!(triggered, "a trigger returned, yet not is_triggered");
                assert!(
                    completes(&handle),
                    "a trigger returned, yet triggered() never completes"
                );
            }
            if !started {
                assert!(
                    !ready && !triggered,
                    "not triggered, yet ready {ready}, is_triggered {triggered}"
                );
            }
            assert!(!ready || triggered, "ready before is_triggered");
        }

        #[rule]
        fn wait(&self, tc: TestCase) {
            let handle = self.pick(&tc);
            let flag = Arc::new(Flag::default());
            let mut waiter: Triggered = Box::pin(handle.triggered());
            if poll_once(&mut waiter, &Waker::from(flag.clone())) {
                assert!(
                    self.started.load(Ordering::SeqCst),
                    "ready before any trigger"
                );
            } else {
                self.waiters.lock().unwrap().push((waiter, flag));
            }
        }

        // Runs only between steps, when no rule is in flight, so the
        // answers must match exactly.
        #[invariant]
        fn agrees_with_the_model(&self, _: TestCase) {
            let triggered = self.done.load(Ordering::SeqCst);
            assert_eq!(self.started.load(Ordering::SeqCst), triggered);
            for handle in self.handles.lock().unwrap().iter() {
                assert_eq!(handle.is_triggered(), triggered);
                assert_eq!(is_ready_now(handle), triggered);
            }
            self.waiters.lock().unwrap().retain_mut(|(waiter, flag)| {
                assert_eq!(
                    flag.0.load(Ordering::SeqCst),
                    triggered,
                    "waiter woken wrongly"
                );
                let ready = poll_once(waiter, &Waker::from(flag.clone()));
                assert_eq!(ready, triggered);
                !ready
            });
        }
    }

    #[hegel::test]
    fn shutdown_matches_a_single_flag(tc: TestCase) {
        let m = Model {
            handles: Mutex::new(vec![Shutdown::new()]),
            started: AtomicBool::new(false),
            done: AtomicBool::new(false),
            waiters: Mutex::new(Vec::new()),
        };
        machine(m).max_concurrency(4).run_concurrent(tc);
    }
}
