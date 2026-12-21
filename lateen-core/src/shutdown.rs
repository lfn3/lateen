use crate::BoxFuture;
use futures_channel::oneshot;
use futures_util::future::{FutureExt, Shared};
use std::{
    fmt,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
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
#[derive(Clone, Debug)]
pub struct Shutdown(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    /// Taken by the first trigger.
    trigger: Mutex<Option<oneshot::Sender<()>>>,
    triggered: Shared<oneshot::Receiver<()>>,
    // Set by the first trigger, so checking needs no lock.
    is_triggered: AtomicBool,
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
            trigger: Mutex::new(Some(trigger)),
            triggered: triggered.shared(),
            is_triggered: AtomicBool::new(false),
        }))
    }

    /// Starts the shutdown. Triggering it again does nothing.
    pub fn trigger(&self) {
        let trigger = self.trigger_slot().take();
        if let Some(trigger) = trigger {
            self.0.is_triggered.store(true, Ordering::Release);
            let _ = trigger.send(());
        }
    }

    pub fn is_triggered(&self) -> bool {
        self.0.is_triggered.load(Ordering::Acquire)
    }

    /// Completes once the shutdown is triggered, at once if it already was.
    pub fn triggered(&self) -> impl Future<Output = ()> + Send + 'static {
        let triggered = self.0.triggered.clone();
        async move {
            // Errs once every handle is dropped, after which nothing can
            // trigger it.
            if triggered.await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    fn trigger_slot(&self) -> MutexGuard<'_, Option<oneshot::Sender<()>>> {
        // Nothing panics while the lock is held, so a poisoned one is still
        // consistent.
        self.0
            .trigger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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
