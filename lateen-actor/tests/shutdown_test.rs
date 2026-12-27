//! Stopping actors with the `Shutdown` and `InFlight` that stop transports
//! and servers, including actors that hold each other's references.

use lateen::{CallError, InFlight, Owned, Shutdown, TransportError};
use lateen_actor::{Actor, ActorRef, Context, Handled, MailboxConfig};
use std::{
    future::IntoFuture,
    pin::pin,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinHandle;

async fn within<F: IntoFuture>(f: F) -> F::Output {
    match tokio::time::timeout(Duration::from_secs(5), f).await {
        Ok(output) => output,
        Err(_) => panic!("timed out"),
    }
}

/// Whether `f` is still waiting once everything else has settled: time is
/// paused in these tests, so the clock moves only when every task is idle.
async fn waits<F: IntoFuture>(f: F) -> bool {
    tokio::time::timeout(Duration::from_secs(1), f)
        .await
        .is_err()
}

#[lateen::rpc(local)]
pub trait Peer {
    /// Keeps `peer`, a strong reference.
    fn link(&self, peer: ActorRef<PeerRequest>);
    /// Records `n`.
    async fn note(&self, n: u32) -> u32;
    /// Tells the peer `note(n)`.
    fn pass(&self, n: u32);
}

/// Records what it handles, and counts itself dropped.
struct Node {
    peer: Option<ActorRef<PeerRequest>>,
    noted: Arc<Mutex<Vec<u32>>>,
    dropped: Arc<AtomicUsize>,
}

impl Drop for Node {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

impl Actor<PeerRequest> for Node {
    type Reply = Owned<PeerResponse>;

    fn handle(
        &mut self,
        req: PeerRequest,
        cx: &mut Context<Self, PeerRequest>,
    ) -> Handled<Self::Reply> {
        match req {
            PeerRequest::Link(peer) => {
                self.peer = Some(peer);
                cx.reply(PeerResponse::Link(()))
            }
            PeerRequest::Note(n) => {
                self.noted
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(n);
                cx.reply(PeerResponse::Note(n))
            }
            PeerRequest::Pass(n) => {
                if let Some(peer) = &self.peer {
                    cx.tell(peer, PeerRequest::Note(n));
                }
                cx.reply(PeerResponse::Pass(()))
            }
        }
    }
}

/// A node: its reference, its driver, what it records, and the count of
/// nodes dropped that it adds to.
struct Built<D> {
    actor: ActorRef<PeerRequest>,
    driver: D,
    noted: Arc<Mutex<Vec<u32>>>,
}

impl<D> Built<D> {
    fn client(&self) -> PeerClient<ActorRef<PeerRequest>> {
        PeerClient::new(self.actor.clone())
    }
}

/// A node whose driver is not yet running.
fn node(
    config: MailboxConfig,
    dropped: &Arc<AtomicUsize>,
) -> Built<impl Future<Output = ()> + Send + use<>> {
    let noted = Arc::default();
    let (actor, driver) = config.build(Node {
        peer: None,
        noted: Arc::clone(&noted),
        dropped: Arc::clone(dropped),
    });
    Built {
        actor,
        driver,
        noted,
    }
}

/// A node with its driver spawned.
fn running(config: MailboxConfig, dropped: &Arc<AtomicUsize>) -> Built<JoinHandle<()>> {
    let Built {
        actor,
        driver,
        noted,
    } = node(config, dropped);
    Built {
        actor,
        driver: tokio::spawn(driver),
        noted,
    }
}

#[tokio::test(start_paused = true)]
async fn actors_that_hold_each_others_references_still_stop() {
    let shutdown = Shutdown::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    let config = MailboxConfig::default().shutdown(shutdown.clone(), InFlight::Continue);
    let a = running(config.clone(), &dropped);
    let b = running(config, &dropped);
    a.client().link(b.actor.clone()).await.unwrap();
    b.client().link(a.actor.clone()).await.unwrap();
    a.client().pass(1).await.unwrap();
    b.client().pass(2).await.unwrap();
    within(a.client().note(0)).await.unwrap();
    within(b.client().note(0)).await.unwrap();
    assert_eq!(*a.noted.lock().unwrap(), [2, 0]);
    assert_eq!(*b.noted.lock().unwrap(), [1, 0]);

    // Every reference from outside is gone, but each keeps the other alive.
    let (mut a_driver, mut b_driver) = (a.driver, b.driver);
    drop((a.actor, b.actor));
    assert!(waits(&mut a_driver).await, "a stopped while b held it");
    assert!(waits(&mut b_driver).await, "b stopped while a held it");
    assert_eq!(dropped.load(Ordering::SeqCst), 0);

    shutdown.trigger();
    within(a_driver).await.unwrap();
    within(b_driver).await.unwrap();
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn an_actor_that_holds_its_own_reference_still_stops() {
    let shutdown = Shutdown::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    let config = MailboxConfig::default().shutdown(shutdown.clone(), InFlight::Continue);
    let node = running(config, &dropped);
    node.client().link(node.actor.clone()).await.unwrap();
    // It tells itself through the reference it holds.
    node.client().pass(7).await.unwrap();
    within(node.client().note(0)).await.unwrap();
    assert_eq!(*node.noted.lock().unwrap(), [7, 0]);

    let mut driver = node.driver;
    drop(node.actor);
    assert!(waits(&mut driver).await, "it stopped while holding itself");

    shutdown.trigger();
    within(driver).await.unwrap();
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn continue_handles_what_is_in_the_mailbox_then_refuses() {
    let shutdown = Shutdown::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    let node = node(
        MailboxConfig::default()
            .queue_len(2)
            .shutdown(shutdown.clone(), InFlight::Continue),
        &dropped,
    );
    let client = node.client();
    let mut first = pin!(client.note(1).into_future());
    let mut second = pin!(client.note(2).into_future());
    // Waiting for room in a full mailbox.
    let mut third = pin!(client.note(3).into_future());
    assert!(waits(first.as_mut()).await);
    assert!(waits(second.as_mut()).await);
    assert!(waits(third.as_mut()).await);

    shutdown.trigger();
    // Refused before it reaches the mailbox, so it did not run.
    assert!(matches!(
        client.note(4).await,
        Err(CallError::Transport(TransportError::ShuttingDown))
    ));
    let driver = tokio::spawn(node.driver);
    // The sender waiting for room is woken, and refused.
    assert!(matches!(
        within(third).await,
        Err(CallError::Transport(TransportError::ShuttingDown))
    ));
    // What was already in the mailbox is handled.
    assert_eq!(within(first).await.unwrap(), 1);
    assert_eq!(within(second).await.unwrap(), 2);
    assert_eq!(*node.noted.lock().unwrap(), [1, 2]);
    assert!(matches!(
        client.pass(5).fire_and_forget().await,
        Err(TransportError::ShuttingDown)
    ));
    // Stopped even though `client` still holds a reference.
    within(driver).await.unwrap();
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn cancel_fails_the_calls_in_the_mailbox_as_not_run() {
    let shutdown = Shutdown::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    let node = node(
        MailboxConfig::default().shutdown(shutdown.clone(), InFlight::Cancel),
        &dropped,
    );
    let client = node.client();
    let mut queued = pin!(client.note(1).into_future());
    assert!(waits(queued.as_mut()).await);

    shutdown.trigger();
    let driver = tokio::spawn(node.driver);
    assert!(matches!(
        within(queued).await,
        Err(CallError::Transport(TransportError::ShuttingDown))
    ));
    within(driver).await.unwrap();
    assert!(node.noted.lock().unwrap().is_empty());
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn grace_stops_waiting_for_tells_at_its_deadline() {
    let shutdown = Shutdown::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    // `stuck` never runs, so a tell to it waits for good once its mailbox
    // is full.
    let stuck = node(MailboxConfig::default().queue_len(1), &dropped);
    let node = running(
        MailboxConfig::default().shutdown(
            shutdown.clone(),
            InFlight::grace(|| tokio::time::sleep(Duration::from_secs(2))),
        ),
        &dropped,
    );
    node.client().link(stuck.actor.clone()).await.unwrap();
    node.client().pass(1).await.unwrap();
    node.client().pass(2).await.unwrap();

    shutdown.trigger();
    let started = tokio::time::Instant::now();
    within(node.driver).await.unwrap();
    assert_eq!(started.elapsed(), Duration::from_secs(2));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}
