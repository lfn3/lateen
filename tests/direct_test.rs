//! `DirectTransport`: requests move to their handlers unencoded, and a
//! fire-and-forget request returns once admitted, so services that send to
//! themselves or to each other don't wait on themselves. Also the admission
//! it shares with `InMemoryTransport`.

use lateen::{
    BoxFuture, CallError, Direct, DirectBuilder, DirectTransport, InFlight, InMemoryTransport,
    Reply, ServiceDispatcher, Shutdown, Transport, TransportError, WeakDirectTransport, rpc,
};
use std::{
    future::IntoFuture,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};

/// Bounds every await so a regression fails the test rather than hanging it.
async fn within<F: IntoFuture>(f: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), f)
        .await
        .expect("timed out")
}

/// Builds the transport and spawns its driver.
fn spawned(builder: DirectBuilder) -> DirectTransport {
    let (transport, driver) = builder.build();
    tokio::spawn(driver);
    transport
}

// ── A generated service ───────────────────────────────────────────────────────

#[rpc]
pub trait Work {
    /// Waits for the gate to open, then reports `n`.
    async fn run(&self, n: u32);
    async fn echo(&self, text: String) -> Result<String, String>;
    async fn boom(&self) -> u32;
    /// Reports `n` at once, with no `.await`.
    fn log(&self, n: u32);
}

struct Worker {
    gate: watch::Receiver<bool>,
    done: mpsc::UnboundedSender<u32>,
}

impl Work for Worker {
    async fn run(&self, n: u32) {
        let _ = self.gate.clone().wait_for(|&open| open).await;
        let _ = self.done.send(n);
    }

    async fn echo(&self, text: String) -> Result<String, String> {
        if text.is_empty() {
            Err("nothing to echo".into())
        } else {
            Ok(text)
        }
    }

    async fn boom(&self) -> u32 {
        panic!("boom")
    }

    fn log(&self, n: u32) {
        let _ = self.done.send(n);
    }
}

fn worker() -> (
    WorkClient<DirectTransport>,
    watch::Sender<bool>,
    mpsc::UnboundedReceiver<u32>,
) {
    let (gate, gate_rx) = watch::channel(false);
    let (done, done_rx) = mpsc::unbounded_channel();
    let transport = spawned(
        DirectTransport::builder().register(WorkDispatcher::new(Worker {
            gate: gate_rx,
            done,
        })),
    );
    (WorkClient::new(transport), gate, done_rx)
}

#[tokio::test]
async fn calls_return_replies_and_service_errors() {
    let (client, _gate, _done) = worker();
    assert_eq!(client.echo("hi".into()).await.unwrap(), "hi");
    let refused = client.echo(String::new()).await;
    assert!(matches!(refused, Err(CallError::Service(e)) if e == "nothing to echo"));
}

#[tokio::test]
async fn fire_and_forget_returns_before_the_handler_runs() {
    let (client, gate, mut done) = worker();
    within(client.run(1).fire_and_forget()).await.unwrap();
    within(client.run(2).fire_and_forget()).await.unwrap();
    tokio::task::yield_now().await;
    assert!(
        done.try_recv().is_err(),
        "a handler ran before its gate opened"
    );

    gate.send_replace(true);
    let mut ran = [within(done.recv()).await, within(done.recv()).await];
    ran.sort();
    assert_eq!(ran, [Some(1), Some(2)]);
}

/// Admitting a request doesn't start its handler, even one with no `.await`:
/// that runs on the driver.
#[tokio::test]
async fn fire_and_forget_runs_no_handler_on_the_senders_task() {
    let (client, _gate, mut done) = worker();
    within(client.log(7).fire_and_forget()).await.unwrap();
    assert!(
        done.try_recv().is_err(),
        "the handler ran while being admitted"
    );
    assert_eq!(within(done.recv()).await, Some(7));
}

#[tokio::test]
async fn a_panicking_handler_fails_only_its_call() {
    let (client, gate, mut done) = worker();
    gate.send_replace(true);
    let Err(CallError::Protocol(msg)) = client.boom().await else {
        panic!("a panicking handler's call should fail");
    };
    assert_eq!(msg, "handler panicked: Work.boom");
    assert_eq!(client.echo("still".into()).await.unwrap(), "still");

    // The driver keeps running fire-and-forget requests after one panics.
    client.boom().fire_and_forget().await.unwrap();
    client.run(3).fire_and_forget().await.unwrap();
    assert_eq!(within(done.recv()).await, Some(3));
    assert_eq!(client.echo("and still".into()).await.unwrap(), "and still");
}

#[tokio::test]
async fn fire_and_forget_fails_once_the_driver_is_gone() {
    let (gate, gate_rx) = watch::channel(true);
    let (done, mut done_rx) = mpsc::unbounded_channel();
    let (transport, driver) = DirectTransport::builder()
        .register(WorkDispatcher::new(Worker {
            gate: gate_rx,
            done,
        }))
        .build();
    drop(driver);
    let client = WorkClient::new(transport);

    let sent = client.run(1).fire_and_forget().await;
    assert!(matches!(sent, Err(TransportError::ConnectionClosed)));
    assert!(done_rx.try_recv().is_err());
    // Calls run on the caller's task, so they still work.
    assert_eq!(client.echo("hi".into()).await.unwrap(), "hi");
    drop(gate);
}

#[tokio::test]
async fn the_driver_completes_once_its_transports_and_handlers_are_done() {
    let (gate, gate_rx) = watch::channel(false);
    let (done, mut done_rx) = mpsc::unbounded_channel();
    let (transport, driver) = DirectTransport::builder()
        .register(WorkDispatcher::new(Worker {
            gate: gate_rx,
            done,
        }))
        .build();
    let driver = tokio::spawn(driver);
    let client = WorkClient::new(transport);
    client.run(1).fire_and_forget().await.unwrap();
    drop(client);

    // Still running the handler, which waits on the gate.
    tokio::task::yield_now().await;
    assert!(!driver.is_finished());
    gate.send_replace(true);
    within(driver).await.unwrap();
    assert_eq!(done_rx.recv().await, Some(1));
}

#[tokio::test]
async fn an_unknown_service_is_a_protocol_error() {
    let client = WorkClient::new(spawned(DirectTransport::builder()));
    let Err(CallError::Protocol(msg)) = client.echo("hi".into()).await else {
        panic!("a call to an unregistered service should fail");
    };
    assert_eq!(msg, "unknown service: Work");
    // Dropped, as a server drops a fire-and-forget request it cannot route.
    client.run(1).fire_and_forget().await.unwrap();
}

// ── Actors that send to themselves and to each other ─────────────────────────

/// Passes a number back and forth, one less each time.
#[rpc(local)]
pub trait Rally {
    async fn hit(&self, n: u32);
}

/// Queues each request for one worker while admitting it, as an actor's
/// mailbox would. Holds one at most, so admitting waits while it is full.
/// The reply is ready once the worker has handled the request.
struct Mailbox(mpsc::Sender<(u32, oneshot::Sender<()>)>);

impl ServiceDispatcher for Mailbox {
    type Request<'a> = RallyRequest;

    #[expect(clippy::async_yields_async, reason = "admitting yields the reply")]
    fn dispatch<'a>(&'a self, req: RallyRequest) -> BoxFuture<'a, Reply<'a, RallyRequest>> {
        Box::pin(async move {
            let RallyRequest::Hit(n) = req;
            let (handled, handled_rx) = oneshot::channel();
            let _ = self.0.send((n, handled)).await;
            let reply: Reply<'_, RallyRequest> = Box::pin(async move {
                let _ = handled_rx.await;
                RallyResponse::Hit(())
            });
            reply
        })
    }
}

/// Starts an actor that handles one number at a time: it reports `n`, then
/// sends `n - 1` to its peer and waits until the peer has admitted it. Send
/// it its peer before the first number.
fn player() -> (
    Mailbox,
    oneshot::Sender<RallyClient<DirectTransport>>,
    mpsc::UnboundedReceiver<u32>,
) {
    let (mailbox, mut letters) = mpsc::channel::<(u32, oneshot::Sender<()>)>(1);
    let (peer_tx, peer_rx) = oneshot::channel::<RallyClient<DirectTransport>>();
    let (handled, handled_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let Ok(peer) = peer_rx.await else { return };
        while let Some((n, done)) = letters.recv().await {
            let _ = handled.send(n);
            if n > 0 {
                peer.hit(n - 1).fire_and_forget().await.unwrap();
            }
            let _ = done.send(());
        }
    });
    (Mailbox(mailbox), peer_tx, handled_rx)
}

/// Every number `handled` reports, up to and including `last`.
async fn handled_until(handled: &mut mpsc::UnboundedReceiver<u32>, last: u32) -> Vec<u32> {
    let mut seen = Vec::new();
    while let Some(n) = within(handled.recv()).await {
        seen.push(n);
        if n == last {
            break;
        }
    }
    seen
}

#[tokio::test]
async fn an_actor_can_send_to_itself() {
    let (mailbox, peer, mut handled) = player();
    let transport = spawned(DirectTransport::builder().register(mailbox));
    let _ = peer.send(RallyClient::new(transport.clone()));

    within(RallyClient::new(transport).hit(100).fire_and_forget())
        .await
        .unwrap();
    let seen = handled_until(&mut handled, 0).await;
    assert_eq!(seen, (0..=100).rev().collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_actors_can_send_to_each_other() {
    let (a_mailbox, a_peer, mut a_handled) = player();
    let (b_mailbox, b_peer, mut b_handled) = player();
    let a = spawned(DirectTransport::builder().register(a_mailbox));
    let b = spawned(DirectTransport::builder().register(b_mailbox));
    let _ = a_peer.send(RallyClient::new(b.clone()));
    let _ = b_peer.send(RallyClient::new(a.clone()));

    within(RallyClient::new(a).hit(100).fire_and_forget())
        .await
        .unwrap();
    let a_seen = handled_until(&mut a_handled, 0).await;
    let b_seen = handled_until(&mut b_handled, 1).await;
    assert_eq!(a_seen, (0..=100).rev().step_by(2).collect::<Vec<_>>());
    assert_eq!(b_seen, (1..=99).rev().step_by(2).collect::<Vec<_>>());
}

// ── Admission ─────────────────────────────────────────────────────────────────

/// Records the requests it admits, in order, and the most it was ever
/// admitting at once.
#[derive(Clone, Default)]
struct Overlap {
    admitting: Arc<AtomicUsize>,
    most: Arc<AtomicUsize>,
    order: Arc<Mutex<Vec<u32>>>,
}

impl ServiceDispatcher for Overlap {
    type Request<'a> = RallyRequest;

    #[expect(clippy::async_yields_async, reason = "admitting yields the reply")]
    fn dispatch<'a>(&'a self, req: RallyRequest) -> BoxFuture<'a, Reply<'a, RallyRequest>> {
        Box::pin(async move {
            let now = self.admitting.fetch_add(1, Ordering::SeqCst) + 1;
            self.most.fetch_max(now, Ordering::SeqCst);
            // Let other senders run, to catch any admitted alongside.
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }
            let RallyRequest::Hit(n) = req;
            self.order.lock().unwrap().push(n);
            self.admitting.fetch_sub(1, Ordering::SeqCst);
            let reply: Reply<'_, RallyRequest> =
                Box::pin(std::future::ready(RallyResponse::Hit(())));
            reply
        })
    }
}

/// Sends requests from many tasks sharing `transport`, and checks they were
/// admitted one at a time, and each task's in the order it sent them, calls
/// and fire-and-forget requests alike.
async fn check_admitted_one_at_a_time<T: Transport<Format = Direct>>(
    transport: T,
    overlap: &Overlap,
) {
    const TASKS: u32 = 8;
    const EACH: u32 = 50;
    let senders: Vec<_> = (0..TASKS)
        .map(|task| {
            let client = RallyClient::new(transport.clone());
            tokio::spawn(async move {
                for i in 0..EACH {
                    let n = task * 1000 + i;
                    if i % 3 == 0 {
                        client.hit(n).await.unwrap();
                    } else {
                        client.hit(n).fire_and_forget().await.unwrap();
                    }
                }
            })
        })
        .collect();
    for sender in senders {
        within(sender).await.unwrap();
    }

    assert_eq!(overlap.most.load(Ordering::SeqCst), 1);
    let order = overlap.order.lock().unwrap();
    assert_eq!(order.len(), (TASKS * EACH) as usize);
    for task in 0..TASKS {
        let sent: Vec<u32> = order.iter().copied().filter(|n| n / 1000 == task).collect();
        assert_eq!(sent, (0..EACH).map(|i| task * 1000 + i).collect::<Vec<_>>());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_are_admitted_one_at_a_time_in_order() {
    let overlap = Overlap::default();
    let transport = spawned(DirectTransport::builder().register(overlap.clone()));
    check_admitted_one_at_a_time(transport, &overlap).await;
}

/// `InMemoryTransport` shares the direct transport's admission, so it keeps
/// the same promise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_memory_admits_one_at_a_time_too() {
    let overlap = Overlap::default();
    let transport = InMemoryTransport::<Direct>::builder()
        .register(overlap.clone())
        .build();
    check_admitted_one_at_a_time(transport, &overlap).await;
}

// ── The driver going while a tell is admitted ─────────────────────────────────

/// Admits each request once the gate opens, reporting when it starts
/// admitting one and when one runs.
struct GatedRally {
    gate: watch::Receiver<bool>,
    admitting: mpsc::UnboundedSender<u32>,
    ran: mpsc::UnboundedSender<u32>,
}

impl ServiceDispatcher for GatedRally {
    type Request<'a> = RallyRequest;

    #[expect(clippy::async_yields_async, reason = "admitting yields the reply")]
    fn dispatch<'a>(&'a self, req: RallyRequest) -> BoxFuture<'a, Reply<'a, RallyRequest>> {
        Box::pin(async move {
            let RallyRequest::Hit(n) = req;
            let _ = self.admitting.send(n);
            let _ = self.gate.clone().wait_for(|&open| open).await;
            let ran = self.ran.clone();
            let reply: Reply<'_, RallyRequest> = Box::pin(async move {
                let _ = ran.send(n);
                RallyResponse::Hit(())
            });
            reply
        })
    }
}

#[tokio::test]
async fn a_tell_fails_if_the_driver_goes_while_it_is_admitted() {
    let (gate, gate_rx) = watch::channel(false);
    let (admitting, mut admitting_rx) = mpsc::unbounded_channel();
    let (ran, mut ran_rx) = mpsc::unbounded_channel();
    let (transport, driver) = DirectTransport::builder()
        .register(GatedRally {
            gate: gate_rx,
            admitting,
            ran,
        })
        .build();
    let client = RallyClient::new(transport);
    let tell = tokio::spawn(async move { client.hit(1).fire_and_forget().await });

    assert_eq!(within(admitting_rx.recv()).await, Some(1));
    drop(driver);
    gate.send_replace(true);
    let sent = within(tell).await.unwrap();
    assert!(matches!(sent, Err(TransportError::ConnectionClosed)));
    assert!(
        ran_rx.try_recv().is_err(),
        "the handler ran without a driver"
    );
}

// ── A full queue ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_tell_waits_while_the_queue_is_full() {
    let (_gate, gate_rx) = watch::channel(true);
    let (done, mut done_rx) = mpsc::unbounded_channel();
    let (transport, driver) = DirectTransport::builder()
        .register(WorkDispatcher::new(Worker {
            gate: gate_rx,
            done,
        }))
        .queue_len(2)
        .build();
    let client = WorkClient::new(transport);

    // With no driver running, the queue fills and a tell waits for room.
    let mut sent = 0;
    let waiting = loop {
        let mut tell = Box::pin(client.run(sent).fire_and_forget());
        if tokio::time::timeout(Duration::from_millis(20), &mut tell)
            .await
            .is_err()
        {
            break tell;
        }
        sent += 1;
        assert!(sent <= 10, "a tell never waited for room");
    };
    assert_eq!(sent, 2, "the queue holds as many as its length");

    tokio::spawn(driver);
    within(waiting).await.unwrap();
    let mut ran = Vec::new();
    for _ in 0..=sent {
        ran.push(within(done_rx.recv()).await.unwrap());
    }
    ran.sort();
    assert_eq!(ran, (0..=sent).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_tell_waiting_for_room_fails_once_the_driver_is_gone() {
    let (_gate, gate_rx) = watch::channel(true);
    let (done, mut done_rx) = mpsc::unbounded_channel();
    let (transport, driver) = DirectTransport::builder()
        .register(WorkDispatcher::new(Worker {
            gate: gate_rx,
            done,
        }))
        .queue_len(1)
        .build();
    let client = WorkClient::new(transport);
    within(client.run(0).fire_and_forget()).await.unwrap();

    let mut waiting = Box::pin(client.run(1).fire_and_forget());
    let early = tokio::time::timeout(Duration::from_millis(20), &mut waiting).await;
    assert!(early.is_err(), "sent with the queue full");
    drop(driver);
    let sent = within(waiting).await;
    assert!(matches!(sent, Err(TransportError::ConnectionClosed)));
    assert!(
        done_rx.try_recv().is_err(),
        "a handler ran without a driver"
    );
}

// ── Weak handles ──────────────────────────────────────────────────────────────

#[rpc]
pub trait Countdown {
    /// Reports `n`, then tells itself `n - 1`, down to zero.
    async fn count(&self, n: u32);
}

struct Counter {
    me: OnceLock<CountdownClient<WeakDirectTransport>>,
    seen: mpsc::UnboundedSender<u32>,
}

impl Countdown for Counter {
    async fn count(&self, n: u32) {
        let _ = self.seen.send(n);
        if n > 0 {
            let me = self.me.get().expect("set after build");
            me.count(n - 1).fire_and_forget().await.unwrap();
        }
    }
}

/// A handler on the driver tells its own service, and holding only a weak
/// handle to it lets the driver complete once the transport is dropped.
#[tokio::test]
async fn a_handler_can_tell_itself_through_a_weak_handle() {
    let (seen, mut seen_rx) = mpsc::unbounded_channel();
    let counter = Arc::new(Counter {
        me: OnceLock::new(),
        seen,
    });
    let (transport, driver) = DirectTransport::builder()
        .register(CountdownDispatcher::from_arc(Arc::clone(&counter)))
        .build();
    let driver = tokio::spawn(driver);
    let _ = counter.me.set(CountdownClient::new(transport.downgrade()));

    let client = CountdownClient::new(transport);
    within(client.count(20).fire_and_forget()).await.unwrap();
    let mut counted = Vec::new();
    while let Some(n) = within(seen_rx.recv()).await {
        counted.push(n);
        if n == 0 {
            break;
        }
    }
    assert_eq!(counted, (0..=20).rev().collect::<Vec<_>>());
    drop(client);
    within(driver).await.unwrap();
}

#[tokio::test]
async fn a_weak_handle_fails_once_the_transport_is_gone() {
    let (_gate, gate_rx) = watch::channel(true);
    let (done, _done_rx) = mpsc::unbounded_channel();
    let (transport, driver) = DirectTransport::builder()
        .register(WorkDispatcher::new(Worker {
            gate: gate_rx,
            done,
        }))
        .build();
    let driver = tokio::spawn(driver);
    let weak = transport.downgrade();
    assert!(weak.upgrade().is_some());
    drop(transport);
    within(driver).await.unwrap();

    let client = WorkClient::new(weak);
    let called = client.echo("hi".into()).await;
    assert!(matches!(
        called,
        Err(CallError::Transport(TransportError::ConnectionClosed))
    ));
    let sent = client.run(1).fire_and_forget().await;
    assert!(matches!(sent, Err(TransportError::ConnectionClosed)));
}

// ── Shutdown ──────────────────────────────────────────────────────────────────

/// A worker's transport that shuts down on `shutdown`, with its driver
/// spawned. The gate starts closed.
fn shut_worker(
    in_flight: InFlight,
) -> (
    DirectTransport,
    Shutdown,
    tokio::task::JoinHandle<()>,
    watch::Sender<bool>,
    mpsc::UnboundedReceiver<u32>,
) {
    let (gate, gate_rx) = watch::channel(false);
    let (done, done_rx) = mpsc::unbounded_channel();
    let shutdown = Shutdown::new();
    let (transport, driver) = DirectTransport::builder()
        .register(WorkDispatcher::new(Worker {
            gate: gate_rx,
            done,
        }))
        .shutdown(shutdown.clone(), in_flight)
        .build();
    let driver = tokio::spawn(driver);
    (transport, shutdown, driver, gate, done_rx)
}

/// Whether `driver` is still running after a moment.
async fn still_running(driver: &mut tokio::task::JoinHandle<()>) -> bool {
    tokio::time::timeout(Duration::from_millis(20), driver)
        .await
        .is_err()
}

/// A grace period that ends when the returned sender sends `true` or is
/// dropped.
fn grace_until() -> (watch::Sender<bool>, InFlight) {
    let (end, ended) = watch::channel(false);
    let in_flight = InFlight::grace(move || {
        let mut ended = ended.clone();
        async move {
            let _ = ended.wait_for(|&ended| ended).await;
        }
    });
    (end, in_flight)
}

#[tokio::test]
async fn after_a_shutdown_requests_are_refused_and_the_driver_completes() {
    let (transport, shutdown, driver, _gate, _done) = shut_worker(InFlight::Continue);
    let client = WorkClient::new(transport);
    shutdown.trigger();
    // Though the client is still held.
    within(driver).await.unwrap();

    let called = within(client.echo("hi".into())).await;
    assert!(matches!(
        called,
        Err(CallError::Transport(TransportError::ShuttingDown))
    ));
    let sent = within(client.run(1).fire_and_forget()).await;
    assert!(matches!(sent, Err(TransportError::ShuttingDown)));
}

#[tokio::test]
async fn continue_lets_running_tells_finish() {
    let (transport, shutdown, mut driver, gate, mut done) = shut_worker(InFlight::Continue);
    let client = WorkClient::new(transport);
    within(client.run(1).fire_and_forget()).await.unwrap();
    shutdown.trigger();
    assert!(still_running(&mut driver).await, "a tell was dropped");

    gate.send_replace(true);
    assert_eq!(within(done.recv()).await, Some(1));
    within(driver).await.unwrap();
}

#[tokio::test]
async fn cancel_drops_running_tells_and_their_handler() {
    let (transport, shutdown, driver, _gate, mut done) = shut_worker(InFlight::Cancel);
    let client = WorkClient::new(transport);
    for n in 0..3 {
        within(client.run(n).fire_and_forget()).await.unwrap();
    }
    shutdown.trigger();
    within(driver).await.unwrap();
    // The handler, and the sender it holds, is gone, though the client is not.
    assert_eq!(within(done.recv()).await, None);
}

#[tokio::test]
async fn grace_drops_running_tells_at_the_deadline() {
    let (end, in_flight) = grace_until();
    let (transport, shutdown, mut driver, _gate, mut done) = shut_worker(in_flight);
    let client = WorkClient::new(transport);
    within(client.run(1).fire_and_forget()).await.unwrap();
    shutdown.trigger();
    assert!(
        still_running(&mut driver).await,
        "dropped before the deadline"
    );

    end.send_replace(true);
    within(driver).await.unwrap();
    assert_eq!(within(done.recv()).await, None);
}

#[tokio::test]
async fn grace_lets_tells_that_finish_in_time_finish() {
    let (_end, in_flight) = grace_until();
    let (transport, shutdown, driver, gate, mut done) = shut_worker(in_flight);
    let client = WorkClient::new(transport);
    within(client.run(1).fire_and_forget()).await.unwrap();
    shutdown.trigger();
    gate.send_replace(true);
    assert_eq!(within(done.recv()).await, Some(1));
    within(driver).await.unwrap();
}

#[tokio::test]
async fn a_tell_waiting_for_room_is_refused_on_shutdown() {
    let (_gate, gate_rx) = watch::channel(true);
    let (done, mut done_rx) = mpsc::unbounded_channel();
    let shutdown = Shutdown::new();
    let (transport, driver) = DirectTransport::builder()
        .register(WorkDispatcher::new(Worker {
            gate: gate_rx,
            done,
        }))
        .queue_len(1)
        .shutdown(shutdown.clone(), InFlight::Cancel)
        .build();
    let client = WorkClient::new(transport);
    within(client.run(0).fire_and_forget()).await.unwrap();
    let mut waiting = Box::pin(client.run(1).fire_and_forget());
    let early = tokio::time::timeout(Duration::from_millis(20), &mut waiting).await;
    assert!(early.is_err(), "sent with the queue full");

    // Triggered before the driver first runs, so it takes nothing from the
    // queue before refusing.
    shutdown.trigger();
    let driver = tokio::spawn(driver);
    let sent = within(waiting).await;
    assert!(matches!(sent, Err(TransportError::ShuttingDown)));
    within(driver).await.unwrap();
    assert_eq!(within(done_rx.recv()).await, None, "a queued tell ran");
}

#[rpc]
pub trait Holder {
    async fn ping(&self) -> u32;
}

/// Holds a strong handle to its own transport.
struct SelfHolder {
    me: OnceLock<HolderClient<DirectTransport>>,
}

impl Holder for SelfHolder {
    async fn ping(&self) -> u32 {
        7
    }
}

/// A handler holding its own transport keeps it open until it is shut
/// down, and shutting down frees them both.
#[tokio::test]
async fn a_shutdown_frees_a_handler_that_holds_its_own_transport() {
    let holder = Arc::new(SelfHolder {
        me: OnceLock::new(),
    });
    let shutdown = Shutdown::new();
    let (transport, driver) = DirectTransport::builder()
        .register(HolderDispatcher::from_arc(Arc::clone(&holder)))
        .shutdown(shutdown.clone(), InFlight::Continue)
        .build();
    let mut driver = tokio::spawn(driver);
    let _ = holder.me.set(HolderClient::new(transport));
    let freed = Arc::downgrade(&holder);
    drop(holder);

    assert!(still_running(&mut driver).await, "completed while held");
    shutdown.trigger();
    within(driver).await.unwrap();
    assert!(freed.upgrade().is_none(), "the handler was never dropped");
}

#[tokio::test]
async fn a_call_in_flight_runs_on_unless_cancelled_on_the_shutdown() {
    let (transport, shutdown, _driver, gate, mut done) = shut_worker(InFlight::Cancel);
    let cancelling = WorkClient::new(transport.clone().cancel_on(shutdown.clone()));
    let client = WorkClient::new(transport);

    let mut kept = Box::pin(client.run(1).into_future());
    let mut cancelled = Box::pin(cancelling.run(2).into_future());
    let early = tokio::time::timeout(Duration::from_millis(20), &mut kept).await;
    assert!(early.is_err(), "the call didn't wait for the gate");
    let early = tokio::time::timeout(Duration::from_millis(20), &mut cancelled).await;
    assert!(early.is_err(), "the call didn't wait for the gate");
    shutdown.trigger();
    let stopped = within(cancelled).await;
    assert!(matches!(
        stopped,
        Err(CallError::Transport(TransportError::ConnectionClosed))
    ));

    // Calls belong to their callers, so one left running still finishes.
    gate.send_replace(true);
    within(kept).await.unwrap();
    assert_eq!(within(done.recv()).await, Some(1));

    let refused = within(cancelling.echo("hi".into())).await;
    assert!(matches!(
        refused,
        Err(CallError::Transport(TransportError::ShuttingDown))
    ));
}

#[tokio::test]
async fn in_memory_refuses_requests_after_a_shutdown_and_frees_its_handler() {
    let (_gate, gate_rx) = watch::channel(true);
    let (done, mut done_rx) = mpsc::unbounded_channel();
    let shutdown = Shutdown::new();
    let client = WorkClient::new(
        InMemoryTransport::<Direct>::builder()
            .register(WorkDispatcher::new(Worker {
                gate: gate_rx,
                done,
            }))
            .shutdown(shutdown.clone())
            .build(),
    );
    within(client.run(1).fire_and_forget()).await.unwrap();
    assert_eq!(within(done_rx.recv()).await, Some(1));

    shutdown.trigger();
    let called = within(client.echo("hi".into())).await;
    assert!(matches!(
        called,
        Err(CallError::Transport(TransportError::ShuttingDown))
    ));
    let sent = within(client.run(2).fire_and_forget()).await;
    assert!(matches!(sent, Err(TransportError::ShuttingDown)));
    assert_eq!(within(done_rx.recv()).await, None);
}
