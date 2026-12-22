//! Local actors: calls and tells through a generated client, batches,
//! pressure from a full mailbox, actors that tell each other or themselves,
//! wrappers, panics, and running with no runtime at all.

use futures_util::FutureExt;
use lateen::{CallError, InFlight, Owned, Shutdown, Tell, Transport, TransportError, TransportExt};
use lateen_actor::{Actor, ActorRef, Batch, Context, Handled, MailboxConfig};
use std::{
    future::{Future, IntoFuture},
    pin::pin,
    sync::{Arc, Mutex, PoisonError},
    task::{Poll, Wake, Waker},
    time::Duration,
};
use tokio::sync::mpsc;

/// Bounds every await so a deadlock fails the test rather than hanging it.
async fn within<F: IntoFuture>(f: F) -> F::Output {
    match tokio::time::timeout(Duration::from_secs(5), f).await {
        Ok(output) => output,
        Err(_) => panic!("timed out: the actors deadlocked"),
    }
}

/// Whether `f` is still waiting once everything else has settled. With time
/// paused, the runtime only moves the clock when every task is idle.
async fn waits<F: IntoFuture>(f: F) -> bool {
    tokio::time::timeout(Duration::from_secs(1), f)
        .await
        .is_err()
}

// ── A counter ────────────────────────────────────────────────────────────────

#[lateen::rpc(local)]
pub trait Counter {
    async fn add(&self, n: u64) -> u64;
    async fn get(&self) -> u64;
    fn boom(&self) -> u64;
}

/// Counts, and records each request it handles and each batch's size.
#[derive(Default)]
struct Tally {
    total: u64,
    seen: Arc<Mutex<Vec<u64>>>,
    batches: Arc<Mutex<Vec<usize>>>,
}

impl Actor<CounterRequest> for Tally {
    type Reply = Owned<CounterResponse>;

    fn handle(
        &mut self,
        req: CounterRequest,
        cx: &mut Context<Self, CounterRequest>,
    ) -> Handled<Self::Reply> {
        match req {
            CounterRequest::Add(n) => {
                self.total += n;
                self.seen
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(n);
                cx.reply(CounterResponse::Add(self.total))
            }
            CounterRequest::Get => cx.reply(CounterResponse::Get(self.total)),
            CounterRequest::Boom => panic!("boom"),
        }
    }

    fn handle_batch(&mut self, batch: &mut Batch<'_, Self, CounterRequest>) {
        self.batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(batch.len());
        while let Some((req, answer)) = batch.pop() {
            let handled = self.handle(req, batch.cx());
            answer.send(handled);
        }
    }
}

#[tokio::test]
async fn a_client_calls_and_tells_an_actor() {
    let (counter, driver) = MailboxConfig::default().build(Tally::default());
    tokio::spawn(driver);
    let client = CounterClient::new(counter);

    client.add(2).fire_and_forget().await.unwrap();
    assert_eq!(within(client.add(3)).await.unwrap(), 5);
    assert_eq!(within(client.get()).await.unwrap(), 5);
}

#[tokio::test]
async fn the_requests_of_one_sender_arrive_in_order() {
    let tally = Tally::default();
    let seen = Arc::clone(&tally.seen);
    // A mailbox of one, so every tell waits for the one before it.
    let (counter, driver) = MailboxConfig::default().queue_len(1).build(tally);
    tokio::spawn(driver);
    let client = CounterClient::new(counter);

    for n in 1..=100 {
        client.add(n).fire_and_forget().await.unwrap();
    }
    within(client.get()).await.unwrap();
    assert_eq!(*seen.lock().unwrap(), (1..=100).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn a_batch_is_whatever_is_waiting_up_to_max_batch() {
    let tally = Tally::default();
    let batches = Arc::clone(&tally.batches);
    let (counter, driver) = MailboxConfig::default().max_batch(3).build(tally);
    let client = CounterClient::new(counter);

    // Queued before the actor runs, so it finds five waiting.
    for n in 0..5 {
        client.add(n).fire_and_forget().await.unwrap();
    }
    tokio::spawn(driver);
    within(client.get()).await.unwrap();
    // Then one call, alone: a batch never waits for more.
    within(client.get()).await.unwrap();
    assert_eq!(*batches.lock().unwrap(), [3, 3, 1]);
}

#[tokio::test(start_paused = true)]
async fn a_full_mailbox_makes_its_sender_wait() {
    let (counter, driver) = MailboxConfig::default()
        .queue_len(2)
        .build(Tally::default());
    let client = CounterClient::new(counter.clone());

    // Not yet running, so nothing leaves the mailbox.
    client.add(1).fire_and_forget().await.unwrap();
    client.add(2).fire_and_forget().await.unwrap();
    let mut third = pin!(client.add(3).fire_and_forget());
    assert!(waits(third.as_mut()).await, "a full mailbox took a tell");
    let mut call = pin!(client.get().into_future());
    assert!(waits(call.as_mut()).await, "a full mailbox took a call");

    tokio::spawn(driver);
    within(third).await.unwrap();
    assert_eq!(within(call).await.unwrap(), 6);
}

#[tokio::test]
async fn a_handler_that_panics_fails_its_call_and_stops_the_actor() {
    let (counter, driver) = MailboxConfig::default().build(Tally::default());
    let driver = tokio::spawn(driver);
    let client = CounterClient::new(counter);

    match within(client.boom()).await {
        Err(CallError::Protocol(msg)) => assert_eq!(msg, "handler panicked: Counter.boom"),
        other => panic!("expected a protocol error, got {other:?}"),
    }
    // Its state may be half-changed, so it takes nothing more.
    within(driver).await.unwrap();
    assert!(matches!(
        client.get().await,
        Err(CallError::Transport(TransportError::ConnectionClosed))
    ));
}

#[tokio::test]
async fn the_driver_ends_once_every_reference_is_dropped() {
    let (counter, driver) = MailboxConfig::default().build(Tally::default());
    let driver = tokio::spawn(driver);
    let weak = counter.downgrade();
    CounterClient::new(counter).add(1).await.unwrap();

    within(driver).await.unwrap();
    assert!(weak.upgrade().is_none());
    let refused = weak.call(Tell(CounterRequest::Add(1))).await;
    assert!(matches!(refused, Err(TransportError::ConnectionClosed)));
}

// ── Wrappers ─────────────────────────────────────────────────────────────────

#[tokio::test(start_paused = true)]
async fn cancel_on_wraps_an_actor_ref_unchanged() {
    let shutdown = Shutdown::new();
    let (counter, driver) = MailboxConfig::default().build(Tally::default());
    // The same wrapper a transport for many services takes, and the same
    // generated client over it.
    let client = CounterClient::new(counter.clone().cancel_on(shutdown.clone()));

    // The actor isn't running yet, so the call waits in its mailbox.
    let mut waiting = pin!(client.add(1).into_future());
    assert!(waits(waiting.as_mut()).await);

    shutdown.trigger();
    // The wait stops: the call may have run, since it was queued.
    assert!(matches!(
        within(waiting).await,
        Err(CallError::Transport(TransportError::ConnectionClosed))
    ));
    // And later requests are refused without being sent.
    assert!(matches!(
        client.get().await,
        Err(CallError::Transport(TransportError::ShuttingDown))
    ));
    assert!(matches!(
        client.add(1).fire_and_forget().await,
        Err(TransportError::ShuttingDown)
    ));

    // The actor itself has its own shutdown, and is still there: it handles
    // the call the wrapper stopped waiting for.
    tokio::spawn(driver);
    assert_eq!(within(CounterClient::new(counter).get()).await.unwrap(), 1);
}

// ── Actors that tell each other ──────────────────────────────────────────────

#[lateen::rpc(local)]
pub trait Relay {
    /// Gives the relay the actor it passes pings to.
    fn link(&self, peer: ActorRef<RelayRequest>);
    /// Passes `n - 1` on to the peer, or, at zero, reports done.
    fn ping(&self, n: u32);
    /// Tells itself `count(n - 1)`, down to zero.
    fn count(&self, n: u32);
    /// Tells itself `count(0)` `n` times, all from one handler.
    fn burst(&self, n: u32);
    /// Tells the peer `ping(0)`.
    fn forward(&self);
}

struct Relayer {
    peer: Option<ActorRef<RelayRequest>>,
    done: mpsc::UnboundedSender<u32>,
}

impl Actor<RelayRequest> for Relayer {
    type Reply = Owned<RelayResponse>;

    fn handle(
        &mut self,
        req: RelayRequest,
        cx: &mut Context<Self, RelayRequest>,
    ) -> Handled<Self::Reply> {
        match req {
            RelayRequest::Link(peer) => {
                self.peer = Some(peer);
                cx.reply(RelayResponse::Link(()))
            }
            RelayRequest::Ping(n) => {
                match (n, &self.peer) {
                    (0, _) | (_, None) => {
                        let _ = self.done.send(n);
                    }
                    (n, Some(peer)) => cx.tell(peer, RelayRequest::Ping(n - 1)),
                }
                cx.reply(RelayResponse::Ping(()))
            }
            RelayRequest::Count(n) => {
                if n == 0 {
                    let _ = self.done.send(0);
                } else {
                    cx.tell_self(RelayRequest::Count(n - 1));
                }
                cx.reply(RelayResponse::Count(()))
            }
            RelayRequest::Burst(n) => {
                for _ in 0..n {
                    cx.tell_self(RelayRequest::Count(0));
                }
                cx.reply(RelayResponse::Burst(()))
            }
            RelayRequest::Forward => {
                if let Some(peer) = &self.peer {
                    cx.tell(peer, RelayRequest::Ping(0));
                }
                cx.reply(RelayResponse::Forward(()))
            }
        }
    }
}

/// A running relay, and the receiver of what it reports.
fn relay(config: MailboxConfig) -> (ActorRef<RelayRequest>, mpsc::UnboundedReceiver<u32>) {
    let (done, reported) = mpsc::unbounded_channel();
    let (actor, driver) = config.build(Relayer { peer: None, done });
    tokio::spawn(driver);
    (actor, reported)
}

/// The smallest mailbox, so every tell between actors meets a full one.
fn tight() -> MailboxConfig {
    MailboxConfig::default().queue_len(1).max_batch(1)
}

#[tokio::test]
async fn two_actors_that_tell_each_other_do_not_deadlock() {
    let (a_ref, mut a_done) = relay(tight());
    let (b_ref, mut b_done) = relay(tight());
    let (a, b) = (
        RelayClient::new(a_ref.clone()),
        RelayClient::new(b_ref.clone()),
    );
    // Each holds the other's reference.
    a.link(b_ref).await.unwrap();
    b.link(a_ref).await.unwrap();

    // One ping bounced a thousand times.
    a.ping(1000).fire_and_forget().await.unwrap();
    assert_eq!(within(a_done.recv()).await, Some(0));

    // Many at once from outside, into both, while they tell each other.
    let pings = 50;
    for _ in 0..pings {
        a.ping(41).fire_and_forget().await.unwrap();
        b.ping(41).fire_and_forget().await.unwrap();
    }
    // An odd count ends at the other actor.
    let (mut at_a, mut at_b) = (0, 0);
    while at_a + at_b < 2 * pings {
        tokio::select! {
            Some(_) = a_done.recv() => at_a += 1,
            Some(_) = b_done.recv() => at_b += 1,
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("timed out: the actors deadlocked"),
        }
    }
    assert_eq!((at_a, at_b), (pings, pings));
}

#[tokio::test]
async fn an_actor_that_tells_itself_does_not_deadlock() {
    let (actor, mut done) = relay(tight());
    let actor = RelayClient::new(actor);

    // A thousand tells, each sent by the handler of the one before.
    actor.count(1000).await.unwrap();
    assert_eq!(within(done.recv()).await, Some(0));

    // A hundred from one handler, into a mailbox of one: each waits for the
    // actor to take the one before, which it does on the same task.
    actor.burst(100).await.unwrap();
    for _ in 0..100 {
        assert_eq!(within(done.recv()).await, Some(0));
    }
}

#[tokio::test]
async fn an_actor_that_tells_itself_more_than_its_mailbox_and_outgoing_hold_does_not_deadlock() {
    // Each config's mailbox and outgoing tells together hold fewer than the
    // burst, so it would hang if tells to itself had to wait for room.
    let configs = [
        (MailboxConfig::default().queue_len(1).max_outgoing(1), 2),
        (tight().max_outgoing(1), 100),
        (MailboxConfig::default(), 3000),
    ];
    for (config, burst) in configs {
        let (actor, mut done) = relay(config);
        let actor = RelayClient::new(actor);
        actor.burst(burst).await.unwrap();
        for _ in 0..burst {
            assert_eq!(within(done.recv()).await, Some(0));
        }
        // The actor still answers.
        actor.count(0).await.unwrap();
        assert_eq!(within(done.recv()).await, Some(0));
    }
}

#[tokio::test]
async fn an_actor_busy_telling_itself_still_takes_from_its_mailbox() {
    let (actor, mut done) = relay(MailboxConfig::default().max_batch(8));
    let actor = RelayClient::new(actor);
    let burst = 1000;
    actor.burst(burst).await.unwrap();
    // With no peer, a ping reports its own number.
    actor.ping(7).fire_and_forget().await.unwrap();
    let mut before = 0;
    while within(done.recv()).await != Some(7) {
        before += 1;
    }
    // Half of each batch is left for the mailbox, so the ping doesn't wait
    // for the burst. How much of it goes first depends on when the ping
    // arrives.
    assert!(
        before < burst / 2,
        "{before} of the burst were handled first"
    );
}

#[tokio::test]
async fn an_actor_that_tells_itself_forever_still_takes_from_its_mailbox_one_at_a_time() {
    // With batches of one, the actor's own queue and the mailbox take turns.
    let (actor, mut done) = relay(tight());
    let actor = RelayClient::new(actor);
    // Never ends: each `count` tells itself the next.
    actor.count(u32::MAX).await.unwrap();
    actor.ping(7).fire_and_forget().await.unwrap();
    assert_eq!(within(done.recv()).await, Some(7));
    // And again, from a call that waits for its answer.
    within(actor.ping(8)).await.unwrap();
    assert_eq!(within(done.recv()).await, Some(8));
}

#[tokio::test]
async fn senders_that_keep_the_mailbox_full_do_not_starve_what_an_actor_told_itself() {
    let (actor, mut done) = relay(tight());
    // Each keeps sending, so the mailbox of one is never empty for long.
    let flooders: Vec<_> = (0..4)
        .map(|_| {
            let actor = RelayClient::new(actor.clone());
            tokio::spawn(async move {
                loop {
                    let _ = actor.ping(1).fire_and_forget().await;
                }
            })
        })
        .collect();
    tokio::task::yield_now().await;
    // A chain of ten tells to itself, which reports 0 when it ends.
    RelayClient::new(actor).count(10).await.unwrap();
    // One deadline for the whole wait: the flooders' pings keep arriving.
    within(async { while done.recv().await != Some(0) {} }).await;
    for flooder in flooders {
        flooder.abort();
    }
}

#[tokio::test]
async fn an_actor_that_tells_itself_forever_still_stops() {
    // Once every reference is dropped.
    let (done, _reported) = mpsc::unbounded_channel();
    let (actor, driver) = MailboxConfig::default().build(Relayer { peer: None, done });
    let driver = tokio::spawn(driver);
    RelayClient::new(actor).count(u32::MAX).await.unwrap();
    within(driver).await.unwrap();

    // On a shutdown, even one that lets it finish what it has.
    let shutdown = Shutdown::new();
    let (done, _reported) = mpsc::unbounded_channel();
    let (actor, driver) = MailboxConfig::default()
        .shutdown(shutdown.clone(), InFlight::Continue)
        .build(Relayer { peer: None, done });
    let driver = tokio::spawn(driver);
    let actor = RelayClient::new(actor);
    actor.count(u32::MAX).await.unwrap();
    shutdown.trigger();
    within(driver).await.unwrap();
    drop(actor);
}

#[tokio::test(start_paused = true)]
async fn a_recipient_that_falls_behind_slows_the_actors_that_feed_it() {
    // `b` isn't running, so its mailbox fills and stays full.
    let (done, _reported) = mpsc::unbounded_channel();
    let (b, b_driver) = MailboxConfig::default()
        .queue_len(1)
        .build(Relayer { peer: None, done });
    let (a, _a_done) = relay(MailboxConfig::default().queue_len(1).max_outgoing(1));
    let a = RelayClient::new(a);
    a.link(b).await.unwrap();

    // The first goes into `b`'s mailbox; the second waits to go out, which
    // stops `a` taking more; the third fills `a`'s mailbox.
    for _ in 0..3 {
        within(a.forward().fire_and_forget()).await.unwrap();
    }
    let mut fourth = pin!(a.forward().fire_and_forget());
    assert!(
        waits(fourth.as_mut()).await,
        "the pressure didn't reach a's sender"
    );

    tokio::spawn(b_driver);
    within(fourth).await.unwrap();
}

// ── No runtime ───────────────────────────────────────────────────────────────

/// Wakes the thread that waits on it.
struct Unpark(std::thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs `future` to completion on this thread, with no runtime.
fn block_on<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = std::task::Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        std::thread::park();
    }
}

/// The actor and its callers share one thread, polled by hand: nothing is
/// spawned and no runtime is running. The driver ends once the last
/// reference is dropped.
#[test]
fn an_actor_runs_without_a_runtime() {
    let (counter, driver) = MailboxConfig::default()
        .queue_len(1)
        .build(Tally::default());
    let calls = async move {
        let client = CounterClient::new(counter);
        for n in 1..=10 {
            client.add(n).fire_and_forget().await.unwrap();
        }
        client.get().await.unwrap()
    };
    let (total, ()) = block_on(futures_util::future::join(calls, driver));
    assert_eq!(total, 55);
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn spawn_runs_an_actor_on_tokio() {
    let counter = lateen_actor::spawn(Tally::default(), MailboxConfig::default());
    let client = CounterClient::new(counter);
    assert_eq!(within(client.add(4)).await.unwrap(), 4);
}

#[tokio::test]
async fn a_tell_returns_once_queued_not_once_handled() {
    let (counter, _driver) = MailboxConfig::default().build(Tally::default());
    // The driver never runs, yet the tell has returned.
    let told = counter.call(Tell(CounterRequest::Add(1))).now_or_never();
    assert!(matches!(told, Some(Ok(()))));
}
