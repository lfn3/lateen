# Actors: `lateen-actor`

Status: stage A1, first part, built. Written 2026-12-21. This is the
design doc the [roadmap](roadmap.md) said the actor layer lacked. It starts
from the roadmap's A1 sketch and records what was settled in building it,
what is still open, and what the later parts of A1 need room for.

## Goal

From the roadmap: an actor library on `lateen`, in which

- each actor owns its state and handles one request at a time, through
  `&mut self`;
- local actors pass values without encoding them, and the same service
  definitions later reach remote actors;
- batching adapts to load: each step takes whatever is ready and never waits
  on a timer;
- actors cannot deadlock each other through hidden waits;
- `lateen` stays actor-agnostic: `lateen-actor` uses only its public API,
  and nothing in `lateen-core` or `lateen-macros` names actors.

## Settled

Everything here is built and tested in the first PR. Its one change to core
is general: the bounded queue `DirectTransport` already used is now public,
as `lateen::queue` (#95), and the mailbox is built on it.

### The crate

`lateen-actor` depends on `lateen` with no default features: core and the
`#[rpc]` macro, with no wire format and no TCP. Its tests turn on Postcard
and TCP to serve an actor over a socket. It uses no `unsafe`
(`#![forbid(unsafe_code)]`).

### The actor

```rust
pub trait Actor<S: ServiceRequest + 'static>: Send + Sized + 'static {
    /// What a call's reply comes back in: `Owned<XxxResponse>` for now.
    type Reply: ReadReply<S>;

    fn handle(&mut self, req: S, cx: &mut Context<Self, S>) -> Handled<Self::Reply>;

    /// Everything taken from the mailbox in one wake-up.
    fn handle_batch(&mut self, batch: &mut Batch<'_, Self, S>) {
        while let Some((req, answer)) = batch.pop() {
            let handled = self.handle(req, batch.cx());
            answer.send(handled);
        }
    }
}
```

- `handle` matches on the generated request enum. There is no macro yet.
- Handlers are synchronous. Awaiting in one is a compile error, which a
  compile-fail test checks. See [deadlocks](#deadlocks) for why.
- `Handled<H>` is a struct around the reply, not the reply itself, so that a
  reply given later (`cx.then`, below) can be a `Handled` too. Make one with
  `Handled::reply(h)`, or `cx.reply(response)` when `Reply` is `Owned`.
- A `Batch` hands out each request with an `Answer<H>`, where its reply
  goes. An actor that overrides `handle_batch` can take every request, do
  one thing for all of them (one write, one flush), and then answer each.
  Requests it leaves in the batch go to `handle`, so a batch always drains.
- An `Answer` dropped unsent fails its call with `CallError::Protocol`:
  "handler panicked: S.m" if it was dropped while unwinding, and "the actor
  did not answer S.m" otherwise. A tell's `Answer` goes nowhere.

### The reference

`ActorRef<S, H = Owned<<S as OwnedResponse>::Owned>>` implements
`Transport<S>`, `Transport<Tell<S>>` and `Flush`, and nothing else.

- **It only works for its own service.** The generated client bounds on
  `Calls<S>`, so `KvStoreClient::new(counter_ref)` is a compile error, with
  core's own message ("cannot send `KvStoreRequest` requests"). A
  compile-fail test checks it, directly and through `cancel_on`.
- **Nothing is encoded, routed or downcast.** The request moves into the
  mailbox as an `S`, and the reply comes back as an `H`, through a oneshot.
- **A call** waits for the actor's reply. Dropping the call stops the wait
  but not the request: once queued, the actor handles it.
- **A tell** returns once it is queued, as the roadmap's 2a requires.
- **Both wait while the mailbox is full** (see [the mailbox](#the-mailbox)).
- **`Flush` returns at once:** a request has been delivered once it is
  queued.
- **Wrappers apply unchanged.** `cancel_on` wraps a reference as it wraps a
  transport, and a test checks it.
- **`WeakActorRef`** doesn't keep the actor running, as
  `WeakDirectTransport` doesn't. `cx.myself()` is one.

The second parameter, `H`, is the reply holder. It defaults to `Owned` by
projecting through `OwnedResponse`, so `ActorRef<CounterRequest>` means
"replies moved back". A borrowed-reply holder (below) will be another `H`,
without breaking anything that names `ActorRef<S>`. (A default that
projects through a trait the struct doesn't bound is accepted on 1.100, the
MSRV.)

### The mailbox

The mailbox is a `lateen::queue::bounded` queue, the one `DirectTransport`
queues its tells in. A sender takes a place before sending, and the driver
frees it as it takes the request. So:

- a full mailbox makes its senders wait, and the pressure reaches them;
- requests from one task arrive in the order it sent them;
- the driver closes it from its end, on a trigger or when it stops, which
  wakes every waiting sender to find it closed, and still takes what was
  queued.

**`Mailbox<S, H>` is the dispatcher.** `actor_ref.mailbox()` returns a
`ServiceDispatcher<Request = S>` whose admit step puts the request in the
mailbox, waiting while it is full, and whose reply waits for the actor. A
server admits a connection's requests one at a time and in order, so they
reach the actor in order too. A test serves a portable service's actor over
TCP with the stock `Server`, beside in-process callers of the same actor.

The roadmap's sketch had `Mailbox<A, S>`. The dispatcher needs nothing from
the actor type once the reply holder `H` is known. Without `A`, a server can
be handed a mailbox by anyone who has the reference, without naming the
actor's type. So it is `Mailbox<S, H>`, with the same default as `ActorRef`.

It serves actors whose replies are `Owned`. `ServiceDispatcher`'s reply
lends `Response<'a, S>` for as long as the dispatcher is borrowed. An
`Owned` reply can hand its value over for any `'a`, through
`OwnedResponse::own` and `lend`. A reply that borrows the actor's state
can't. See [open questions](#open).

### The driver

`MailboxConfig::build(actor)` returns `(ActorRef<S, A::Reply>, impl Future)`.
The future, the driver, owns the actor. Each time it is polled it:

1. checks the shutdown trigger and deadline;
2. sends what handlers queued (see [sending](#sending-from-a-handler)),
   in order, until one has to wait;
3. unless too many sends are waiting, takes up to `max_batch` requests,
   whatever is ready, and calls `handle_batch` once. Up to half of a batch
   comes from what the actor told itself (see
   [sending](#sending-from-a-handler)), and the rest from the mailbox;
4. sends again, so a tell that needn't wait goes at once;
5. finishes once the mailbox has closed and run dry and nothing is left to
   send. Otherwise, if it took a full batch, or the actor told itself
   something, it wakes itself and yields, so a busy actor doesn't hold its
   thread.

Nothing waits on a timer. A batch is whatever is ready, so the batches grow
under load and shrink to one when the actor is idle. A test checks both.

| Setting | Default | Meaning |
|---|---|---|
| `queue_len` | 1024 | Requests the mailbox holds before senders wait |
| `max_batch` | 64 | Most requests passed to one `handle_batch` |
| `max_outgoing` | 1024 | Sends waiting to go out before the actor stops taking requests |
| `shutdown` | none | A `Shutdown` and an `InFlight`, as for transports |

### Sending from a handler

A synchronous handler can't await a send. It queues one instead:
`cx.tell(&to, req)` for any sender of `Tell<R>` (another actor's reference,
or any transport), or `cx.tell_self(req)`.

- Queued sends go out on the actor's task after the handler returns, one at
  a time and in order, so each recipient gets an actor's tells in the order
  it sent them.
- While they wait, the actor goes on taking requests, so a send into a full
  mailbox never stops the actor that sent it from draining its own. That is
  what keeps two actors that tell each other from waiting on each other. A
  test checks it with mailboxes of one.
- `cx.tell_self(req)` doesn't go out at all. It joins a queue of the
  actor's own, which the driver takes from beside the mailbox, so it never
  waits for room. A tell to itself through the mailbox could: once its
  mailbox is full and `max_outgoing` sends are waiting, the actor stops
  taking requests, and only taking one would make room for the oldest
  send. Code review on this PR found that hang (two `tell_self`s with
  `queue_len(1)` and `max_outgoing(1)`, or 2048 with the defaults).
  - Each batch takes up to half its requests from the actor's own queue,
    oldest first, and the rest from the mailbox, so an actor that floods
    itself still serves its senders, and senders that keep the mailbox full
    don't starve what it told itself. With an odd `max_batch` the two take
    turns at the odd place, so with batches of one they alternate; review
    found that rounding the half up starved the mailbox there. Tests check
    each.
  - The queue is unbounded: it holds only what the actor's own handlers
    told it.
  - `tell_self` drops the request in the cases where the mailbox would
    refuse it: once the actor is shutting down or stopping, or no
    `ActorRef` is left. So an actor that tells itself forever still stops,
    which a test checks both ways.
  - `cx.tell(&myself, req)` with the actor's own reference goes through the
    mailbox and can still hang that way. The docs of `cx.myself()` say to
    use `tell_self`.
- Once `max_outgoing` sends are waiting, the actor stops taking requests,
  so a recipient that falls behind slows the actors that feed it, and they
  slow their senders. A test stops one actor's recipient and checks that
  the pressure reaches that actor's outside sender.
- A send that fails, such as one to a stopped actor, is dropped. This is
  [open](#open).

### Running it: no spawn

`build` spawns nothing and returns the driver for the caller to run. This
mirrors core: `DirectBuilder::build` and `TcpTransport::from_stream` return
their drivers, and `tests/no_spawn_test.rs` holds core to it. The reasons
carry over:

- **Runtime-agnostic.** The mailbox is core's queue, and the reply
  channels come from `futures-channel`, as core's do. A test runs an actor and
  its callers on one thread with a hand-written `block_on` and no runtime
  at all.
- **The caller chooses where it runs:** a `JoinSet`, a `LocalSet`, a task
  of its own, or joined with the code that calls it, as the no-spawn test
  joins a server and a client.
- **One way to stop.** A driver that the caller holds can be dropped. That
  abandons the actor, but is always available, as it is for core's drivers.

For the common case, `lateen_actor::spawn(actor, config)` builds and spawns
the driver on the current tokio runtime and returns the reference. It sits
behind the `tokio` feature, which is on by default, because the rest of
lateen's default build (TCP) is already on tokio. CI also tests the crate
without it.

### Shutdown

The actor uses the same `Shutdown` and `InFlight` as every transport and
the server, given with `MailboxConfig::shutdown(shutdown, in_flight)`, so
one trigger stops a server, its clients and its actors. A test stops a TCP
server and the actor it serves with one trigger.

When the trigger fires:

1. Senders refuse new requests with `ShuttingDown`, checking the trigger
   themselves, so a request made just after it is refused even before the
   driver has seen it.
2. The driver closes the mailbox and wakes the senders waiting for room,
   who are refused with `ShuttingDown`.
3. The actor handles what is already in the mailbox, and its queued sends
   go out, until `in_flight` says stop: never for `Continue`, at once for
   `Cancel`, at the deadline for `Grace`.
4. Then the calls still in the mailbox fail with `ShuttingDown`, since they
   did not run, and unsent tells are dropped.
5. The driver drops the actor, and with it every reference it holds, and
   completes.

Step 5 is what stops cycles. Two actors that hold each other's references
keep each other running after every outside reference is dropped, and a
test checks that they do. One trigger stops both, and both are dropped. An
actor that holds a strong reference to itself stops the same way.

Without a `Shutdown`, an actor stops once every `ActorRef` to it is dropped
and its mailbox is empty, as `DirectTransport` does. An actor that keeps
references to itself or to its peers should keep `WeakActorRef`s, or be
given a `Shutdown`.

### Errors

| What happened | A call gets | A tell gets |
|---|---|---|
| Refused after the trigger, or while waiting for room | `Transport(ShuttingDown)`: it did not run | `ShuttingDown` |
| In the mailbox when `Cancel` or the `Grace` deadline stops the actor | `Transport(ShuttingDown)`: it did not run | dropped |
| The handler panicked while handling it | `Protocol("handler panicked: S.m")`, as a server gives | dropped |
| In the mailbox when an earlier handler panicked, or sent after the actor stopped | `Transport(ConnectionClosed)` | `ConnectionClosed` |
| The caller's `cancel_on` fired while it waited | `Transport(ConnectionClosed)`: it may still run | `ConnectionClosed` if it was waiting for room |
| Sent through `cancel_on` after its trigger | `Transport(ShuttingDown)` | `ShuttingDown` |
| Delivered by a server through `Mailbox` after the mailbox closed or the actor stopped | `Protocol("handler panicked: S.m")`, though it did not run: a known gap (see [Open](#open)) | dropped |

Each row but the last is for a sender in the process, through an
`ActorRef`. A server's caller gets the same errors from the server, except
in that last case.

A panicking handler stops the actor, since its state may be half-changed.
Restarting it with fresh state while keeping its mailbox is supervision,
which the roadmap puts later.

## Deadlocks

The roadmap's table, as built:

| Wait | Status |
|---|---|
| A tell waits for the receiver to run | **Avoided.** A tell returns once queued. A handler's tells go out after it returns, on the actor's task, while the actor keeps draining its own mailbox. A tell to itself never waits for room. Tested with two actors through mailboxes of one, and with one telling itself more than its mailbox and `max_outgoing` hold. |
| A asks B while B asks A | **Avoided so far by having no ask.** A handler can't await, and there is no `cx.then` yet. Outside callers can ask, from their own tasks. |
| An exclusive async handler waits on another actor | **Not built.** There are no async handlers. |
| A cycle of full bounded queues | **Open, as in the roadmap.** See below. |

The cycle that remains: actor A's oldest unsent tell waits for room in B's
full mailbox, B's waits for room in A's, and both have `max_outgoing` sends
waiting, so neither takes another request. The bound is what makes a slow
recipient slow its senders. Without it, a fast sender would pile up
unbounded sends instead. With the defaults, a cycle needs more than a
thousand sends stuck on each side, so a topology in which each request
causes a bounded number of tells never reaches it. The roadmap's rule holds:
only the topology can rule it out, and the actor layer must keep at least one
edge of each cycle from waiting.

## Open

- **Which edge of a cycle stops waiting.** The roadmap lists two choices:
  bound actor-to-actor traffic by the outbox budget rather than by count, or
  drop to a dead-letter stream. Neither is built. Until then,
  `max_outgoing` is the knob.
- **Failed sends from handlers are dropped.** The roadmap already says
  actors must handle `ShuttingDown`. Options: an `Actor::send_failed` hook
  with the error and the method; making `tell` return a handle; or waiting
  for stage 4, where tells become `Emit` outputs with their own failure
  policy. Leaning towards the hook, since it is cheap and needs no `then`.
- **One send queue, or one per recipient.** One queue keeps every
  recipient's order and is simple, but a full recipient holds up sends to
  the others. One per recipient would need recipients to be comparable,
  which an arbitrary `Transport` is not.
- **A dispatcher can't refuse.** `ServiceDispatcher::dispatch` has no error,
  so a `Mailbox` whose actor has stopped, or is shutting down and has closed
  its mailbox, panics. The server then answers "handler panicked", where
  `ShuttingDown` or `ConnectionClosed` would say what happened.
  - **Sharing one `Shutdown` doesn't prevent it.** The server refuses only
    the calls it reads after the trigger. Two kinds still reach the mailbox:
    - calls it read before the trigger and is still admitting, such as one
      waiting for room in a full mailbox;
    - tells, which it admits even after the trigger.
    The actor closes its mailbox at the trigger, so each of these panics.
    A call fails with `Protocol("handler panicked: S.m")` though it never
    ran. A tell is dropped, as a refused one would be, but by way of a panic.
  - `a_call_waiting_for_room_at_the_trigger_runs_or_is_refused`, in
    `tests/server_test.rs`, reproduces the call case and is ignored until
    this is fixed. Run it with `--ignored`.
  - **Two general fixes, which would work together:**
    - A fallible admit step would let a dispatcher refuse with
      `ShuttingDown`, which the server already sends on the wire. Any
      dispatcher in front of a queue or a worker pool needs it. Core already
      has one, crate-private, behind `DirectTransport` and the server; this
      would expose it in the public trait.
    - A server that triggers its services' shutdown only once it has
      finished admitting would keep the mailbox open for everything it
      admits. That covers this case, but not an actor stopped for another
      reason, such as a panic.
- **One actor, several services.** An actor is `Actor<S>` for one `S`, and
  its driver serves one mailbox. A struct can implement `Actor` for two
  services, but they would be two actors with two states. Serving both from
  one state needs one mailbox whose letters carry either request, with a
  reference for each service. That is all in `lateen-actor`.
- **Per-method reply typing (#88).** That PR gives each request variant a
  `ReplyTo<M>`, and only `ReplyTo::send` makes a reply. If it lands, an
  actor answers through the `ReplyTo` in the request, and `Context::reply`
  and `Mailbox`'s reply path change. `ActorRef`'s transport impls change
  only if `Transport<R>` itself does. As it stands, #88 predates
  `Transport<R>` (#83) and must be redone on top of it first.

## Next, with room left for each

### Asking another actor: `cx.then`

```rust
fn handle(&mut self, req: S, cx: &mut Context<Self, S>) -> Handled<Self::Reply> {
    let lookup = self.directory.lookup(key);       // a Call to another actor
    cx.then(lookup, |this, res, reply| { .. reply.send(..) })
}
```

- `then` runs the future on the actor's task, beside the queued sends but
  concurrently, not in order: a slow ask must not hold up tells.
- When it completes, the continuation is queued to run with `&mut self`,
  like a request. It runs between batches, never during a handler, so the
  actor's state is never shared.
- `then` takes the current request's `Answer` and returns a `Handled` that
  says the reply comes later. That is why `Handled` is a struct and the
  `Answer` carries the reply channel: the continuation's `reply` is the
  same `Answer`.
- The cost is interleaving: other requests run between the ask and its
  continuation, as the roadmap says.

Room left: `Handled` is a struct around the reply, `Answer` is a value that
can move into a continuation, and the driver already polls futures on the
actor's task.

### Replies that borrow the actor's state

A service whose results borrow, such as `entry(&self, id) -> Entry<'_>`,
can be served by a reply holder that keeps the actor's state alive and lends
the result from it. The actor keeps its state in an `Arc` and updates it
copy-on-write (`Arc::make_mut`). A reply holds a clone of the `Arc` and
whatever it needs to find the result, and implements `ReadReply<S>` by
reading the result out of the state it holds. Core's `Received` then keeps
it in place for the caller, as it does any reply. Nothing is copied until
the actor changes state that a reply still holds.

Room left: `ActorRef<S, H>` and `Actor::Reply` already carry any
`ReadReply<S>`, and core needs nothing more.

Still open:

- such an actor can't be served by `Mailbox` as it stands (see
  [the mailbox](#the-mailbox)). Over a server it would have to encode its
  reply on its own task, or the server would need a reply that can own what
  it lends;
- whether the holder lends through a function pointer, a closure, or a
  method on the state.

PR #83's description says this was prototyped in a scratch workspace,
with an actor crate, and that all of it ran clean under Miri. The
prototype covered clients over a wire transport and over an actor, with
await, `in_place` and fire-and-forget; an actor lending borrowed results
from an `Arc` it updates copy-on-write, with no copy until it changes; one
wrapper over all of them; and compile-fail checks for a wrong service,
awaiting a borrowed result, and an `Owned` reply for a service whose results
borrow. The prototype itself was never pushed, so that PR's description is
all that remains. The holder should be written again here and run under
Miri in CI, as `Received` is.

### Exclusive async handlers and call chains

An opt-in handler that awaits while holding `&mut self`, for work such as
serial I/O. Asks made from one carry a call chain: a task-local in
`lateen-actor`, per the roadmap's recommendation, carried in the mailbox
letter beside the reply channel. The check runs as the reference admits a
request: one whose chain already contains the receiving actor, arriving
while that actor is in an exclusive wait, fails with a deadlock error. All
of this is in-process, so it needs no core change.

### Macro sugar

`lateen-actor-macros`: one handler method per rpc method, generating
`handle`'s match. It generates only what can be written by hand today.

### Remote actors (A2)

These need instance addressing, which the roadmap recommends doing as an
optional address on request items (option 2), and the receive guards of
stage 2b. A remote reference is a transport plus an address, and implements
the same traits as `ActorRef`, so clients and wrappers don't change.
`Mailbox` is the piece that already crosses: a mailbox served by a server is
how a remote reference's requests reach a local actor.
