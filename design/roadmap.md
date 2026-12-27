# Roadmap: from lateen core to the actor layer

Status: proposal. Written 2026-12-19; updated 2026-12-20 for
`Transport<R>` and its replies, and 2026-12-21 for the first part of A1.
This doc connects [structured payloads](structured-payloads.md) and
[the outbox](outbox.md) to the actor layer, whose own design is in
[actors](actors.md). Each stage says what it needs from earlier ones, so
stages that don't depend on each other can run in parallel.

## Goal

An actor library, `lateen-actor`, in this workspace and built on `lateen`:

- Local actors pass values without encoding them. Remote actors use the
  same service definitions over TCP, iceoryx2 and Aeron, without copying
  where the transport allows.
- Each actor owns its state and handles one message at a time, through
  `&mut self`.
- Batching adapts to load. Each step drains whatever is ready and never
  waits on a timer.
- Actors cannot deadlock each other through hidden waits.
- `lateen` stays actor-agnostic. Nothing in `lateen-core` or `lateen-macros` names
  actors, so `lateen-actor` uses only public APIs.

## Where we are

| Done | PR |
|---|---|
| Fire-and-forget chosen at the call site. Requests admitted in order per connection and service. Client send batching (`send_queue_bytes`), `flush`, `admission_queue_bytes` | #28 |
| A typed request and response enum per service, routed by method index | #29 |
| A public encoded-call layer beneath `Transport` | #30 |
| Structured payloads stage 1: the `lateen-core` and `lateen-serde` crates, `Format`, `Carry`, `Postcard`, the `Direct` format, `#[rpc(local)]`, batches of items with session-scoped call ids, `from_arc` | #35 |
| Structured payloads stage 2, first part: the `Flat` and `Fixed` derives, layout and formats, for owned messages | #37 |
| Stage 2a: `DirectTransport`, which moves values and returns from a tell once it is admitted | #47 |
| `DirectTransport` fixes: a bounded queue whose place is taken before admitting, a bounded drain per poll, `WeakDirectTransport` | #51 |
| Stage 2c, first part: shutdown for `DirectTransport` and `InMemoryTransport`, `InFlight`, `cancel_on` | #57 |
| Stage 2c, second part: shutdown for `MultiplexedTransport` and the TCP client | #74 |
| Stage 2b, first part: borrowed arguments read in place, for generated and hand-written dispatchers | #54 |
| The peer check: a TCP client and server compare formats and byte orders on connecting | #53 |
| `Transport<R>`: a transport is typed by the requests it sends, a tell is `Transport<Tell<R>>`, `Flush` is its own trait, and generated clients bound on `Calls<R>`. A call's reply is any `ReadReply<R>`: an `EncodedReply`, an `Owned` value, or a reply of the sender's own, and `Received` holds any of them. A sender for one service is checked at compile time, and one wrapper covers calls and tells | #83 |
| `queue::bounded`: `DirectTransport`'s bounded queue, made public. Its places are taken before sending and freed as the receiver takes each item, and either end can close it | #95 |
| Stage A1, first part: the `lateen-actor` crate and [its design](actors.md). `Actor<S>` with synchronous handlers and `handle_batch`; a bounded mailbox drained up to `max_batch` per wake-up; `ActorRef<S>`, a transport for its one service with `Owned` replies; `Mailbox`, a dispatcher the TCP `Server` serves; tells from handlers that go out after they return; shutdown with `Shutdown` and `InFlight`; a driver returned rather than spawned, with a tokio `spawn` | #94 |
| Designs: structured payloads, the outbox | #31, #33 |
| Aeron bindings research: use `rusteron-client`. Aeron removed controlled peek and setting the image position in 1.53, so the transport reads one request in place per image | #34 (closed; its findings are in [structured payloads](structured-payloads.md#aeron)) |

## What the actor layer needs from core

| Need | Core provides | Available |
|---|---|---|
| Typed messages that are never encoded, including channels and `Arc`s | `#[rpc(local)]` and the `Direct` format | now |
| Per-sender order into a mailbox | Two-step dispatch, with each connection's requests admitted in order | now |
| A mailbox as a dispatcher | A hand-written `ServiceDispatcher` whose admit step enqueues the typed request | now |
| One struct serving several services | `XDispatcher::from_arc` | now |
| An actor reference that only its own service's client accepts, with no check at run time | `Transport<R>` and `Calls<R>`: the reference implements them for its service alone | now (#83), used by A1 |
| Actor replies with nothing copied, encoded or boxed, including results that borrow | `ReadReply`: the reference returns `Owned` or a reply of the actor's own, which `in_place` reads like any other | now (#83). A1 returns `Owned`; a holder for results that borrow is next |
| Tells that queue rather than run the receiver inline | `DirectTransport` | now |
| A bounded mailbox that slows its senders and can be closed from either end | `queue::bounded`, which `DirectTransport` queues its tells in too | now |
| Stopping actors, including ones that hold each other's references | `DirectBuilder::shutdown`, `InFlight`, `cancel_on` | now |
| Holding a received message in a mailbox without copying it | `Flat`, `Fixed`, receive guards | stage 2b |
| Shared-memory and network transports | iceoryx2, Aeron, `Publication`, `Subscription` | stage 3 |
| Outputs released when the handler completes, written together in groups | `Emit` and the releaser | stage 4 |
| Many instances of one service | not designed yet | see [open questions](#open-questions) |

A1's first part is built on these, and its one change to core was a general
one: making `DirectTransport`'s bounded queue public (#95). Actor-to-actor
tells needed a tell that queues rather than runs the receiver, for the
reason given under stage 2a. An actor reference gets that from its mailbox,
and the direct transport gives it to a service reached by name.

## Order

```
core   2a direct transport ─┬─► 2b Flat, Fixed ─► 3 iceoryx2, then Aeron ─► 4 outbox
                            │                       │                         │
actors                      └─► A1 local actors ───►└─► A2 remote actors ────►└─► A3 actors emit
```

- 2a is small and unblocks A1. The two can be written side by side, but A1
  merges after 2a.
- 2b and A1 are independent of each other.
- 2c, shutdown, needed only 2a, and is done, so A1 can stop actors with
  a `Shutdown`.
- Instance addressing (see open questions) must be settled before stage 3
  fixes `Publication` and `Subscription`.

## Core stages

### 2a. The direct transport

Today a tell on `InMemoryTransport` runs the handler before sending it
returns. With a mailbox behind it, a tell waits until the receiving actor
has handled the message. Two actors that tell each other can then deadlock,
and so can an actor that tells itself. The outbox design needs the same fix
for in-process streams (see "Group commit" in [outbox](outbox.md)).

- An in-process transport that moves values and *queues* what it sends. A
  tell returns once the message is admitted, without waiting for it to run.
- It serves `#[rpc(local)]` and portable services alike, over `Direct`.
- `InMemoryTransport::<F>` stays as the test transport that encodes and
  decodes, so tests exercise the same encoding as production.

As built, `DirectTransport` shares a core with `InMemoryTransport`: their
dispatchers, routed by service name, and a lock per service that admits its
requests one at a time across all clones, as a server does for one
connection. They differ in when a tell runs and what a panic does.
`DirectTransport`:

- carries each value in a `Direct` body, a `Box<dyn Any>`: one allocation and
  a downcast each way, and no encoding. It needs them to route many services
  by name. A sender for one service skips both: an actor reference (A1) is a
  `Transport<S>` of its own that moves `S` straight into its mailbox, and its
  replies come back in a `ReadReply` of the actor's choosing;
- runs a tell's handler on a driver that `build` returns, as
  `MultiplexedTransport::with_driver` does, so core spawns nothing; a call's
  runs on the caller's task, so dropping a call cancels it;
- turns a panic in a dispatcher or handler into `CallError::Protocol`, as
  TCP does, where `InMemoryTransport` lets it reach the test;
- queues tells for the driver in a bounded queue (`DirectBuilder::queue_len`),
  so a sender waits for room rather than piling up handlers. A sender takes
  its place, a semaphore permit, before admitting, so an admitted tell is
  queued unless the driver has gone; the driver gives the permit back as it
  takes the tell. The driver
  takes a bounded batch per poll, so senders that keep it full can't keep
  handlers from running;
- without a `Shutdown` (2c), completes its driver only once every clone is
  dropped. A handler that sends to its own transport can hold a
  `WeakDirectTransport`, so it doesn't keep the transport alive.

### 2c. Shutdown for every transport

A transport ends only once every clone of it is dropped, and in an actor
system handlers hold the clones that live longest:

- **A handler that holds its own transport** keeps it alive.
  `WeakDirectTransport` avoids that, but only if its author thinks to use it.
- **Two actors that hold each other's transports** keep both alive. Weak
  handles don't help there, short of using them everywhere.
- **A process can't stop gracefully.** It can drop a driver, abandoning what
  it queued, or wait for good.

Shutdown ends a transport whoever still holds it.

**One model.** Every transport goes from open, to closing, to closed:

- *Closing* refuses new requests and settles the ones in flight, as the
  mode says (below).
- *Closed* means the driver, if there is one, has completed, and the
  transport has dropped its dispatchers or its connection. Dropping the
  dispatchers drops their handlers, and the transports those hold, so
  cycles break.

Closing starts when the `Shutdown` given to the transport's builder
(`.shutdown(shutdown)`) is triggered, when the far end goes away, or when
the last clone is dropped. `Server` already takes a `Shutdown`, so one
trigger can stop a server, its clients and its actors together. There is no
`close` on the transport traits: every wrapping transport would have to
forward it, as it does `Flush`.

**Errors.** A request refused before it is admitted fails with
`TransportError::ShuttingDown`, which already means it did not run. One
cancelled in flight fails with `ConnectionClosed`, which already means it
may have run. Retrying wrappers need no change.

**Modes.** What happens to the requests in flight:

| Mode | Tells, on the driver | Calls on `DirectTransport` and `InMemoryTransport`, on the caller's task | Calls on `MultiplexedTransport` and TCP |
|---|---|---|---|
| Continue | The driver runs them to completion | They finish on their callers' tasks | The going-away path: they wait for their replies |
| Cancel | The driver drops them | See below | Fail them and drop the connection |
| Grace | Continue until a deadline, then cancel | See below | Continue until a deadline, then cancel |

Core has no timer, so the deadline is a future the caller gives, such as
`tokio::time::sleep(d)`.

**No cost per request.** Admission is the only point a request reaches its
dispatcher through the transport: from then on a request owns its own
`Arc` to the dispatcher (as it has since borrowed arguments, 2b), taken
under the admission lock it already holds. So that lock guards the
dispatcher (`Mutex<Option<..>>` in place of `Mutex<()>` beside a map):

- Admitting reads the slot under the lock it already takes, and refuses if
  it is empty.
- On close, the driver takes each service's lock in turn, waiting out any
  admission in progress, and empties its slot.
- Tells are refused by closing the queue's channel, which sending a `Tell`
  already checks. Senders waiting for room are woken with
  `Semaphore::add_permits`, and see the close.

So `Local` holds each service's dispatcher under its lock rather than
wrapping a `Dispatchers` map, and the panic catching in `Dispatchers::admit`
is split out to take a dispatcher rather than a name. `Server` keeps
`Dispatchers` as it is.

**In-process calls belong to their callers.** On `DirectTransport` and
`InMemoryTransport` a call's handler runs inside the caller's future, so a
call stops when its caller's task stops. Most applications already stop
their tasks on shutdown (`JoinSet::abort_all`, a cancellation token), and
need nothing more. The transport cancels what it owns: tells, and the calls
their handlers make on the driver. For a caller whose task outlives
shutdown, a wrapping transport, `transport.cancel_on(shutdown)`, races every
call through it against the trigger. It is generic over the request, so it
wraps an actor reference as readily as a transport for many services. It registers for the trigger only when
a reply returns `Pending`, so a call that finishes on its first poll pays
nothing, and one that waits pays one listener registration. Clients built
without it pay nothing. The docs say that in-process calls run on the
caller's task: that is what lets most users skip the wrapper.

**Pull requests:**

1. `Local`, `DirectTransport` and `InMemoryTransport`: dispatchers under
   their admission locks, refusal, the three modes for tells, waking senders
   waiting for room, and `cancel_on`.
2. `MultiplexedTransport` and `TcpTransport`: a local shutdown enters the
   going-away state the server's `GoingAway` already sets, then the modes
   for pending calls.
3. The README: a section on shutdown across transports, replacing "no
   going-away signal yet".

As built, the first:

- The modes are `InFlight::{Continue, Cancel, Grace}`, given with the
  `Shutdown` to `DirectBuilder::shutdown`. `InFlight::grace(|| deadline)`
  makes the deadline when the shutdown is triggered.
- Emptying a slot drops the transport's reference to the dispatcher; the
  requests in flight hold theirs until they finish or are dropped, so a
  cycle breaks once they do. Cancel and Grace's deadline drop the tells at
  once, and with them their references.
- `InMemoryTransport` has no driver, and every request runs on its caller's
  task, so it takes no mode: its first request after the trigger empties
  the slots and is refused.
- `Shutdown::is_triggered` reads an atomic, not the trigger's lock, as
  `InMemoryTransport` and `CancelOn` check it on every request.

As built, the second:

- `MultiplexedTransport::with_shutdown` and `TcpTransportBuilder::shutdown`
  take a `Shutdown` and an `InFlight`. The trigger enters the going-away
  state, so Continue needs nothing new: the sink closes once nothing is
  sending, and a server of this crate answers what it read, then closes.
  Cancel ends the driver, failing the calls waiting with
  `ConnectionClosed`; for TCP that drops the connection and the requests
  not yet written.
- Senders check the trigger themselves, on `DirectTransport` too, so a
  request made just after it is refused even before the driver has seen
  it.
- `InFlight` is `Clone`, with `grace` taking an `Fn`, so a builder that is
  `Clone`, as the TCP client's is, can hold one, and one mode can serve
  many connections.
- `Server` keeps its `grace_period`. Whether it takes an `InFlight` instead
  is left for the README PR, which documents the two together.

As built, the third:

- The README's "Shutting down" covers clients and in-process transports
  beside the server: one `Shutdown` for all, the three modes, and
  `cancel_on` for calls on the caller's task.
- `Server::shutdown(shutdown, in_flight)` replaces `with_graceful_shutdown`
  and `grace_period`, so a server is set up as its clients are, and one
  `InFlight` serves them all. Each connection makes its own deadline once
  the trigger fires, as `grace_period` timed it. `Cancel` still sends
  `GoingAway` first, as a grace of zero did: a connection gets one turn of
  the runtime's I/O driver before it is dropped, as a zero-length sleep
  gave it, so one still in its hello, such as one taken from the accept
  queue, can finish it. A server without a `Shutdown`
  is stopped by dropping `serve`, with `Continue`: it can no longer have a
  grace period without one.
- `InFlight::until_cancelled` is public, for transports outside core.

As built, the fourth: shutting down one piece at a time, and telling
handlers.

- `Shutdownable`, one trait, `shutdown(&self)`, that shuts something down
  and completes once it has. Implemented by every transport, `CancelOn` and
  generated clients (which forward to what they wrap), `Dispatchers`, and a
  server's `ServerHandle`, taken with `Server::handle` before `serve`
  consumes it. This reverses "no `close` on the transport traits" above,
  but as a trait of its own: a wrapper that doesn't implement it still
  works as a transport.
- `Shutdown::child` and `Shutdown::adopt` make shutdowns a tree. Every
  transport and server listens to a child of the `Shutdown` it is given, or
  to one of its own without one, so `shutdown()` on one leaves the parent,
  and its siblings, alone. A shutdown passes down, never up: shutting a
  client down leaves its server running.
- Hosts pass it on to their services once drained: a server once every
  `serve`, `serve_listener` and `serve_connection` future has completed; a
  `DirectTransport`'s driver once its tells have settled (not counting calls
  on callers' tasks); `InMemoryTransport` on its first request after the
  trigger, or on `shutdown()`. `ServiceDispatcher::shutdown`, a provided
  method that does nothing by default, is the service's step: a provided
  method, not `Shutdownable`, so hand-written dispatchers need no change.
- Handlers opt in per dispatcher: `XxxDispatcher::new(h).on_shutdown()`
  requires `H: Shutdownable` and passes the service's shutdown on to it. A
  handler passes it on to what it holds, such as its clients, in its own
  `shutdown`. Services are shut down concurrently, each panic caught.
- Hooks are not bounded by the `InFlight` deadline: they are not requests.
  A hook that may hang should bound itself.
- The implementations here trigger as soon as `shutdown` is called, so a
  handler can stop its own server by calling it and dropping the future;
  awaiting it from inside would wait for itself.

**Open:**

- Whether "drained" includes in-process calls in flight, which would mean
  `Local` counts them.
- Tells sent while closing are refused, so actors must handle
  `ShuttingDown`. A system that stops in phases, outside input before
  actors say, uses a `Shutdown` per phase.

### 2b. Flat and Fixed

As in [structured payloads](structured-payloads.md#stages), stage 2:

- the `Flat` and `Fixed` derives and their layout (done);
- borrowed message types (done for arguments and replies; see "As built"
  under [core traits](structured-payloads.md#core-traits-sketch));
- `Received` for replies (done);
- lent buffers and `*_in_place` sends;
- the peer check (done, #53).

A mailbox can't yet hold a borrowed request past its dispatcher's futures:
holding the body itself as a guard comes with A2.

Receive guards count towards admission, which matters once mailboxes hold
them (A2).

### 3. Transports

As in [structured payloads](structured-payloads.md#stages) stage 3 and
[outbox](outbox.md#effect-on-the-stages) stage 3:

- `Publication` and `Subscription`, with `MultiplexedTransport` moved onto
  them;
- iceoryx2 first, then Aeron;
- Aeron exposes its committed position, and its IPC reply readers are
  untethered.

Two constraints affect actors:

- **Aeron handles one request at a time per image,** with the position held
  until the handler completes. That already gives per-sender FIFO. An actor
  fed from Aeron holds at most one request per sender, so a slow actor
  pushes back on that sender only.
- **`rusteron-client` has no Windows CI and ships prebuilt libraries only
  for macOS and Linux.** Developing the Aeron transport on Windows means
  building the Aeron C client from source, or working under WSL.

### 4. The outbox

As in [outbox](outbox.md): `Emit`, `emits = ..`, `emitting_to`, the
releaser, budgets, and the deduplication fields in the batch header.

## Actor stages

### A1. Local actors

A new crate, `lateen-actor`:

```rust
pub trait Actor<S: ServiceRequest>: Send + 'static {
    /// What each reply comes back in: usually `Owned<..>`.
    type Reply: ReadReply<S>;

    fn handle(&mut self, req: S, cx: &mut Context<Self, S>) -> Handled<Self::Reply>;

    /// Called with everything drained from the mailbox in one wake-up.
    fn handle_batch(&mut self, batch: &mut Batch<Self, S>) { /* calls handle for each */ }
}

// An `ActorRef<CounterRequest>`: a transport for this one service.
let counter = lateen_actor::spawn(MyCounter::default(), MailboxConfig::default());
let client = CounterClient::new(counter.clone());
// KvStoreClient::new(counter) is a compile error: the reference is not
// `Calls<KvStoreRequest>`.
```

- **Mailbox.** `Mailbox<A, S>` implements `ServiceDispatcher<Request = S>`.
  - Admitting a request enqueues it into a bounded queue. When the queue is
    full, admission waits, so pressure reaches the sender.
  - The `Reply` awaits the actor's answer.
  - One task owns the actor. It drains up to `max_batch` with `recv_many`
    and calls `handle_batch`.
- **No macro yet.** `handle` matches on the generated request enum. Sugar
  for one handler method per rpc method (`lateen-actor-macros`) comes later.
- **The actor reference is a transport for one service.** `ActorRef<S>`
  implements `Transport<S>`, `Transport<Tell<S>>` and `Flush`, and nothing
  else, so the generated client takes it, and a client for another service
  does not compile. It moves each request straight into the mailbox: no
  routing by service name and no downcast, as `DirectTransport` needs. A tell
  returns once it is queued, and waits while the mailbox is full.
- **Replies copy nothing.** The actor picks what its replies come back in,
  `Actor::Reply`, and the reference returns it as the call's response.
  Usually that is `Owned`: the response moved back, for a service whose
  results borrow nothing. A service whose results borrow (`Entry<'_>`) is
  served by a reply that lends them from state the actor shares, such as an
  `Arc` it updates copy-on-write: the reply keeps that state alive, and
  `in_place` reads the result where it lies. A change while a reply still
  borrows the state copies it first. Prototyped, with Miri, before #83.
  Requests still move: a request that borrows the caller can't cross to the
  actor's task, as a caller may drop its call while the actor reads.
- **Wrappers apply unchanged.** One written over `Transport<R>`, such as
  `cancel_on`, wraps an actor reference as it wraps any transport.
- **Mailboxes are dispatchers too,** so a portable service's actor can also
  be served by `Server`, with no changes.
- **Handlers are synchronous** over `&mut self`. See below for why, and for
  how they wait on other actors.

As built, the first part ([actors](actors.md) has the details, and what is
open):

- `MailboxConfig::build(actor)` returns the reference and the driver, and
  spawns nothing, as `DirectBuilder::build` does. `spawn`, behind the
  default `tokio` feature, spawns it on tokio.
- Replies are `Owned`. `ActorRef<S, H>` takes the reply holder as a second
  parameter, which defaults to `Owned`, so a holder for results that borrow
  can be added without breaking `ActorRef<S>`.
- The dispatcher is `Mailbox<S, H>`, from `actor_ref.mailbox()`, rather than
  `Mailbox<A, S>`: it needs nothing from the actor's type.
- A handler sends with `cx.tell(&to, req)` or `cx.tell_self(req)`. Sends go
  out in order on the actor's task after the handler returns, while it
  keeps taking requests, up to `max_outgoing` waiting. A tell to itself
  skips the mailbox, so it never waits for room, and shares each batch with
  the mailbox.
- `handle_batch` takes each request with an `Answer`, so an actor can handle
  a whole batch before answering any of it. `Handled` wraps the reply, so
  `cx.then` can later return one that comes later.
- A panicking handler fails its call with `CallError::Protocol`, as a
  server does, and stops the actor.
- Not yet: `cx.then`, replies that borrow, exclusive async handlers and call
  chains, the macro sugar, and A2.

### Deadlocks

| Wait | How it's avoided |
|---|---|
| A tell waits for the receiver to run | It doesn't: an actor reference queues it in the mailbox, as the direct transport queues (2a). After stage 4, tells are `Emit` outputs, released only when the handler returns, so nothing is sent while the handler runs. |
| A asks B while B asks A | The handler holds `&mut self` only while it runs synchronously. To ask another actor it hands a future and a continuation to `cx.then(fut, \|this, res, reply\| ..)`. The result comes back as a message, and the mailbox keeps going meanwhile. The cost is interleaving: other messages may run between the ask and its continuation. |
| A handler that needs to await while holding its state, such as serial I/O | An opt-in exclusive async handler. Waiting on I/O can't deadlock; waiting on other actors can, so asks made from one carry a call chain. A request whose chain already contains the receiving actor, arriving while that actor is in an exclusive wait, fails with a deadlock error instead of hanging. The check runs at admission. |
| A cycle of full bounded queues | Only the topology can rule this out ([outbox](outbox.md#deadlocks)). The actor layer must keep at least one edge per cycle from waiting. |

### A2. Remote actors (after 2b and 3)

- Actors with portable services are served over TCP, iceoryx2 and Aeron.
- A reference to a remote actor is a transport and the actor's address
  (see instance addressing). It implements the same traits as a local one,
  so the client and its wrappers don't change.
- Mailboxes hold receive guards rather than copies. On iceoryx2, held guards
  count towards admission. On Aeron, the one-per-image rule above applies.
- This needs instance addressing.

### A3. Actors emit (after 4)

- An actor's outputs are `Emit`s. The mailbox passes the dispatcher's
  outputs through unchanged.
- A mailbox runs one request at a time, so its outputs are released in input
  order for free. That answers one of the outbox's open questions: ordering
  releases by input can stay in the actor layer, out of core.

### Later

- **Supervision:** restart an actor whose handler panics while keeping its
  mailbox. Links and monitors.
- **Many readers per stream, and versioning.** Both are in the outbox and
  structured-payloads docs, and actors meet them once streams are retained.

## Adaptive batching, by layer

| Layer | Mechanism | When |
|---|---|---|
| Client sends | Bounded send queue, written in one go | done (#28) |
| Server reads | A `BufReader` on the connection | follow-up |
| Mailbox | Drain whatever is ready, up to `max_batch`, then `handle_batch` | done (A1) |
| iceoryx2 and Aeron | Drain until empty; `poll` with a fragment limit; one iceoryx2 event per drained batch | 3 |
| Handler outputs | The releaser's group commit | 4 |

None of these waits for more work: a batch is whatever is ready.

## Open questions

### New here

- **Instance addressing.** Many actors share one service. Options:
  1. **The instance in the service name.** `ServiceRequest::SERVICE` is a
     constant, so this means dynamic names.
  2. **An optional address on request items** (an address within a service),
     routed by `Dispatchers`. This keeps core actor-agnostic.
  3. **One dispatcher per service** that routes by a key in the message.
     This puts routing data into user messages.

  Recommendation: option 2. Decide it before stage 3, and decide too
  whether all instances share the service's one output stream.
- **Call chains:** tracked in-process only (a task-local in `lateen-actor`), or
  carried on request items so that cycles across processes are caught too?
  Recommendation: in-process first.
- **Cycles of full queues:** which edge stops waiting? Options are
  mailboxes for actor-to-actor traffic bounded by the outbox budget rather
  than by count, or dropping to a dead-letter stream.

### From the other designs

- **Settled.** Structured payloads asked whether handlers reach their
  clients through a context argument or a task-local. The outbox answered:
  outputs go in the return type. The actor layer's `Context` is its own and
  isn't needed by core.
- **Still open,** from [outbox](outbox.md#open-questions):
  - an alias for `Emit`;
  - whether errors can carry outputs;
  - what triggers adding a separate reply channel;
  - the failure policy for stream readers;
  - who persists the committed position for Aeron Archive.

  Ordering releases by input is answered above (A3).
- **Versioning** comes before several readers or retained streams.

## Small follow-ups

- A `BufReader` on the server's connection reader.
- A hook that reports panics in fire-and-forget handlers.
- `README.md text eol=lf` in `.gitattributes`, so the README test passes on
  Windows checkouts.
