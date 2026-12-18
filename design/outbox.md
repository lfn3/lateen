# Releasing a handler's outgoing messages when it completes

Status: proposal. Written 2026-12-18. Builds on
[structured payloads](structured-payloads.md) (PR #31), whose stage 4 this
is. Only the handler context (below) affects stage 1.

## The requirement

Several async handlers run concurrently. Each handler's outgoing
(downstream) messages are released only once that handler completes, so a
handler that fails part-way leaves no trace downstream.

Throughout, *handler* means one run of a handler method for one request, not
the handler type. Today a handler type is shared behind an `Arc` by every
request it serves, and its downstream clients are fields of it, so the
clients themselves can't tell which run a send belongs to. Whatever holds
messages has to be per run.

## Summary of the recommendation

- Handlers get an explicit context argument, `cx: &rpc::Cx`, which is
  optional per method. Decide this in stage 1: `ServiceDispatcher::dispatch`
  takes a `Cx` from then on, though the stage-1 `Cx` carries little.
- `cx.hold(&client)` gives the handler a client over an `Outbox<T>`. Its
  fire-and-forget sends are held as typed `'static` values and encoded only
  on release. Its calls go straight through.
- A handler that returns `Ok` (or can't fail) has its held messages
  released. One that returns `Err`, panics or is cancelled has them
  discarded.
- The reply to the caller is sent as soon as the held messages have been
  handed to the server's releaser, not after they are written.
- Releases go out in completion order. Each handler's messages to one
  destination stay together and in the order it sent them. One releaser
  drains every completed handler that is ready (group commit), with no
  timers.
- Two input positions: the *read* position (Aeron's image position) advances
  when handlers stop borrowing their input, as already designed. A separate
  *committed* position advances only once an input's outputs are out. The
  committed position is what a replayable source (Aeron Archive, Kafka)
  persists.
- Budget: each admission reserves a base outbox allowance from a
  server-wide pool. A running handler never waits for outbox memory: growth
  beyond its base is taken only if free, and otherwise the send fails.
- Delivery: at-least-once when the input can be replayed, otherwise
  whatever the input gives. Across destinations nothing is all-or-nothing.
- Deadlocks: queueing never waits, a handler never waits for its own held
  messages, and a call to a destination the handler holds messages for fails
  at once.

The rest explains each choice and the alternatives.

## How handlers reach their clients

The open question in the structured-payloads design. It has to be settled
before stage 1 fixes handler signatures.

### Option A: a context argument (recommended)

```rust
#[rpc]
pub trait Orders {
    async fn place(&self, cx: &rpc::Cx, order: Order<'_>) -> Result<OrderId, OrderError>;
    // No context: written as today.
    async fn count(&self) -> usize;
}

impl Orders for OrderBook {
    async fn place(&self, cx: &rpc::Cx, order: Order<'_>) -> Result<OrderId, OrderError> {
        // A call is sent at once: its reply is needed now.
        let price = cx.hold(&self.prices).quote(order.sku).await?;
        let id = self.insert(&order, price)?;
        // Held until `place` returns Ok.
        cx.hold(&self.audit).placed(Placed { id, price }).fire_and_forget().await?;
        Ok(id)
    }
}
```

- `#[rpc]` recognises a parameter written `&Cx` or `&rpc::Cx` (by how it is
  written, as it already recognises `Result`) straight after `&self`. Methods
  without one are unchanged, so existing services keep compiling. The client
  method never has it: the context isn't sent.
- `#[rpc(local)]` handlers take it in the same place. Their held messages are
  moved values, since the direct transport doesn't encode.
- `cx.hold(&client)` returns the same generated client over
  `Outbox<T>`. That needs a small trait the generated clients implement, to
  get the transport and rebuild the client over another.
- `ServiceDispatcher::dispatch(&self, req, cx: Cx)` takes an owned `Cx` that
  the server creates per request. Hand-written dispatchers see it too.
- In stage 1, `Cx` carries what is useful already: the service and method,
  and the server's going-away signal. Stage 4 adds `hold`.

For:

- What is held is visible at the call site, and a reviewer can see which
  sends wait for completion.
- No executor dependency. `Server::serve_connection` lets the caller choose
  the runtime; a context argument works on any of them.
- Handlers are easy to test: build a `Cx`, call the method, look at what it
  held.
- A sub-task the handler spawns gets only what the handler passes it. If an
  `Outbox` outlives its handler, later sends fail with an error rather than
  going out unheld.

Against:

- Signature noise, and helpers that send need `cx` passed down. That's the
  point, but it is a cost.
- Holding is opt-in per client: a handler that uses `self.audit` directly,
  without `cx.hold`, sends at once. It can't be forced on, since clients are
  plain user values.

### Option B: a task-local

The dispatcher sets the current outbox while it polls the handler (a
`tokio::task_local!`, or a thread-local set around each poll), and every
client's `fire_and_forget` checks it. Handler signatures don't change.

Rejected, because:

- The same line of code behaves differently depending on which future polls
  it. A future the handler awaits but didn't create (a shared future, or
  one from a library) would have its sends held, and a task the handler
  spawns would silently send unheld.
- `tokio::task_local!` ties core to tokio's task model. A thread-local set
  around each poll avoids that, but every send in the process then pays for
  a check.
- Testing a handler means setting up the ambient state.
- It could be added later on top of option A, as `Outbox::current()`,
  without breaking anything. The reverse isn't true: adding a context
  argument later changes every handler and hand-written dispatcher.

### Option C: a manual outbox

The handler builds `Outbox::new(&self.audit_transport)`, sends through it and
awaits `outbox.release()` before returning. No framework support is needed.

Its gaps: it is easy to miss a `release` on an early `return Ok(..)`; the
server can't reserve budget at admission, group-commit, or tie releases to
the committed position. Keep `Outbox<T>` usable this way (batch jobs, tests,
code outside handlers), but don't make it the handler mechanism.

## What is held

| Sent by the handler | Held? | Why |
|---|---|---|
| Fire-and-forget through `cx.hold` | Yes | The requirement. |
| Call through `cx.hold` | No | The handler awaits the reply, so holding it until the handler completes would wait forever. |
| Anything through a client not from `cx.hold` | No | Holding is explicit. |
| The handler's reply to its caller | Sent after hand-off, not after release | See below. |

Calls passing through means the outbox only holds a handler's one-way
effects. A call with side effects takes effect at once, even if the handler
later fails. Say so in the docs, and treat calls from a handler as reads.

It also reorders a handler's messages to one destination: if it sends
`tell A` then `call B` to the same service, B arrives first. The rule under
[Deadlocks](#deadlocks) turns the dangerous form of this into an error.

### The reply

Three choices for when the reply goes:

1. **After the held messages are written.** The caller then knows the outputs
   are out. But that's weaker than it sounds: written isn't processed, and on
   another connection it isn't even ordered. And it adds a wait: the reply
   now waits on downstream capacity. With a sequential caller (an actor) that
   is also the downstream, that wait deadlocks (see Deadlocks).
2. **After hand-off to the releaser (recommended).** The handler has
   finished, so its outputs can no longer be discarded by a failure of the
   handler, only by the transport or a crash. The reply doesn't wait on
   downstream capacity.
3. **Before hand-off.** No benefit over 2: hand-off is a queue push.

A release that fails after the reply is reported through a server hook and
logged. It also stops the committed position advancing, so a replayable
input is run again. Whether a service may opt into choice 1 is an open
question.

## Holding typed values

| | Hold typed `'static` values, encode on release (recommended) | Encode when queued | Hold a transport buffer (claim, loan) |
|---|---|---|---|
| Borrowed (non-`'static`) messages | No: owned or `Cow::Owned` fields | Yes | Yes |
| Copies on release | None: encoded straight into the claim or loan | One: bytes into the claim | None |
| Direct transport (moved values) | Works | Impossible | Impossible |
| Effect on other senders | None | None | Aeron: an uncommitted claim stops readers past it, for everyone. iceoryx2: loans come from a bounded pool, so held loans starve other handlers. |

Holding typed values is the only choice that works for every transport, and
the structured-payloads design already says messages held before encoding
need owned fields. Misuse is a lifetime error at the `fire_and_forget`.
Encoding on queue could be added later as `hold_encoded` for borrowed
messages, at the cost of a copy; it's listed as an open question.

When queued, a message is *measured* with its format's size function. That
checks it against the service's maximum message size and charges its size to
the handler's budget. For `Postcard` the measuring runs the message's
`Serialize` against a counter, so serde errors surface to the handler then,
not at release. Since the held value is owned and can't change, encoding it
on release can then only fail in the transport.

Each held message is a boxed, type-erased entry carrying its own transport
clone. That's one allocation per message, which a per-handler arena can
remove later.

## Completion

| Handler outcome | Held messages | Committed position |
|---|---|---|
| Returns `Ok`, or a method that can't fail returns | Released | Advances once they are out |
| Returns `Err(E)` | Discarded | Advances: the input was handled |
| Panics | Discarded; caller gets the protocol error it gets today | Advances |
| Cancelled (connection dropped past the grace period) | Discarded | Does not advance |

Discarding on `Err` matches a transaction and handles the case that matters:
`?` returning early after some sends were queued. The cost is that a handler
can't emit, say, an audit message about its own failure. It can use a client
without `cx.hold` for that, and whether to add a per-send "release even on
error" is an open question.

Sends through an `Outbox` after its handler completed fail with an error
saying it is closed. So do sends from a task the handler spawned that
outlives it.

### Shutdown

During a graceful shutdown, running handlers finish and their releases run
as usual. A connection waits for its handlers' releases to be handed to the
transport and flushed, as it now waits for their replies, before it
closes. The server's own order is: stop admitting, let handlers finish,
drain the releaser and flush each downstream transport once, record the
final committed position, then close.

Past the grace period, handlers are cancelled and their held messages
discarded. A release that has started may be cut off, leaving a prefix of
its messages sent. Its input isn't committed, so a replayable input runs it
again and the prefix is sent twice.

A downstream transport that is itself going away fails sends with
`ShuttingDown`. Those messages weren't sent, and the release reports it.

### `flush`

`Outbox<T>::flush` forwards to `T::flush`, as every wrapping transport must.
It does not release held messages, and it doesn't wait for them, since they
aren't sent yet. A handler that wants its sends out before it continues is
asking for an unheld send, and should use the client without `cx.hold`. The
releaser itself flushes each transport it sent to, once per batch.

## Release order

Messages from one handler to one destination (a transport connection and a
service) go out contiguously, in the order the handler queued them. The
question is the order *between* handlers.

| Order | Cost | Gives |
|---|---|---|
| Completion order (recommended) | Nothing extra. | Lowest latency; one slow handler delays only itself. Matches today's replies, which go in completion order. |
| Input order, per connection and service | Head-of-line blocking: a slow handler holds back the outputs of every later one, and their budget stays reserved. | Outputs in the order inputs were admitted, which is the order the server already guarantees for admission. |
| Input order, per service across connections | As above, over a wider scope. | Little: there is no defined order between connections, so this is arrival order. |
| Per key | Needs a key, which rpc doesn't have. | Kafka-partition-style order. Belongs to the actor layer, where each actor is a key. |

Recommend completion order, with the committed position still kept in input
order (below). A dispatcher that runs requests one at a time, like a
sequential actor, gets input order for free, since completion order is then
input order. Input-ordered release could be an opt-in per service later; it's
an open question whether core needs it.

### Group commit

Completed handlers push their held messages onto a queue. A releaser drains
everything that is ready, sends it grouped by destination (each handler's
messages together), flushes each transport it touched once, and then
advances committed positions. It never waits for more work to arrive: under
light load each batch is one handler; under heavy load batches grow on their
own. This is the adaptive batching the actor layer wants, and a release per
handler would cost a flush per handler.

The releaser also keeps each handler's messages to one destination
contiguous, without a per-transport lock.

In-process transports need care. `InMemoryTransport::fire_and_forget` runs
the handler before returning, so the releaser would run downstream handlers
itself, one after another, and a service that sends to itself would recurse.
In-process fire-and-forget should queue the request rather than run it, when
it is the releaser sending. The direct transport (stage 2) should be designed
that way from the start.

## Input positions

The structured-payloads design advances Aeron's image position to the oldest
fragment still held by a handler (the low-water mark). The suggested option
here was to publish outputs before advancing it, so an input counts as
consumed only once its outputs are out.

That conflates two positions:

- **Read position**: how far the transport may reuse its buffers. For Aeron,
  the image position, which frees the log buffer and the publisher's flow
  control. It should advance as soon as no handler borrows the input. With
  held messages owned, that is when the handler body completes, before
  release. Tying it to release instead would make a slow downstream stall the
  input's publisher, and gain nothing: if the process crashes, plain Aeron
  doesn't replay anyway.
- **Committed position**: the low-water mark of inputs whose outputs are out
  (or that produced none). Only this one matters for recovery, and only when
  the input can be replayed: an Aeron Archive recording, a Kafka partition.
  The application or transport persists it, and on restart replays from
  there.

So adopt the suggestion for the committed position, not the read position.
Both are kept in input order per stream, whatever the release order. The
Aeron rule that copies out a long-held input and advances past it moves only
the read position.

"Out" means the downstream transport's `flush` returned: for TCP, written to
the socket; for Aeron, offered into the publication's log; for a Kafka
transport, acknowledged by the brokers. At-least-once is only as strong as
that.

## Delivery semantics

| Input | What the outbox gives |
|---|---|
| Not replayable (TCP, in-memory, iceoryx2, plain Aeron) | No outputs from a handler that failed. Inputs in flight at a crash are lost with their outputs, so overall at-most-once. |
| Replayable, committed position persisted | At-least-once. After a crash, inputs after the committed position run again, including ones whose outputs went out (they completed out of order, or the crash came between flush and commit). Duplicates are bounded by the inputs in flight. |
| A Kafka transport for both sides, releasing in a Kafka transaction | Exactly-once within Kafka (see Alternatives). |

Downstream services must be idempotent to use at-least-once. Two ways:

- An origin id per output: the input's stream and position, and the output's
  index in its handler. Receivers drop ids they've seen. This is only correct
  for deterministic handlers: one that reads a clock or other state may
  produce different outputs on replay, and the receiver would drop a new
  message as a duplicate.
- Idempotency in the message itself (a business key the receiver checks).
  Works for any handler; it's the user's job.

Origin ids need room in the request header. Stage 1 fixes that header's
layout, so whether to reserve space now (a flags field, say) is an open
question.

## Several destinations

A handler that holds messages for several transports or services gets:

- its messages to each destination sent in order, or a prefix of them if
  that destination's connection fails part-way;
- no all-or-nothing across destinations. If one fails, the others are still
  sent: with a replayable input, the input runs again and the successful
  destinations see duplicates, which idempotency covers; without one, sending
  what can be sent is the better outcome.

All-or-nothing across independent destinations needs two-phase commit, and
none of the planned transports takes part in one. The docs should say so in
these words, rather than letting "outbox" suggest atomicity.

Within one destination, a batch frame (several requests that the receiver
admits together, or not at all) would make a handler's messages to that
destination all-or-nothing against transport loss. It's also how actor
mailboxes would batch. Listed as an open question.

## Bounds

- **Per handler**: a limit on held bytes and messages, declared per service
  next to its maximum message size. Exceeding it fails the send with an
  `OutboxFull` error at once.
- **Overall**: a server-wide pool. Each admission reserves the service's base
  allowance from it, and waits there if the pool is short. That wait is part
  of admission, so it behaves like the admission waits the server already
  has: later requests to the same service on that connection wait, others
  don't, until the admission queue is full and the connection stops reading.
  Pressure on the pool so reaches clients the way it already does.
- **Growth** beyond the base allowance is taken from the pool only if it is
  free. A running handler never waits for outbox memory.
- **Release**: a handler's reservation moves with its messages to the
  releaser and is returned once they are handed to the transport. The input
  borrow is dropped earlier, at completion. While a release waits on a full
  transport, it holds only that reservation and an uncommitted position, not
  the handler's input or its place in admission.

Reserving the whole per-handler limit at admission would also be safe, but
wastes the pool on handlers that send little. Reserving nothing would make
the pool a place where running handlers wait on each other.

If releasing blocks, because a downstream transport is back-pressured,
reservations stay with the releaser, the pool shrinks, and admission slows:
back-pressure reaches the inputs, which is what a pipeline wants. A
downstream that has gone fails its sends; the release reports the failure
and returns the reservation.

## Deadlocks

The outbox must not add a way to deadlock. Each way one could arise, and what
rules it out:

1. **A handler waits for its own held messages.** Calls aren't held, and
   nothing in the outbox waits for completion: queueing returns at once.
2. **A handler calls a service whose answer depends on what the handler
   holds**, for example `tell D` then `call D` where D waits for the tell.
   The tell can't arrive until the handler completes, which waits for the
   call. Rule: a call through an `Outbox` to a destination it holds messages
   for fails at once with an error naming the problem. A handler that means
   it can call before telling, or use a client without `cx.hold`, which is
   then explicit. This needs a transport identity to compare (an `Arc`
   address, say), so clones of one connection count as one destination.
   It doesn't catch the indirect form, where the handler calls E and E
   calls D: two connections to one server, or a third service in between,
   look like different destinations.
3. **Running handlers wait on each other for outbox memory.** Ruled out by
   reserving at admission and never waiting for growth.
4. **The reply waits on downstream capacity.** With a sequential caller X (an
   actor) that calls handler Y, and Y holds a tell to X: if Y's reply waited
   for the tell to be written, and X's mailbox were full, X couldn't drain it
   while awaiting Y's reply. Ruled out by replying after hand-off, not after
   release.
5. **Release waits on admission.** If the releaser ran in-process
   downstream handlers inline, a release could wait on an admission that
   waits on the pool the releaser is holding. Ruled out by in-process
   transports queueing what the releaser sends (see Group commit).

What remains is a cycle of bounded queues between services: A's outputs go to
B, B's go back to A, and every queue is full. That doesn't come from the
outbox: a handler sending directly today blocks the same way, and holds its
admission slot while it does, which the outbox's releaser doesn't. Only a
topology can rule it out, by giving each cycle one edge that doesn't wait (an
unbounded queue, or one that spills or drops). The actor layer knows its
topology and should do that; rpc core can't, and should document it.

## Alternatives

- **Transactional outbox pattern.** Write state changes and outgoing
  messages to one database in one transaction; a relay publishes the
  messages later. It makes state and outputs atomic and durable, but rpc has
  no store, and a handler's state lives wherever its author put it. The
  in-memory outbox here borrows the name, not the durability: it's
  release-on-success, not a log. A handler that needs the pattern can use it
  with its own database; nothing here gets in the way.
- **Kafka transactions.** A consume-transform-produce loop sends its outputs
  and its input offsets in one transaction, and `read_committed` consumers
  see all or none. That is the release here plus the committed position,
  made atomic by the broker. So design release as a batch handed to each
  transport, which a Kafka transport can wrap in a transaction (and include
  the input's offset when the input is the same cluster). Other transports
  send the batch in order.
- **Group commit across handlers.** Adopted, as the releaser's strategy
  rather than as a different guarantee.
- **A sequencer.** Put every input on one ordered log (Aeron Cluster, LMAX
  style), run deterministic handlers one at a time, and outputs follow from
  the log; replay regenerates them exactly, and receivers dedupe by sequence.
  This gives total order and exact replay, but needs deterministic,
  sequential handlers, which concurrent async handlers aren't. It suits an
  actor layer, or a service built on Aeron Cluster, more than rpc core. The
  origin ids and committed position above are the pieces of it core can
  offer.
- **Compensation (sagas).** Send at once, and send undo messages on failure.
  Needs an undo for every message and a place to run it from after a crash.
  It's a pattern for users, not a mechanism for core.

## Effect on the stages

- **Stage 1.** Add `Cx` and the optional `cx: &Cx` parameter to `#[rpc]`
  and `#[rpc(local)]`; `ServiceDispatcher::dispatch` takes a `Cx`. Decide
  whether the request header reserves room for origin ids.
- **Stage 2.** The direct transport queues fire-and-forget sends instead of
  running the handler inline.
- **Stage 3.** Aeron keeps its read position as designed, and also exposes a
  committed position.
- **Stage 4.** `Outbox<T>`, `cx.hold`, the releaser, budgets, the
  held-destination check (with a transport identity, added as a defaulted
  method so it doesn't break transports), and the release hook.

## Open questions

- The context type's name, and whether `#[rpc]` recognises it by how it is
  written or by an attribute on the parameter.
- Release on `Err`: discard (recommended), or release, or discard with a
  per-send "release even on error"?
- Should a service be able to opt into its reply waiting until its outputs
  are written, accepting the deadlock in Deadlocks item 4?
- Encoding on queue (`hold_encoded`) for borrowed messages: needed, or is
  `'static` enough?
- Reserve header space for origin ids in stage 1?
- Input-ordered release: an opt-in in core, or only in the actor layer?
- Is the held-destination check too strict? Some `tell D, call D` pairs are
  harmless.
- A batch frame, for all-or-nothing per destination and for mailbox batching.
- Who persists the committed position for Aeron Archive: the transport, or
  the application through a hook? Depends, like the read position, on what
  the Rust Aeron bindings expose.
