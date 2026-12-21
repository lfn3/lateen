# Releasing a handler's outputs when it completes

Status: proposal. Written 2026-12-18 and revised the same day after review
on PR #33: the first draft's context argument is replaced by outputs in the
return type, and replies move onto the service's output stream. Builds on
[structured payloads](structured-payloads.md) (PR #31), whose stage 4 this
is. A few choices affect the stage-1 frame layout (see
[Effect on the stages](#effect-on-the-stages)).

## The requirement

Several async handlers run concurrently. Each handler's outgoing messages
are released only once that handler completes, so a handler that fails
part-way leaves no trace downstream.

Throughout, *handler* means one run of a handler method for one request, not
the handler type, which is shared behind an `Arc` by every request it serves.

## Summary of the recommendation

- **Outputs are part of what the handler returns.** A method that emits
  returns `Result<Emit<T, S>, E>`: its reply `T` plus the messages it emits,
  of the output service `S`. The returned value is the batch, and nothing
  else is released. `Err` carries no outputs, so `?` discards them because of
  the types. A panic or cancellation returns nothing.
- **One output stream per service.** It carries both the service's replies
  and its events. A handler's whole batch, reply included, is one append:
  all-or-nothing, contiguous, and in the same order for every reader.
- **Request/response runs on streams.** A request carries the caller's
  session and call id; its reply is an item on the service's output stream
  addressed to them, and the caller picks it out. A separate reply channel is
  deferred until one of the costs below makes it worth having.
- **Several output streams means several services.** A struct can implement
  several `#[rpc]` traits, each with its own stream. One handler still
  appends to one stream.
- **Release in completion order,** grouped by one releaser that drains
  whatever is ready, with no timers.
- **Two input positions.** The *read* position frees transport buffers once
  no handler borrows the input. The *committed* position advances only once
  an input's batch has been appended, and is what a replayable source
  persists.
- **Exact duplicate removal for replayable inputs,** from the batch header,
  without needing handlers to be deterministic.
- **Budget reserved at admission,** from a server-wide pool. A batch is
  measured when the handler returns; one over its limit fails the handler
  and nothing is appended.
- **Deadlocks are avoided by construction:** nothing is sent until the
  handler returns, and a reader that may wait on a stream's producer never
  paces that stream.

The rest explains each choice and the alternatives.

## Handler signatures

```rust
#[rpc(emits = OrderEvents)]
pub trait Orders {
    async fn place(&self, order: Order<'_>)
        -> Result<Emit<OrderId, OrderEventsRequest>, OrderError>;
    // No outputs: written as today. Its reply still goes on the stream.
    async fn count(&self) -> usize;
}

#[rpc]
pub trait OrderEvents {
    async fn placed(&self, e: Placed);
    async fn reserve(&self, r: Reserve);
}

impl Orders for OrderBook {
    async fn place(&self, order: Order<'_>)
        -> Result<Emit<OrderId, OrderEventsRequest>, OrderError>
    {
        // A call is sent at once: its reply is needed now.
        let price = self.prices.quote(order.sku).await?;
        let id = self.insert(&order, price)?;
        Ok(Emit::new(id)
            .tell(OrderEventsRequest::Placed(Placed { id, price }))
            .tell(OrderEventsRequest::Reserve(Reserve { sku: order.sku, qty: order.qty })))
    }
}
```

- `#[rpc]` recognises `Emit<..>` by how it is written, as it already
  recognises `Result`. The client method strips it: `OrdersClient::place`
  still returns `Result<OrderId, OrderError>`.
- `emits = OrderEvents` names the output service. Every `Emit` in the trait
  must use its request type, `OrderEventsRequest`, and the macro checks that.
  Methods without `Emit` are unchanged, so existing services keep compiling.
- `#[rpc(local)]` works the same way. Its emitted values are moved, not
  encoded.
- A fire-and-forget method that emits returns `Emit<(), S>`. Its batch has
  no reply.
- A helper that emits returns its outputs, or takes `&mut Emit`.
- Testing a handler means calling it and looking at what it returned.

The dispatcher's reply future yields the response plus the outputs. That is
the only change to a public interface, and it can be made in stage 4
without breaking anyone.

### Why not a context argument or a task-local

The first draft gave handlers `cx: &lateen::Cx` and held the sends made through
`cx.hold(&client)`. Review rejected it:

- **Two paths.** The reply went one way and the held messages another, under
  different rules: the reply always went, outputs only on `Ok`, and a panic
  made up a reply of its own. With outputs in the return type there is one
  path and one rule.
- **Runtime checks.** Sends after the handler returned had to fail as
  "outbox closed", and "tell D, then call D" had to be caught by comparing
  transports. In the return type both go away: nothing can be added after
  return, and nothing has been sent before it.
- **A task-local is worse still:** whether a send is held would depend on
  which future polls it, and it ties core to one runtime.

A context argument may still be worth having for other things, such as the
going-away signal, but not for outputs.

## The output stream

Every service has exactly one output stream. It is bound when the service is
registered; without a binding it is the transport the service is served
over.

```rust
Server::new().register(OrdersDispatcher::new(book).emitting_to(order_events));
```

| Transport | One stream is |
|---|---|
| Aeron | one publication: a channel and stream id |
| iceoryx2 | one publish-subscribe service |
| Kafka | one topic partition |
| TCP | the server's writes, routed per connection: each connection gets its own replies and the events it subscribed to |
| Direct | one in-process queue |

On the wire a stream is a sequence of batch frames:

- **Batch header:** the origin (the input stream and position the batch came
  from), the producer's committed position for that input stream when the
  batch was appended, and the item count.
- **Reply item:** session, call id, status (`Ok`, `Err`, protocol error,
  shutting down) and body.
- **Event item:** method and body. One stream carries one service, so no
  service name is needed.
- **Control item:** going-away.

A reader decides from an item's header whether it wants the item: a client
keeps the replies for its session, and a subscriber keeps events. Neither
decodes a body it skips.

### What one stream costs

These are the costs that would make us add a separate reply channel later:

- **Every reader gets all the traffic.** A client that only makes calls
  still receives everyone's replies and events. Filtering on the item header
  keeps that cheap on IPC and multicast. Over Aeron UDP unicast, one
  publication reaching many clients means multi-destination-cast, which
  sends a full copy to each, so the server's send bandwidth is clients times
  the stream's traffic.
- **Every reader can see every reply.** Fine within one trust domain, not
  across them.
- **Flow control is shared.** A slow reader either holds back the stream for
  everyone or, if untethered, is dropped. A dropped client loses its
  replies, so its pending calls fail as they do today when a connection
  drops: the call may have run.
- **Point-to-point transports can do better.** TCP and the direct transport
  route each reply only to its caller, so none of the above applies to them.
  That's an optimisation inside the transport, not a different model.

If a reply channel is added later, the reply item and the request's session
and call id stay as they are; only where the transport sends the reply
changes. For Aeron UDP the natural choice is response channels (Aeron
1.44+): the server creates a small-term publication per client, which
matches the per-client image the request side already has. For Aeron IPC, a
shared reply stream with untethered readers is cheaper.

### Several streams: several services on one struct

A struct that needs two output streams implements two `#[rpc]` traits, each
declaring its own `emits`, and registers both dispatchers. Each handler
belongs to one service, so a handler still appends to exactly one stream;
what's given up is one handler appending to two streams atomically. Anything
that must reach another system is forwarded by a reader of the stream.

The generated `XDispatcher::new(handler: H)` wraps the handler in its own
`Arc`, so today two dispatchers can't share one struct. The macro needs a
constructor that takes an `Arc<H>`, such as `from_arc`, or
`new(impl Into<Arc<H>>)`.

## Request/response on streams

| Today | On streams |
|---|---|
| `RequestFrame { id, service, payload }` | A request item: service, method and body, and for a call a session and call id. Fire-and-forget leaves them out. The service stays because one input stream, such as a TCP connection, can carry requests for several services. |
| `ResponseFrame` | A reply item on the service's output stream. |
| `RpcSink` / `RpcSource` | A `Publication` for requests and a `Subscription` to the service's output stream. |
| `MultiplexedTransport` | Mostly unchanged: call ids, waiters and going-away, on top of a publication and a subscription. |
| `Server::read_requests` | A stream reader, admitting per (input stream, service) as it now admits per (connection, service). |
| `write_responses` | The releaser: the reply is part of the handler's batch. |
| `GOING_AWAY` | A control item on the output stream. |

The transport traits, roughly:

```rust
pub trait Publication: Clone + Send + Sync + 'static {
    type Format: Format;
    fn append(&self, batch: Batch<'_>) -> impl Future<Output = Result<Position, TransportError>> + Send;
    fn flush(&self) -> impl Future<Output = Result<(), TransportError>> + Send;
}

pub trait Subscription: Send + 'static {
    type Format: Format;
    fn next(&mut self) -> impl Future<Output = Result<Received<Batch>, TransportError>> + Send;
    fn commit(&mut self, up_to: Position);
}
```

Call ids change:

- **Ids need a session.** Replaying an input stream regenerates old replies,
  and a restarted client reusing ids would match them to new calls. Each
  client start takes a new session id.
- **Clients drop stray replies:** any for another session, or with an id
  they aren't waiting for.
- **No wrapping:** a session plus a 64-bit counter.

`Dispatchers` stays independent of connections and call ids, as it is today.

## What is held

An `Emit` holds typed `'static` values and encodes them only on release,
straight into the publication's claim or loan.

| | Typed `'static`, encode on release (recommended) | Encode when added | Hold a transport buffer |
|---|---|---|---|
| Borrowed messages | No: owned or `Cow::Owned` fields | Yes | Yes |
| Copies on release | None | One | None |
| Direct transport (moved values) | Works | Impossible | Impossible |
| Effect on other handlers | None | None | Aeron: an uncommitted claim stops readers past it. iceoryx2: held loans starve the pool. |

The reply is held the same way. A reply that borrows from its request has to
be encoded before the input is released; that is the one case encoded on
return.

When the handler returns, the server *measures* the batch with the stream's
format: each item's size, and for `Postcard` its `Serialize` run against a
counter. That checks the batch against the stream's maximum message size and
the handler's budget, and surfaces serde errors. A batch that fails either
check fails the handler as a panic does: nothing is appended, and the caller
gets an error reply. Since the held values are owned, encoding on release
can then only fail in the transport.

`Emit` can't be measured as items are added, because the stream's format is
bound at registration and isn't known to the handler.

## Completion

| Handler outcome | Appended | Committed position |
|---|---|---|
| Returns `Ok(emit)`, or a method that can't fail returns | Reply and events, as one batch | Advances once appended |
| Returns `Err(e)` | The error reply only | Advances |
| Panics, or its batch fails measuring | A protocol-error reply | Advances |
| Fire-and-forget input returns `Err` or panics | Nothing; logged | Advances |
| Cancelled (past the shutdown grace period) | Nothing | Does not advance |

Whether an error may carry outputs, as `Result<Emit<T, S>, Emit<E, S>>`, is
an open question. Today it can't, which is what makes `?` safe.

### Shutdown

Running handlers finish and their batches are appended as usual. The server
stops admitting, drains the releaser, appends a going-away control item,
flushes each stream once, records the final committed positions, and
closes. Past the grace period, handlers are cancelled and their batches
never exist; their inputs aren't committed, so a replayable input runs them
again.

## Release order

A batch is one append, so each handler's items stay contiguous. The question
is the order between handlers.

| Order | Cost | Gives |
|---|---|---|
| Completion order (recommended) | Nothing extra | Lowest latency; a slow handler delays only its own batch. Matches today's replies. |
| Input order, per input stream | Head-of-line blocking: a slow handler holds back every later batch, replies included, and their budget stays reserved | Outputs in the order inputs were admitted |

A dispatcher that runs requests one at a time, like a sequential actor, gets
input order for free. Input order as an opt-in per service is an open
question.

### Group commit

Completed handlers push their batches onto a queue. The releaser drains
everything that is ready, appends it, flushes each stream it touched once,
and then advances committed positions. It never waits for more work: under
light load each round is one batch, under heavy load rounds grow on their
own. This is the adaptive batching the actor layer wants.

Sending a tell on `InMemoryTransport` runs the receiving handler before it
returns, so a releaser appending to an in-process stream would run
downstream handlers itself, and recurse for a service that emits to itself.
In-process streams must queue what is appended. The direct transport
(stage 2) should be built that way.

## Input positions

- **Read position:** how far the transport may reuse its buffers. For Aeron,
  the image position. It advances once no handler borrows the input, which,
  since held values are owned, is when the handler returns, before release.
  Tying it to release would let a slow output stream stall the input's
  publisher for no gain.
- **Committed position:** the low-water mark of inputs whose batch has been
  appended and flushed. It matters only for inputs that can be replayed
  (Aeron Archive, Kafka), which persist it and replay from it after a
  restart.

Both advance in input order per input stream, whatever the release order.
"Flushed" means the publication's `flush` returned: for TCP, written to the
socket; for Aeron, offered into the log; for Kafka, acknowledged.

## Delivery and duplicates

| Input | What readers get |
|---|---|
| Not replayable (TCP, in-memory, iceoryx2, plain Aeron) | Each batch whole or not at all. Inputs in flight at a crash are lost with their batches: at-most-once. |
| Replayable, committed position persisted | At-least-once, made exact by the batch header (below). |
| Kafka on both sides, appended in a Kafka transaction with the input offset | Exactly-once within Kafka. |

After a crash, the producer replays inputs above its committed position.
Some of those completed out of order before the crash, and their batches are
already on the stream. A reader removes the repeats using the batch header:

- It keeps, per input stream, the highest committed position it has seen in
  any header, and the origins it has seen above that.
- It drops a batch whose origin is at or below that committed position, or
  already in its set.

The set holds at most the inputs that were in flight, so the state is small.
The first batch for an input wins, so handlers needn't be deterministic: a
handler that reads a clock and produces something different on replay has
its second batch dropped, not delivered twice. A reader persists this state
with its own position.

Replies regenerated by a replay carry the old session, so clients drop them.

## Bounds

- **Per handler:** a limit on a batch's bytes and items, declared per service
  next to its maximum message size. It is never above the stream's maximum
  message size (for Aeron, an eighth of the term length), so a batch is
  always one message.
- **Overall:** a server-wide pool. Each admission reserves the service's base
  allowance and waits there if the pool is short. That wait is part of
  admission, so it pushes back on clients the way admission already does.
- **On return:** a batch larger than its base allowance takes the rest from
  the pool only if it is free; otherwise the handler fails as above. A
  returned handler never waits for memory.
- **Release:** the reservation moves with the batch to the releaser and is
  returned once the batch is appended. While an append waits on a full
  stream, it holds only that reservation and an uncommitted position, not
  the input or its place in admission.

So a back-pressured output stream keeps reservations in the releaser, the
pool shrinks, and admission slows: back-pressure reaches the inputs.

## Several readers, later

Several readers of one stream is a transport capability; `Emit` doesn't
change when it's added.

- **Each reader has its own position,** like Kafka consumer groups.
- **Aeron, iceoryx2 and Kafka support it natively.** Over TCP it needs a
  server that retains the stream and serves readers from a position,
  effectively a small broker, so it comes last.
- **A slow reader** either paces the stream for everyone or falls behind and
  catches up from retained data (Aeron Archive, Kafka retention). That is a
  choice per stream.
- **Readers of events have no one to report errors to.** A stream reader
  needs a policy for a handler that fails: skip and advance, stop, or move
  the input to a dead-letter stream.
- **Versioning matters sooner,** since readers upgrade on their own
  schedules and may meet old retained messages.
- A trait used only for events could be marked `#[rpc(stream)]`, with the
  macro checking that every method returns `()`.

## Deadlocks

The outbox must not add a way to deadlock.

1. **A handler waits for its own outputs.** Nothing is sent until the handler
   returns, so there is nothing to wait for.
2. **"Tell D, then call D", where D waits for the tell.** The tell is a value
   the handler holds, and it plainly hasn't been sent when the call is made.
   That is ordinary program order, not a hidden wait.
3. **Running handlers wait on each other for budget.** Reservations are made
   at admission, and growth on return never waits.
4. **A caller that also reads the stream's events.** A sequential caller X
   calls service Y and also subscribes to Y's events. If X's event reader
   paces Y's stream and stops taking events while X waits for its reply, Y
   can't append the reply, and X waits forever. Two rules rule it out:
   - Replies and events are read by separate readers with their own
     positions, even within one process (on Aeron, two subscriptions). The
     reply reader only completes waiters, and never waits.
   - An event reader whose progress may depend on the stream's producer
     never paces that stream: it is untethered (dropped when too far behind)
     or catches up from retained data.
5. **Release waits on admission.** A releaser running in-process handlers
   inline could wait on an admission that waits on the pool it holds.
   In-process streams queue instead (see Group commit).

What remains is a cycle of bounded queues between services, each full. A
handler sending directly today blocks the same way, and holds its admission
slot while it does, which the releaser doesn't. Only a topology can rule it
out, with one edge per cycle that doesn't wait. The actor layer knows its
topology and should do that; lateen core should document it.

## Alternatives

- **A context argument or task-local.** The first draft; see above.
- **A manual outbox:** the handler builds one, sends through it and releases
  it before returning. A release is easy to miss on an early return, and the
  server can't budget, group or commit it.
- **Several destinations per `Emit`,** each with its own queue. Rejected:
  there's no all-or-nothing across destinations without two-phase commit,
  which no planned transport supports, and no common order. Reaching other
  systems is the job of a reader that forwards.
- **A reply channel per client,** or a shared reply stream separate from
  events. Deferred: see [What one stream costs](#what-one-stream-costs).
- **Transactional outbox pattern.** State and messages in one database
  transaction, published by a relay. Durable, but lateen has no store. A reader
  that forwards from the stream plays the relay; a handler that needs
  durability with its own state can still use the pattern itself.
- **Kafka transactions.** Handing release to the publication as one batch
  lets a Kafka transport wrap it, with the input offset, in one transaction.
- **A sequencer** (Aeron Cluster, LMAX). Total order and exact replay, but
  it needs deterministic, sequential handlers. It suits the actor layer more
  than lateen core.
- **Compensation (sagas).** A pattern for users, not a mechanism for core.

## Effect on the stages

- **Stage 1.** Fix the frame layout for streams now, to avoid redoing it:
  the wire unit is a batch of items (TCP sends batches of one); request items
  carry an optional session and call id; going-away is a control item. Add a
  dispatcher constructor that shares a handler (`from_arc`). Keep
  `Dispatchers` independent of connections and call ids. PR #35 does all of
  this, with `Batch`, `RequestItem`, `OutputItem` and `CallId` in
  `lateen-core`'s `frame` module.
- **Stage 2.** The direct transport queues what is appended instead of
  running handlers inline.
- **Stage 3.** `Publication` and `Subscription`; `MultiplexedTransport`
  moves onto them; Aeron exposes the committed position alongside the read
  position, and its IPC reply readers are untethered.
- **Stage 4.** `Emit`, `emits = ..`, `emitting_to`, the releaser, budgets
  and the batch header's dedup fields.

## Open questions

- `Emit<T, S>` is verbose. Should the macro generate an alias, such as
  `OrderEventsEmit<T>`?
- Should an error be able to carry outputs, `Result<Emit<T, S>, Emit<E, S>>`?
- Input-ordered release: an opt-in per service in core, or only in the actor
  layer?
- What decides when to add a separate reply channel: fan-out bandwidth,
  readers in different trust domains, or something else?
- The failure policy for stream readers: skip, stop or dead-letter, and
  whether `#[rpc(stream)]` methods may return `Result<(), E>` to drive it.
- Who persists the committed position and the reader's dedup state for Aeron
  Archive: the transport, or the application through a hook?
