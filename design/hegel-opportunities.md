# Where Hegel would pay off next

Survey of the workspace at `origin/main` 77b84b3 (PR #45), rechecked against
78d17af (PR #47, which adds `DirectTransport` and leaves `flat` unchanged). PR #46 (heartbeat
and liveness timeout) is open and not merged, so item 8 is written against its
branch, `claude/focused-chandrasekhar-bfc28f`.

Two throwaway spikes found real defects in the `flat` layout (items 1 and 2).
Neither spike is committed.

## What Hegel 0.54 gives us

Checked against `hegeltest` 0.54.5:

- **Generators**: integers, floats, booleans, characters, text, binary,
  `vecs`/`hashmaps`/`btree_*`/`arrays`, `optional`, `tuples!`, `one_of`,
  `sampled_from`, `permutations`, `subsequences`, `from_regex`, `from_lark`
  (grammars), `recursive` and `deferred` (for nested shapes), `just`, and
  `#[derive(DefaultGenerator)]` plus `#[hegel::composite]`.
- **Stateful testing**: `#[hegel::state_machine]` with `#[rule(weight = …)]`,
  `#[invariant]`, `#[invariant(always_run)]`, `Machine::steps`, and `Pool`s of
  generated values (consumed or reused). There is also
  `#[hegel::concurrent_state_machine]` with `run_concurrent`, `max_concurrency`
  and rule `groups`: rules run on real worker threads, and the run switches to
  confirm-by-replay handling when it sees nondeterminism.
- **Search**: `tc.target(score)` / `target_labelled`, which pushes generation
  towards extremes (the `target` phase). `tc.event` and `event_value` with
  `show_statistics` (or `HEGEL_STATISTICS=1`) measure coverage. `tc.repeat`
  runs loops that shrink to the fewest iterations.
- **Settings**: `test_cases`, `seed`, `derandomize`, `database`
  (path / `None` / default `.hegel/examples`), `phases`,
  `suppress_health_check`, `stop_on_first_failure`,
  `report_multiple_failures`, and `nondeterminism_strictness`. `hegel.toml`
  profiles and `HEGEL_*` environment variables can set them, for example
  `HEGEL_TEST_CASES` for a CI soak.
- **Pinning**: `#[hegel::explicit_test_case]` and
  `#[hegel::reproduce_failure("…")]` (a failing run prints the blob).

Housekeeping: `.gitignore` only has `/.hegel`, so running the crate tests
leaves an untracked `.hegel/` folder in each crate that runs them, such as
`rpc-core/.hegel/`. Use `.hegel/` or
`**/.hegel`.

## Ranked list

Ranked by value for effort. Effort: S is under half a day, M is about a day,
L is several days.

| # | Candidate | Effort | Seam | Status |
|---|---|---|---|---|
| 1 | Flat decoding work is linear in message size | S | none | **bug found** |
| 2 | Flat reads are canonical | S | none | **bug found** |
| 3 | Transport conformance suite (differential) | M | none | new |
| 4 | Server admission and shutdown state machine | M–L | in-crate only | new |
| 5 | Flat layout algebra, loans, and owned/borrowed twins | S–M | none | extends existing |
| 6 | `RpcSink` contract model (TCP sink and write driver) | M | in-crate only | new |
| 7 | `serve_connection` vs `serve` differential | S (after 4) | in-crate only | new |
| 8 | Heartbeat and liveness (PR #46) | M | turmoil seam exists | after #46 lands |
| 9 | `#[rpc]` naming and expansion properties | S–M | none | new |
| 10 | Concurrent mux model on real threads | M | in-crate only | extends existing |
| 11 | Accept backoff schedule | S | `AcceptOnce` exists | low |
| 12 | Postcard and `Shutdown` small properties | S | none | low |

---

### 1. Flat decoding work is linear in message size (bug found)

**Property.** For any bytes, `flat::read::<T>` does work bounded by a linear
function of `bytes.len() + ReadLimits::empty_items`. Measure the work with a
test-only zero-size `Flat` type whose `read` bumps a thread-local counter, so
no timing is involved. Generate the structure (an outer list count, then the
inner lengths), and use `tc.target(reads as f64 / bytes.len() as f64)` so the
search climbs towards the worst case.

**Why.** The layout docs promise that reading refuses "lists of items that take
no bytes … longer than a limit or the message's length in bytes", and the code
says the reason is that "the message's length can't bound the work". But
`Reader::check_item` applies that bound to each list separately, so a message
holding many lists pays the bound once per list. In `Vec<Vec<()>>`, each inner
list costs 4 bytes on the wire and may claim up to `max(len, 65_536)` items,
so the total work is O(len × max(len, 65_536)):

| message | items read | time (release) |
|---|---|---|
| 16 KB | 268 M | 0.54 s |
| 64 KB | 1.07 G | 2.45 s |
| 128 KB | 4.3 G | 9.6 s |

The last two rows double the size and quadruple the time, so the cost is
quadratic. At that rate a 1 MiB body takes about 10 minutes, and the 16 MiB
frame limit allows far more. Any Flat service whose argument holds a list of
lists of zero-size items (`()`, `[T; 0]`, a field-less `#[derive(rpc::Flat)]`
struct, or a `Box` of one) can be stalled by one frame. Other shapes are not
affected: every other item takes at least one byte.

**Fix direction** (not part of this survey): give the reader one budget for
zero-byte items per message, not one per list.

**Effort** S. **Seam** none: it uses the public `flat` API and a local test
type. The property could live in `rpc-core/src/flat/mod.rs` tests.

### 2. Flat reads are canonical (bug found)

**Property.** For any bytes that `flat::read::<T>` accepts,
`flat::to_vec(&read) == bytes`. Run it on mutated valid encodings: generate a
value, encode it, overwrite one byte, then decode. This is the flat twin of the
`frame::tests::arbitrary_bytes` property, which already found the
non-canonical reply bug.

**Why.** `Reader::align` skips padding without checking that it is zero, so a
padding byte of any value is accepted. In the spike, `(u8, Vec<(bool, u64)>,
Option<String>, char)` failed on the first run and shrank to "byte 1 set to
1": `[0, 1, 0, 0, 48, …]` reads as the same value as `[0, 0, 0, 0, 48, …]`.
This matters most for the planned zero-copy transports: when a peer reads in
place, two encodings of one value are two different messages to anything that
hashes, compares or dedups by bytes. The rest of the decoder is already strict
(`Option` index 0 or 1, `bool`, `char`, UTF-8, left-over bytes).

**Decide first.** If padding should be zero, check it in `align`. If not, the
property should compare decoded values instead of bytes, and the layout doc
should say padding is ignored.

**Effort** S. **Seam** none.

### 3. Transport conformance suite (differential)

**Property.** Hegel draws one sequence of operations and runs it over every
transport, comparing each outcome with a model. The operations cover calls of
each method shape, handler `Err`s, fire-and-forget then flush, an unknown
service, an unknown method index and an undecodable body (both through
`EncodedTransport::call_encoded`), and an oversized reply. Run it over
`InMemoryTransport` with Postcard, Direct and Flat, over `DirectTransport`,
and over TCP with `serve` and `serve_connection`, each with Postcard and Flat. Use one kitchen-sink
`#[rpc]` service that has every method shape (`Result<T, E>`, `Result<T, !>`,
`Result<T, Infallible>`, plain `T`, `()`, no argument, sync and async). Then
for each format, check that every method's request and reply round-trip
through `CarryRequest`.

**Why.** Today each transport is checked by hand-written examples, and two
Hegel models cover parts of it (`sync_methods_test`: Postcard over memory and
TCP; `fire_and_forget_test`: per-service order). The iceoryx2 and Aeron
transports will each need the same contract checked, and a suite that takes a
transport factory gives them that for free. It also pins the documented
differences as an explicit capability table instead of leaving them as
surprises: `InMemoryTransport::call` lets a handler's panic reach the caller
(TCP returns `CallError::Protocol`), and in-memory fire-and-forget runs the
handler before it returns. `DirectTransport` (new in PR #47) instead gives
the TCP server's errors and queues fire-and-forget requests to run on its
driver, so it is a third behaviour for the suite to check. It also checks the error mapping in
`codec::decode_reply` and `decode_request` end to end: `WrongReply` becomes
`Protocol`, and a format error becomes `Serialization`.

**Effort** M: about 300–400 lines for the harness, then a few lines per
transport. **Seam** none, because everything goes through the public API. Put
it in a `tests/conformance/` module so the future transport crates can
`include!` it or depend on it as a dev crate.

### 4. Server admission and shutdown state machine

**Property.** A hand-polled `#[hegel::state_machine]` over
`rpc_tcp::server::read_requests`, in the style of `mux/model_tests.rs`. It
feeds a scripted `AsyncRead` that hands out frames on demand, and gives an
`admit` closure whose futures the test opens and closes.

Rules:
- deliver a batch, which may be malformed or have several items, to a drawn
  service, as a call or a fire-and-forget request;
- open or close a service's admission gate;
- trigger shutdown;
- close the reader.

Invariants:
- requests to one service are admitted one at a time, in the order they were
  sent;
- a service whose admission waits never blocks another until the waiting bytes
  reach `admission_queue_bytes`;
- reading pauses exactly when the waiting bytes reach the limit (or, for 0,
  once anything waits);
- after shutdown, `GoingAway` is sent once, every call read is refused with
  `ShuttingDown` and never admitted, and fire-and-forget requests are still
  admitted;
- each call id gets exactly one response: a reply, `ShuttingDown`, or a
  protocol error for an undecodable batch;
- the future completes only once everything read has been admitted.

**Why.** This is the server's most intricate logic, and only example tests
cover it (`full_admission_queue_stops_reading_with`, plus end-to-end order
for one service). The documented promises it checks are all on
`Server::admission_queue_bytes`: "requests to other services don't [wait], up
to a limit", "With `0`, nothing waits in the queue", and the shutdown
guarantees. Likely first finding: a batch with several items for a service
that is still admitting queues all of them, whatever the limit, so with a
limit of 0 things do wait. Over TCP only a foreign client sends such batches,
so the docs or the code should say which is meant. The same model, pointed at
a new admission front end, carries over to iceoryx2 and Aeron servers.

**Effort** M–L. **Seam** test-only and in-crate: `read_requests` is a private
generic fn taking `AsyncRead` and an `admit` closure, which is already the
right seam. Write the model in a child module of `server` (like
`mux::model_tests`). No API change.

### 5. Flat layout algebra, loans, and owned/borrowed twins

Properties, each cheap once `gs::recursive` generates nested shapes (`Vec`,
`Option`, `Box`, tuples, derived structs and enums, `Fixed` structs):

- **Round-trip and measure** over the recursive shapes: today only three flat
  generators exist (`vecs(text)`, `vecs(u64)`, `optional(i16)`) and one
  derived one (`Shape::Poly`).
- **Layout identities the docs state**: `Option<T>` has the same bytes as a
  `Vec<T>` of length at most 1; `Box<T>` the same as `T`; a tuple the same as
  a derived struct with the same fields; an enum variant the same as
  `(u32 index, fields…)`; and `Flat` and `Fixed` formats give the same bytes
  for a fixed type ("a message's bytes are the same in both"). These pin the
  layout for a peer that is not this crate, such as a C or Java Aeron
  subscriber.
- **Owned and borrowed twins**: bytes written from `String`, `Vec<T>` or `T`
  read back as `&str`, `&[T]`, `Cow` or `&T` from an aligned buffer, and the
  reverse, give equal values.
- **Loans**: `flat::write` into a buffer of any length gives `Overrun` when
  it is shorter than `measure` and `Ok(measure)` otherwise, and leaves the
  bytes beyond untouched. Reading in place works from any offset aligned to
  the type's alignment. Both match how iceoryx2 lends fixed-size slots.
- **Allocation bound**: peak allocation while reading untrusted bytes is at
  most k × len, using the existing `peak` global allocator in the rpc-core lib
  tests. A test binary can only have one global allocator, so put this one
  there.

**Why.** These catch layout drift between `write_items`/`read_items`
overrides and the default paths, for example a future fast path for `Vec<T>`
of fixed `T`. **Effort** S–M. **Seam** none.

### 6. `RpcSink` contract model (TCP sink and write driver)

**Property.** A state machine over `TcpSink` and `write_requests` with a
scripted `AsyncWrite` (the `Recorder` in `server.rs` tests is close), which
can be ready, pending or failing. Rules: send frames of drawn sizes from
several callers, flush, close, block the writer, fail the writer.

Invariants:
- the bytes written are the frames in queue order;
- a flush is answered only after every frame queued before it has reached the
  underlying writer's `flush`;
- bytes held in the queue never exceed `send_queue_bytes`, except for one
  frame larger than the queue, sent once it is empty, which never starves;
- close happens after the frames queued before it;
- after close, `flush` returns `Ok` only if every frame was written
  (`wrote_all`), and `ConnectionClosed` after a write failure.

**Why.** Back-pressure and flush semantics are what an Aeron sink has to get
right too, since `offer` returns `BACK_PRESSURED`. A property suite that takes
any `RpcSink`, plus a harness for the other end, becomes the conformance test
for the new sinks. Today the `send_queue_bytes` behaviour is checked by one
example (`send_queue_bytes(1)`).

**Effort** M. **Seam** in-crate test module: `TcpSink::new` and
`write_requests` are private.

### 7. `serve_connection` vs `serve` differential

**Property.** The same scripted connection, with requests, gated handlers,
shutdown at a drawn point and a grace period, gives the same multiset of
responses, the same `GoingAway`, and the same closing behaviour whether it is
served by `serve_connection` (`run_requests`) or by `serve_spawning`.

**Why.** These are two implementations of one documented contract. They
differ in how they run handlers and in what happens after the grace period
(the spawning path cancels its tasks through a `watch` channel and drains the
response channel). **Effort** S once item 4's scripted reader exists.
**Seam** in-crate.

### 8. Heartbeat and liveness (after PR #46 lands)

Properties, in turmoil with Hegel drawing the parameters:

- **No false alarms**: with heartbeat interval h, liveness timeout t, link
  latency below t − h, and random idle gaps and handler durations, no call
  ever fails `Unresponsive`.
- **Detection**: after a partition at a random moment, every waiting call
  fails `Unresponsive` between t and t plus one latency after the last frame
  arrived. Later calls fail `ConnectionClosed`.
- **Pin the documented caveat**: silence is measured per batch, so a reply
  that takes longer than t to trickle in trips the timeout even while its
  bytes keep arriving. The property makes that choice visible. The PR's docs
  say to size t above "the time the largest reply takes to arrive".
- Add an `unresponsive` rule to the mux model: a source error of
  `Unresponsive` fails exactly the waiters at that moment with
  `Unresponsive`, and nothing else.

**Why.** The defaults are coupled (30 s = 3 × 10 s), and nothing checks
`h < t`. Timing bugs here show up only under particular latencies, which is
what a generator is good at. **Effort** M. **Seam** exists: turmoil,
`with_parts`, and paused tokio time for the `Liveness` source alone.

### 9. `#[rpc]` naming and expansion properties

- `variant_name` over identifiers from
  `gs::from_regex(r"(r#)?[A-Za-z_][A-Za-z0-9_]{0,12}")`, plus some non-ASCII
  ones: it never panics, and gives either an error or an identifier that
  parses. `collect_methods` reports a collision whenever two methods map to
  the same variant (`get_all` and `getAll`, or `a__b` and `a_b`).
- `expand_rpc` over random trait ASTs (method count, names, with or without
  an argument, each return shape, sync or async), checked structurally:
  `METHODS` lists the methods in declaration order, `method_index` and every
  `read_request` and `read_reply` arm agree on each index, and every
  infallible shape gets a `WrongReply` arm.

**Why.** Swapped indices or a mis-classified return shape would compile and
quietly break the wire contract. Random services that compile would need
trybuild and are not worth the cost: item 3's kitchen-sink service covers the
runtime side. **Effort** S for the first, M for the second. **Seam** none,
since the rpc-macros unit tests can call `expand_rpc`. Value is low to
medium.

### 10. Concurrent mux model on real threads

**Property.** A `#[hegel::concurrent_state_machine]` running calls, cancels
(dropping a call future), replies, going-away and driver drops from worker
threads against one `MultiplexedTransport`. Invariants: no waiter leaks
(`pending.len()` returns to 0), every call resolves exactly once, and the sink
is closed at most once and never sent to after closing.

**Why.** The existing model polls by hand on one thread, so it explores await
points but not real preemption. Value is moderate: one `Mutex` guards the
state, so most races are atomic anyway. Failures will be nondeterministic, so
run with `nondeterminism_strictness = warn`. **Effort** M. **Seam** in-crate,
reusing the model's sink and source.

### 11. Accept backoff schedule

**Property.** With paused tokio time and a scripted `AcceptOnce` error
sequence, check that:
- the sleeps follow 5 ms × 2^k, capped at 1 s;
- connection errors don't sleep;
- a fatal error is returned;
- the backoff starts over on each call.

It also pins one choice: a connection error between two resource errors does
not reset the backoff. **Why** this ranks low: turmoil already covers it,
including mutation checks. **Effort** S. **Seam** `AcceptOnce` exists.

### 12. Small ones

- Postcard: `decode(encode(v)) == v` over `DefaultGenerator` types, and
  appending bytes to any valid body gives `LeftOver`. Postcard itself is well
  tested, so the value is low.
- `Shutdown`: trigger is idempotent, clones share one trigger, and
  `triggered()` resolves exactly when it has been triggered, from any thread.
  This could be a five-minute concurrent state machine. Low value.

## Suggested order

1. Items 1 and 2, with their fixes: small, and each closes a confirmed defect.
2. Item 3, before the iceoryx2 and Aeron crates start, so they begin with a
   conformance suite.
3. Item 4, then 7 on its harness.
4. Items 5 and 6, then 8 once #46 merges.
