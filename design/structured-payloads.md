# Structured payloads and zero-copy transports

Status: agreed design. Stage 1 is done; stage 2 is under way (see Stages).
Written 2026-12-18.

## Goal

Pass structured data, not `Vec<u8>`, between client and server, so that:

- in-process actors can pass values without encoding them, including values
  that can't leave the process (channels, `Arc`s);
- shared-memory and network transports (iceoryx2, Aeron, TCP, later others
  such as Kafka) can carry messages with true zero-copy: senders write into
  buffers the transport lends them, and handlers read requests in place.

## Where bytes are built in today

The client API is already typed (`Transport::call<R>`, `ServiceDispatcher`).
Bytes appear where the core erases the message type:

- `ServiceRequest: Serialize + DeserializeOwned`, and `#[rpc]` derives serde
  on the request and response enums.
- `ErasedDispatcher::dispatch(&[u8])` and the public `Dispatchers`
  (`admit`/`answer` take `&[u8]`), shared by `Server` and
  `InMemoryTransport`.
- `EncodedTransport` takes `Vec<u8>` payloads; `Transport` is blanket
  implemented over it with postcard.
- `RequestFrame.payload` and `WireResponse::Ok` are `Vec<u8>`; `RpcSink` and
  `RpcSource` move whole owned frames; TCP frames are postcard-encoded.
- `CallError::Serialization` holds a `postcard::Error`.

## Decisions

### Two kinds of service

- `#[rpc]` is **portable**: it runs over every transport, in-process
  included. Its messages are data only.
- `#[rpc(local)]` runs **in-process only**. Handlers take arguments by value,
  and any `Send + 'static` type is allowed. The actor layer builds on this.

Both share the client, `Call`, admission and shutdown machinery; they differ
in the bounds on messages and in what handlers receive. Using a local service
with a cross-process transport is a compile error.

Neither form names a wire format. Nothing on a service or a message refers to
a transport or wire format (iceoryx2, Aeron, TCP, serde, Kafka). General
libraries such as zerocopy may appear on messages.

### The format is chosen per transport

```rust
let tcp   = TcpTransport::<Postcard>::connect(addr).await?;
let fast  = TcpTransport::<Flat>::connect(addr).await?;
let shm   = Iceoryx2Transport::<Fixed>::open("kv")?;
let local = DirectTransport::new();
```

The same service definition runs over all of them; the compiler checks that
its message types support the transport's format. A server supports exactly
one format, and its clients use the same one.

| Format | Messages | Notes |
|---|---|---|
| `Postcard` | serde types | Own crate, behind the `serde` feature. Always copies. |
| `Flat` | `#[derive(lateen::Flat)]` | Variable-length data, read in place. |
| `Fixed` | `#[derive(lateen::Fixed)]` | No variable data; size known at compile time. |
| Direct | anything `Send + 'static` | In-process only; moves values, no encoding. |

### Messages are plain Rust

```rust
#[derive(TryFromBytes, IntoBytes, Immutable, KnownLayout, lateen::Fixed)]
#[repr(C)]
pub struct Tick { pub instrument: u32, pub qty: u32, pub price: i64 }

#[derive(lateen::Flat)]
pub struct Order<'a> {
    pub id: u64,
    pub customer: &'a str,
    pub ticks: &'a [Tick],        // fixed-size elements: points into the buffer
    pub lines: &'a [Line<'a>],    // variable-size elements: built on receive
}

#[derive(lateen::Flat)]
pub struct Line<'a> { pub sku: &'a str, pub notes: Option<&'a str> }
```

- Every `Fixed` type is `Flat`. A `Fixed` type also derives zerocopy's
  `TryFromBytes`, `IntoBytes`, `Immutable` and `KnownLayout`, which check it
  (no padding, validated enum tags); users depend on zerocopy directly.
  `#[derive(lateen::Fixed)]` fails to compile if a field is variable-size,
  naming the field, or if the type has no `repr(C)` (or, for an enum, a
  primitive `repr`): zerocopy accepts some `repr(Rust)` types, whose layout
  two builds may disagree on. A transport using the `Fixed` format
  refuses non-fixed messages at compile time, so fixed can be required per
  message or per transport.
- A `Fixed` type's flat encoding is just its fixed block, the same bytes the
  `Fixed` format writes, so fixed and flat messages mix freely on a `Flat`
  server. The `Fixed` format exists only to require fixed messages.
- `Fixed` types read in place as `&T` and expose `const SIZE`, so a transport
  can check at compile time that a message fits (for example Aeron's `tryClaim`
  limit).
- Variable fields may be `&'a str`, `&'a [T]`, `Cow`, `String` or `Vec`, per
  field. Borrowed fields are zero-copy on receive. Plain borrows can't outlive
  the data they point at, so they suit requests; replies built at runtime,
  messages held before encoding (the outbox, batching), and values moved to
  other tasks need `Cow::Owned` or owned fields. Misuse is a lifetime error.
- No lateen container types (such as a lazy list) appear in message fields.

### Flat layout

- A struct is its fixed block, then its variable fields in declaration order,
  depth-first. Each is a `u32` length, padding to the element's alignment,
  then the data.
- A list of variable-size items is a count, then each item laid out the same
  way. Nesting is allowed, including `Option` and enums with data, but
  reading refuses values nested deeper than a limit (128 unless the format
  is given other `Limits`).
- Every receive buffer starts aligned (iceoryx2 payload alignment, Aeron's
  32-byte-aligned frames, an aligned TCP read buffer), so `&[u32]` and
  `&[Tick]` can be borrowed in place.
- Receiving walks the message once, checking every length, as it must before
  handing out references. Lists of variable-size items are built as views in
  scratch memory held with the buffer's guard; their size is known from the
  counts, and the scratch memory is pooled. Strings and fixed-size slices still
  point into the buffer. Messages without such lists need no scratch memory.
- Encoding measures the size, borrows a buffer of that size, and writes into it.
- Not SBE-compatible: no SBE header or schema IDs.

As built (`lateen_core::flat`):

- Lengths, counts and enum variant indexes are `u32`s, each padded to 4.
  An `Option` is a list of no items or one. Tuples are laid out as structs.
- A list of fixed-size items pads before its first item, so an empty one has
  no padding.
- A `Flat` type has at most one lifetime, which its borrowed fields share.
- A borrowed list of items that own data (`&'a [String]`) fails to compile:
  scratch memory never runs destructors. Such lists use `Vec<T>`.
- `usize` and `isize` are not `Fixed`: their size depends on the machine.
- `Fixed` is a safe trait over zerocopy's: reading and writing go through
  zerocopy's checked conversions, with no unsafe code in lateen. Generic `Fixed`
  types are fixed when their type parameters are.
- The traits are `lateen::flat::Flat` and `lateen::flat::Fixed`; `lateen::Flat` and
  `lateen::Fixed` are the formats and the derives.

### Frames carry one argument

Requests have a fixed-layout header (`id`, `service`, `method`); replies have a
status (`Ok`, `Err`, protocol error, shutting down). The body is a single
argument, `T` or `E`. So:

- the generated request and response enums are never encoded as a whole;
  `#[rpc]` derives nothing on messages, and the dispatcher reads the argument
  for the method in the header;
- `Result` needs no layout of its own;
- the typed enums remain for local services and the direct transport;
- TCP framing no longer depends on postcard.

### Core traits (sketch)

```rust
pub trait Format: 'static {
    /// A received message, possibly borrowed from the transport's buffer.
    type Incoming<'a>;
    /// Where an outgoing message is written: a Vec, a claimed or loaned buffer.
    type Outgoing<'a>;
    type Error: std::error::Error + Send + Sync + 'static;
}

pub trait Carry<F: Format>: Sized {
    fn write(self, out: F::Outgoing<'_>) -> Result<(), F::Error>;
    fn read(msg: F::Incoming<'_>) -> Result<Self, F::Error>;
}

pub trait Transport: Clone + Send + Sync + 'static {
    type Format: Format;
    // call / fire_and_forget bound on R: Carry<Self::Format> and
    // R::Response: Carry<Self::Format>; flush unchanged.
}
```

- `ServiceRequest` loses its serde bound; generated clients carry
  `where Arg: Carry<T::Format>` (likewise `T`, `E`).
- `EncodedTransport`, `Dispatchers`, `RpcSink` and `RpcSource` become generic
  over the format instead of `Vec<u8>` and `&[u8]`.
- `CallError::Serialization` becomes format-agnostic.
- Messages may be non-`'static`, so sending encodes before its future completes.

As built, for borrowed arguments:

- Reading takes a lifetime: formats implement `Encodes<'a, T>`, and types
  implement `CarryFrom<'a, F>`, reading from `F::Incoming<'a>`. `Carry<F>`
  remains, meaning `CarryFrom<'a, F>` for every `'a`: an owned type.
- `Format` gains `Scratch`, memory a read borrows besides the body (the flat
  formats' list views), and `incoming(&'a mut Body, &'a Scratch)`. `Direct`
  takes its value out of the body there.
- `CarryRequest<F>` keeps writing requests and both directions of replies;
  reading a request moved to `ReadRequest<'a, F>`. `ServiceDispatcher` has
  `type Request<'a>` and `dispatch<'a>`, so hand-written dispatchers borrow
  as generated ones do. Replies can borrow too (below).
- Core runs each request as one `'static` future that owns the body and
  scratch: it reads the request, admits it and runs it. `Dispatchers::admit`
  keeps its two steps by polling that future until it reports itself
  admitted. The dispatcher's futures are polled inside `catch_unwind`, so a
  panic in one, or in its destructor, can't abort the process.
- `#[rpc]` names an argument's borrowed lifetimes (`'_`, a bare `&T`, or one
  the method declares) `'__rpc`; if any argument borrows, the request enum
  is `XxxRequest<'__rpc>`. A local service's arguments can't borrow.
- A flat body that doesn't start 16-aligned is copied once into scratch
  memory that does. Allocator-aligned `Vec`s, as TCP framing and the
  in-memory transport produce, are read in place.
- The `Fixed` format reads copies: also reading `&'a T` would take a second
  blanket `Encodes` impl overlapping the first. `&'a Tick` reads in place with
  `Flat`.
- `Postcard` reads `T: Deserialize<'a>`, so fields serde borrows point into
  the body.
- `Direct` moves values, so it can't carry borrowed arguments; a service with
  one doesn't run over `DirectTransport`.

As built, for borrowed replies:

- A result borrows by the same rule as an argument, and is the same type on
  both sides: the handler returns `Order<'_>` borrowed from `&self` or the
  request, and the client reads `Order<'_>` borrowed from the reply. Its
  lifetimes are named `'__rpc_reply`, and if any result borrows, the
  response enum is `XxxResponse<'__rpc_reply>`. Errors are owned, and so are
  a local service's results.
- `ServiceRequest::Response<'r>` is a GAT, and
  `Reply<'a, R> = BoxFuture<'a, R::Response<'a>>`, so a handler's reply can
  borrow the handler and its request. `CarryRequest::read_reply<'r>` reads
  from `F::Incoming<'r>`. Its `where Self: 'r` makes `'r` early-bound, which
  impls must repeat to match it.
- A transport that encodes returns the reply still encoded: an
  `EncodedReply<F, H>`, with protocol errors and shutting-down already
  mapped to `CallError`. `H: Holds<F>` is what holds the reply's bytes. It
  is `Body<F>` for every transport so far, and a transport that lends its
  own buffers (an iceoryx2 sample, an Aeron claim) can name its loan
  instead. Each format implements `Holds` for its own body: a blanket impl
  over the `F::Body` projection would overlap every transport's own, to
  coherence. `EncodedReply::read` lets hand-written clients read the
  response enum borrowed from it. (`Transport::Held` and `Transport::Format`
  are gone; see "As built, for sending" below.)
- `#[rpc]` generates a marker type per method, in `xxx_methods`,
  implementing `Method` (its request, `Ok<'r>`, `Err`, and how to pick its
  result out of the response enum) and, for an owned result, `OwnedReply`.
  `Method::Request<'x>` is the request whose arguments borrow for `'x`, so a
  call that borrows its arguments reads its reply as its own request's.
  `Call<'a, T, M>` names it, the arguments borrowing for as long as the
  client. Awaiting a `Call` needs `M: OwnedReply` and copies the result out
  as before. `call.in_place().await` returns a `Received<M, H>` for any
  method, `H` being whatever reply the transport returned.
- `Received` is self-referential: it holds the reply (for an
  `EncodedReply`, its body and scratch) on the heap, through a raw pointer rather than a `Box` so moving the guard
  doesn't reassert uniqueness over what the view borrows, and the view
  read from them with its lifetime erased to `'static`. `get` lends the view
  for the borrow of the guard, through the marker's `shorten`, generated as
  `{ ok }`, which compiles only if the result type is covariant. It is
  lateen-core's only unsafe code outside its tests, about six small sites with the soundness
  argument in the module docs, and its tests run under Miri, with both
  Stacked and Tree Borrows, in CI.
- A service error is read owned and returned by `in_place`, so `get` can't
  fail. Over `Direct` the guard holds the moved value.

As built, for sending:

- `Transport` is generic over the request it sends: `Transport<R>`, with a
  `Response` and an `Error` for each request type. A transport implements it
  for every request its format carries (`R: CarryRequest<F>`). A
  fire-and-forget request is `Transport<Tell<R>>`, and `flush` is its own
  trait, `Flush`. `EncodedTransport` keeps its format and reaches
  `Transport<R>` through blanket impls.
- A call's `Response` is its reply as the sender returns it, anything that
  implements `ReadReply<R>`, which lends `R`'s response. A transport that
  encodes returns an `EncodedReply`. A sender that moves values can return
  an `Owned<V>`, the response itself, for a service whose results borrow
  nothing (`OwnedResponse`, which `#[rpc]` generates for such a service), so
  nothing is encoded or boxed. A sender can also return a reply of its own,
  such as one that keeps shared data alive and lends a result borrowed from
  it. `Received` holds any of them.
- Generated clients bound on `Calls<XxxRequest>`, which stands for
  `Transport<R>` with a reply that reads as `R`'s, `Transport<Tell<R>>` and
  `Flush`, rather than on what the format carries. A service whose
  arguments borrow bounds on `for<'__rpc> Calls<XxxRequest<'__rpc>>`.
- So a sender for one service, such as an actor reference, implements
  `Transport<S>` for that service alone, and a client for another service
  does not compile (A1 in the [roadmap](roadmap.md)).
- A wrapper is written once for every request, calls and tells alike:
  `impl<T: Transport<R>, R> Transport<R> for W<T>`, passing the reply
  through. One that changes replies maps `T::Response` with a trait of its
  own, implemented for the replies it changes and for a tell's `()`: a
  downstream crate can't write disjoint impls for `R` and `Tell<R>`. One
  that resends a body stays at the encoded layer, underneath.
- Generic code that names a format's body (`F: Format<Body = Vec<u8>>`) and
  calls through a client must also bound `Vec<u8>: Holds<F>`: the bound on
  `Format::Body` is lost once the body is named.

### Crate layout

- `lateen-core`: traits, frame headers, `Flat`, `Fixed`, the in-process
  transports. Depends on zerocopy; not on serde or postcard.
- `lateen-serde`: the `Postcard` format and its blanket `Carry` impl.
- `lateen-tcp`: the TCP transport and the server, which reads frames from any
  byte stream. Depends only on `lateen-core`.
- `lateen`: re-exports `lateen-core`, plus `lateen-serde` and `lateen-tcp` behind the
  default-on `serde` and `tcp` features. Users depend only on this; the
  macro generates `::lateen::…` paths.
- `lateen-iceoryx2`, `lateen-aeron`: depend only on `lateen-core`, as `lateen-tcp` does.

### What every transport supports

Messages: `Flat`, `Fixed` or serde, with a maximum size per service declared
up front.
Handlers: see the request in place, and may hold it across `.await`.
Operations: calls, fire-and-forget `Tell`s, `flush`, the going-away signal,
and lending a buffer to fill.
Guarantees: a call gets one reply or fails with `Transport`; fire-and-forget
may be lost; requests to one service on one connection are admitted in
order; peers can disappear mid-call.

| | Direct | Serialized in-mem | TCP | Aeron UDP | Aeron IPC | iceoryx2 |
|---|---|---|---|---|---|---|
| Local services | yes | no | no | no | no | no |
| Read in place | owned | copy | copy | yes | yes | yes |
| Zero-copy send | move | no | no | up to MTU | up to max payload | yes |
| Serde | yes | yes | yes | copy | copy | copy |

### Zero-copy in practice

- **Sending.** `client.get(&req)` copies once into the transport's buffer. A
  generated `client.get_in_place(|req| …)` fills a zeroed buffer directly.
- **Receiving.** The generated dispatcher holds the transport's guard in its
  own future and passes the handler the message borrowed from it, so the
  borrow lives across `.await`. Held guards count towards the server's
  admission limit, since each pins transport memory.
- **Client replies.** Awaiting a `Call` copies the reply out; `.in_place()`
  yields a `Received` guard instead, as the caller already chooses
  `fire_and_forget`. The guard holds whatever the transport holds the reply
  in, so a transport's loan lives as long as the guard.
- **Peer check.** When connecting, transports check only what can never be
  compatible: the format and endianness. Whether two versions of a message
  are compatible is for versioning (below), not a layout comparison. Each
  side sends a hello (`lateen_core::hello`): a magic value, the protocol
  version, the format's name and, for formats whose bytes depend on it, the
  byte order. `Flat` and `Fixed` share a name, since their bytes are the
  same: a server has one format, but a `Fixed` client may call a `Flat`
  server. The hello also carries the side's heartbeat interval and liveness
  timeout, and a connection where either side's timeout isn't longer than
  the other's interval is refused, since its quiet spells would be taken for
  a dead peer.

### iceoryx2

The transport carries byte-slice payloads with the payload alignment set to
the message's, so iceoryx2's `ZeroCopySend` never appears on user types. Its
queues must be configured to block, not overwrite, or calls can be lost.

### Aeron

Requests from one publisher (one image) are handled in order, each read in
place: the subscriber position stays at a request until its handler
completes. This is what Aeron supports; it removed image controlled peek and
setting the position in 1.53.0.

- One thread owns the subscription and its images and polls each image with a
  controlled poll. Each request's handler starts with the request borrowed
  and is polled once; if it finishes, the poll continues.
- Otherwise the poll aborts at that request, which leaves the position at its
  start, and that image is not polled again until the handler completes. The
  next poll delivers the same request first and continues past it.
- A slow handler back-pressures its own publisher; other images carry on. At
  most one guard is held per image, so a client that pipelines calls on one
  connection has them handled one at a time.
- Messages longer than one frame (the publication's maximum payload length)
  arrive in fragments and are reassembled, which copies.
- A guard holds its image retained, which keeps the log buffer mapped after
  the publisher goes away. Guards must end before the Aeron client closes.
- Bindings: `rusteron-client`, over the C client; `rusteron-media-driver`
  embeds a media driver for tests.

## Later: versioning

Versioning will be handled at the server level, in a later design. It must
support backwards compatibility: a server keeps serving clients built against
older versions of its messages. A layout hash compared when connecting can't
do that, since any change to a message would refuse every older peer.

Until then, the formats must not rule it out. Options to keep open:

- `Flat` could record each struct's fixed-block length, so new fields can be
  appended and an older reader skips them to find the variable data.
- A `Fixed` message that only gains fields at the end keeps its earlier fields
  at the same offsets (`repr(C)`), so an older reader can read the prefix as
  `&T` if the size check accepts a longer message.

## Later: release a handler's outgoing messages when it completes

Not in scope yet, but the design keeps room for it: several async handlers run
concurrently, and each one's downstream messages are released only once it
completes.

- An `Outbox<T>` wrapper queues fire-and-forget sends and passes calls
  straight through (a handler awaiting a reply can't wait for itself). With
  `Transport<R>` it maps requests as `Probe` in `tests/received_test.rs` maps
  replies: one impl, for any `R`, whose tells queue and whose calls forward.
- It holds typed values and encodes them on release: holding an Aeron claim
  would stall the publication for everyone. Borrowed messages must be encoded
  when queued, or the outbox requires `'static` ones.
- Publishing outputs before advancing the input position means a message
  counts as consumed only once its outputs are out.

## Stages

1. **Structure.** Crate split; fixed-layout frame headers with the method
   index; `Format` and `Carry`; `Postcard`; `#[rpc]` and `#[rpc(local)]`.
   Existing tests and examples move to `TcpTransport::<Postcard>` and
   `InMemoryTransport::<Postcard>`. TCP and in-memory behave as today.
2. **Flat and Fixed.** Done: the derives and layout, the `Flat` and
   `Fixed` formats over TCP and in memory, the direct transport
   (`DirectTransport`, stage 2a in the [roadmap](roadmap.md)), borrowed
   arguments read in place by generated and hand-written handlers, borrowed
   replies read in place through `Received`, and the peer check over TCP, of
   format and byte order. Alignment and enum tag sizes are not checked, so
   flat messages still go only between peers of the same target
   architecture. To do: lent buffers.
3. **Transports.** iceoryx2, then Aeron.
4. **Later.** The per-handler outbox.

## Open questions

- Do handlers reach their clients through a context argument or a
  task-local? Needed for the outbox; decide before the handler signatures
  settle.
