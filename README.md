# lateen

<!-- Generated from the crate docs in src/lib.rs by tests/readme.rs: edit them there. -->
<!-- generated from src/lib.rs: start -->

A small, typed RPC library for async Rust. You describe a service as a trait,
put `#[rpc]` on it, and get a client and a server-side dispatcher generated for
you. Calls run over TCP, between tasks of one process, or, for tests,
entirely in memory, with messages in the format each transport is given,
such as [postcard](https://docs.rs/postcard).

- **Define once:** one trait is the contract for both client and server.
- **Typed errors:** a method that can fail returns `Result<T, E>`, and your
  `E` reaches the caller intact. One that cannot fail returns plain `T`.
- **Concurrent by default:** many calls can be in flight on one TCP
  connection, and the server handles each request in its own task.
- **Easy to test:** `InMemoryTransport` runs the same client against your
  handler with no sockets.

**Status:** early development. The API, and the wire format with it, still
change without notice, and nothing is on crates.io yet. Try it out, but pin
a commit if you depend on it.

## Setup

The crate is not on crates.io yet, so depend on it from git. You also need
`serde` to derive `Serialize` and `Deserialize` for your messages, which the
`Postcard` format sends. The code `#[rpc]` generates refers to this crate as
`lateen`, so keep the dependency named `lateen`.

```toml
[dependencies]
lateen = { git = "https://github.com/lfn3/lateen" }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

`Postcard` comes from the `serde` feature, and `TcpTransport` and `Server`
from the `tcp` feature; both are on by default. The crate itself is split
into `lateen-core`, which has neither serde nor networking in it, `lateen-serde`
and `lateen-tcp`; `lateen` re-exports all three, so depend only on `lateen`.

Each method of a service is a type of its own, which says where the method
is sent, what it takes and what it returns. A client calls one method at a
time, and on the server each request carries a `ReplyTo` that answers it
with its own method's reply and no other, so client and server can't mix
up two methods' replies. `#[rpc]` generates the method types, with a client
and dispatcher around them. To write them by hand instead, see the
`ServiceRequest` docs.

For complete programs to copy from, see the
[`examples`](https://github.com/lfn3/lateen/tree/main/examples)
directory. Each example is a crate with its own `Cargo.toml`, listing only
the dependencies above:

- [`kv-store`](https://github.com/lfn3/lateen/tree/main/examples/kv-store):
  the key-value store below, served and called over TCP.
- [`hand-written`](https://github.com/lfn3/lateen/tree/main/examples/hand-written):
  a service whose messages, client and dispatcher are written by hand
  instead of with `#[rpc]`.
- [`clean-shutdown`](https://github.com/lfn3/lateen/tree/main/examples/clean-shutdown):
  a single-threaded server shut down gracefully, with a grace period for a
  call that runs too long.

To run one, use `cargo run -p example-kv-store` from a clone of this
repository.

## Defining a service

The examples below build a small key-value store. A service has three parts:

- **Message types** for its requests, replies and errors. With the
  `Postcard` format, anything that implements `Serialize` and `Deserialize`
  can be sent.
- **A trait** marked `#[rpc]`, with one `async fn` per method.
- **A handler:** your own type that implements the trait, which answers calls
  on the server.

Here is all of it, taken from the
[`kv-store`](https://github.com/lfn3/lateen/tree/main/examples/kv-store)
example. The examples after this one use these types without repeating them.

```rust
// The key-value store: its messages, the `#[rpc]` trait, and a handler for it.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::Mutex;

#[derive(Debug, Serialize, Deserialize)]
pub struct Put {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Get {
    pub key: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum KvError {
    NotFound(String),
}

// Not required by #[rpc], but it lets `?` turn a CallError<KvError> into a
// Box<dyn Error>, as the client examples do.
impl std::fmt::Display for KvError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KvError::NotFound(key) => write!(f, "no value for key {key:?}"),
        }
    }
}

impl std::error::Error for KvError {}

// The trait is the contract for both sides. `#[rpc]` also generates
// `KvStoreClient` and `KvStoreDispatcher` from it.
#[lateen::rpc]
pub trait KvStore {
    async fn put(&self, req: Put) -> Result<(), KvError>;
    async fn get(&self, req: Get) -> Result<String, KvError>;
    // A method can take no request, and one that cannot fail can return its
    // value directly.
    async fn count(&self) -> usize;
}

// The dispatcher shares one instance of the handler across all requests, so
// its state sits behind a Mutex.
#[derive(Default)]
pub struct MemoryKv {
    map: Mutex<HashMap<String, String>>,
}

impl KvStore for MemoryKv {
    async fn put(&self, req: Put) -> Result<(), KvError> {
        self.map.lock().await.insert(req.key, req.value);
        Ok(())
    }

    async fn get(&self, req: Get) -> Result<String, KvError> {
        self.map
            .lock()
            .await
            .get(&req.key)
            .cloned()
            .ok_or(KvError::NotFound(req.key))
    }

    async fn count(&self) -> usize {
        self.map.lock().await.len()
    }
}
```

`#[rpc]` keeps the trait and generates four more types and a module next
to it:

| Generated type | Used on | What it does |
| --- | --- | --- |
| `KvStore` (the trait itself) | server | Implement it to handle calls. |
| `KvStoreDispatcher<H>` | server | Routes incoming calls to your implementation `H`. |
| `KvStoreClient<T>` | client | Has one method per trait method, returning a `Call` to await, sent over transport `T`. |
| `kv_store_methods` | both | One type per method, such as `kv_store_methods::Put`, naming it in each `Call` and each `ReplyTo`. |
| `KvStoreRequest` | server | A call as the server reads it: one variant per method, holding its argument and the `ReplyTo` that answers it. |
| `KvStoreResponse` | server | The reply to a call, in the variant of the same name: the method's result or its error. |

The client and dispatcher are all most code needs. The two enums are what
the dispatcher handles; on the wire, each frame carries just one value, the
method's argument or its result, with the method's index in the frame's
header.

Handler futures must be `Send`, because the server runs them on a
multithreaded runtime. `MemoryKv` uses `tokio::sync::Mutex`, whose guard can
be held across an `.await`. A `std::sync::Mutex` works too, as long as its
guard is dropped before any `.await`.

## Calling it in memory

`InMemoryTransport` hands each call straight to the dispatcher. Nothing is
bound or spawned, but requests and responses still go through the format it
is given, here postcard, so tests that use it exercise the same encoding as
production. The same code works inside a `#[tokio::test]`.

```rust
use lateen::{InMemoryTransport, Postcard};

#[tokio::main]
async fn main() {
    let transport = InMemoryTransport::<Postcard>::builder()
        .register(KvStoreDispatcher::new(MemoryKv::default()))
        .build();
    let client = KvStoreClient::new(transport);

    client
        .put(Put { key: "colour".into(), value: "teal".into() })
        .await
        .unwrap();

    let value = client.get(Get { key: "colour".into() }).await.unwrap();
    assert_eq!(value, "teal");
    assert_eq!(client.count().await.unwrap(), 1);
}
```

## Running over TCP

On the server, register dispatchers with a `Server` and call `serve`. It
serves until it is dropped or shut down, or hits an accept error it can't
recover from. Implement `Listener` to handle accept errors differently.
A server uses one format, and its clients use the same one. Each side
checks this when a client connects: if the formats differ, or the byte
orders of `Flat` peers, `connect` fails with
`TransportError::Incompatible`, and the server closes the connection
without reading a request.

```rust
use lateen::{Postcard, Server};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    Server::<Postcard>::new()
        .register(KvStoreDispatcher::new(MemoryKv::default()))
        .serve("127.0.0.1:9000")
        .await
}
```

On the client, connect a `TcpTransport` and wrap it in the generated client.
The client code is the same as with `InMemoryTransport`; only the transport
changes.

```rust
use lateen::{Postcard, TcpTransport};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let transport = TcpTransport::<Postcard>::connect("127.0.0.1:9000").await?;
    let client = KvStoreClient::new(transport);

    client
        .put(Put { key: "colour".into(), value: "teal".into() })
        .await?;
    let value = client.get(Get { key: "colour".into() }).await?;
    println!("colour = {value}");

    Ok(())
}
```

To pick the transport at the call site, write your code against the
`Transport` trait, naming the format your messages use:

```rust
use lateen::{Postcard, Transport};

async fn copy_key<T: Transport<Format = Postcard>>(
    client: &KvStoreClient<T>,
    from: &str,
    to: &str,
) -> Result<(), lateen::CallError<KvError>> {
    let value = client.get(Get { key: from.into() }).await?;
    client.put(Put { key: to.into(), value }).await
}
```

## Guides

The rest of the crate is covered in guides, one page each:

- [Shutting down](docs/guide/shutdown.md): stopping a server, its clients
  and in-process transports without leaving any caller unsure whether its
  call ran.
- [Choosing where it runs](docs/guide/runtimes.md): serving and calling
  without spawning tasks, for example on one pinned thread.
- [Handling errors](docs/guide/errors.md): what each `CallError` means, and
  how each side notices a connection that has gone.
- [Concurrent and fire-and-forget calls](docs/guide/calls.md): many calls
  over one connection, and calls that want no reply.
- [Several services](docs/guide/services.md): hosting several services on
  one server, and services that run only in-process.
- [Wrapping a transport](docs/guide/transports.md): logging, retries, and
  carrying calls over channels other than TCP.
- [Formats](docs/guide/formats.md): `Postcard`, `Flat`, `Fixed` and
  `Direct`, and reading arguments and replies in place, without copying.
- [Rules for `#[rpc]` traits](docs/guide/traits.md): what a service trait
  may contain, and which changes to it break clients.

<!-- generated from src/lib.rs: end -->

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
cargo package --workspace --exclude 'example-*'
```

The section above is generated from the crate docs in `src/lib.rs`, including
the files they pull in with `include_str!`, and each page in `docs/guide` from
the module of the same name in `src/guide`. Their examples run as doctests.
After editing those docs, regenerate the markdown:

```sh
UPDATE_README=1 cargo test --test readme
```

Without `UPDATE_README`, that test fails whenever the two differ, so
`cargo test` catches markdown that has fallen behind. A new guide needs its
page created first, with a title and the `generated` markers.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or
  <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.
