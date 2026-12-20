//! The core of the [`rpc`](https://github.com/lfn3/rust-messaging) crate: its
//! traits, frames and in-process transports. Network and shared-memory
//! transports live in crates of their own, such as `rpc-tcp`. Depend on `rpc`
//! rather than on this crate; it re-exports everything here.

// Only `received` may use unsafe code; its module docs say why it is sound.
#![deny(unsafe_code)]

mod call;
pub mod codec;
pub mod direct;
pub mod dispatch;
pub mod error;
pub mod flat;
pub mod format;
pub mod frame;
mod local;
pub mod memory;
pub mod mux;
pub mod received;
pub mod reply;
pub mod shutdown;
pub mod transport;

pub use call::Call;
pub use direct::{DirectBuilder, DirectTransport, WeakDirectTransport};
pub use dispatch::Dispatchers;
pub use error::{BoxError, CallError, TransportError};
pub use format::{Carry, CarryFrom, Direct, Encodes, Fixed, Flat, Format};
pub use frame::{CallId, WireResponse};
pub use memory::{InMemoryBuilder, InMemoryTransport};
pub use mux::MultiplexedTransport;
pub use received::Received;
pub use reply::{EncodedReply, Holds, Method, OwnedReply};
pub use shutdown::Shutdown;
pub use transport::{
    Body, CarryError, CarryRequest, EncodedTransport, ReadRequest, Reply, Response, RpcSink,
    RpcSource, ServiceDispatcher, ServiceRequest, Transport,
};

/// Owned boxed future, returned by [`ServiceDispatcher::dispatch`].
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
