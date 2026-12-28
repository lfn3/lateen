//! The core of the [`lateen`](https://github.com/lfn3/lateen) crate: its
//! traits, frames and in-process transports. Network and shared-memory
//! transports live in crates of their own, such as `lateen-tcp`. Depend on `lateen`
//! rather than on this crate; it re-exports everything here.

// Only `received` may use unsafe code, and the test allocator in `peak`;
// `received`'s module docs say why it is sound.
#![deny(unsafe_code)]

mod call;
pub mod cancel;
pub mod codec;
pub mod direct;
pub mod dispatch;
pub mod error;
pub mod flat;
pub mod format;
pub mod frame;
pub mod hello;
mod local;
pub mod memory;
pub mod mux;
#[cfg(test)]
mod peak;
pub mod queue;
pub mod received;
pub mod reply;
pub mod shutdown;
pub mod transport;

pub use call::Call;
pub use cancel::CancelOn;
pub use direct::{DirectBuilder, DirectTransport, WeakDirectTransport};
pub use dispatch::Dispatchers;
pub use error::{BoxError, CallError, SourceError, TransportError};
pub use format::{Carry, CarryFrom, Direct, Encodes, Fixed, Flat, Format};
pub use frame::{CallId, WireResponse};
pub use hello::FormatId;
pub use memory::{InMemoryBuilder, InMemoryTransport};
pub use mux::MultiplexedTransport;
pub use received::Received;
pub use reply::{EncodedReply, Holds, Method, Owned, OwnedReply, OwnedResponse, ReadReply};
pub use shutdown::{InFlight, Shutdown, Shutdownable};
pub use transport::{
    Body, Calls, CarryError, CarryRequest, EncodedTransport, Flush, ReadRequest, ReadRequestError,
    Reply, Request, Response, RpcSink, RpcSource, ServiceDispatcher, ServiceRequest, Tell,
    Transport, TransportExt,
};

/// Owned boxed future, returned by [`ServiceDispatcher::dispatch`].
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
