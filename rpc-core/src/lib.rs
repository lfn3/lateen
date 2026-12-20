//! The core of the [`rpc`](https://github.com/lfn3/rust-messaging) crate: its
//! traits, frames and in-process transports. Network and shared-memory
//! transports live in crates of their own, such as `rpc-tcp`. Depend on `rpc`
//! rather than on this crate; it re-exports everything here.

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
pub mod shutdown;
pub mod transport;

pub use call::Call;
pub use cancel::CancelOn;
pub use direct::{DirectBuilder, DirectTransport, WeakDirectTransport};
pub use dispatch::Dispatchers;
pub use error::{BoxError, CallError, TransportError};
pub use format::{Carry, CarryFrom, Direct, Encodes, Fixed, Flat, Format};
pub use frame::{CallId, WireResponse};
pub use hello::FormatId;
pub use memory::{InMemoryBuilder, InMemoryTransport};
pub use mux::MultiplexedTransport;
pub use shutdown::{InFlight, Shutdown};
pub use transport::{
    Body, CanFail, CannotFail, CarryError, CarryMethod, CarryReply, CarryReturns, EncodedTransport,
    ErrOf, Method, OkOf, Outcome, ReadRequest, Replied, Reply, ReplyTo, Response, Returns, RpcSink,
    RpcSource, ServiceDispatcher, ServiceRequest, Transport, WriteReply,
};

/// Owned boxed future, returned by [`ServiceDispatcher::dispatch`].
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
