//! The core of the [`rpc`](https://github.com/lfn3/rust-messaging) crate: its
//! traits, frames and transports. Depend on `rpc` rather than on this crate;
//! it re-exports everything here.

mod call;
pub mod codec;
pub mod direct;
pub mod dispatch;
pub mod error;
pub mod flat;
pub mod format;
pub mod frame;
pub mod framing;
pub mod memory;
pub mod mux;
pub mod server;
pub mod tcp;
pub mod transport;

pub use call::Call;
pub use direct::{DirectBuilder, DirectTransport};
pub use dispatch::Dispatchers;
pub use error::{BoxError, CallError, TransportError};
pub use format::{Carry, Direct, Encodes, Fixed, Flat, Format};
pub use frame::{CallId, WireResponse};
pub use memory::{InMemoryBuilder, InMemoryTransport};
pub use mux::MultiplexedTransport;
pub use server::{Listener, Server, Shutdown};
pub use tcp::{TcpSink, TcpSource, TcpTransport, TcpTransportBuilder};
pub use transport::{
    Body, CarryError, CarryRequest, EncodedTransport, Reply, Response, RpcSink, RpcSource,
    ServiceDispatcher, ServiceRequest, Transport,
};

/// Owned boxed future, returned by [`ServiceDispatcher::dispatch`].
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
