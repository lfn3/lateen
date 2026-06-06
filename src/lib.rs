pub mod error;
pub mod frame;
pub mod framing;
pub mod memory;
pub mod mux;
pub mod server;
pub mod tcp;
pub mod transport;

pub use error::{CallError, TransportError};
pub use frame::WireResponse;
pub use memory::{InMemoryBuilder, InMemoryTransport};
pub use mux::MultiplexedTransport;
pub use rpc_macros::rpc;
pub use server::Server;
pub use tcp::{TcpSink, TcpSource, TcpTransport};
pub use transport::{RpcSink, RpcSource, ServiceDispatcher, Transport};

/// Owned boxed future, used by [`ServiceDispatcher::dispatch`] to enable
/// object-safe async dispatch across multiple service types.
pub type BoxFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
