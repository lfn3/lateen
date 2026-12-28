//! The TCP transport and server of the [`lateen`](https://github.com/lfn3/lateen)
//! crate. Depend on `lateen` rather than on this crate; it re-exports everything
//! here behind its default `tcp` feature.

pub mod framing;
pub mod server;
pub mod tcp;

#[cfg(test)]
mod sink_contract;
#[cfg(test)]
mod test_format;
#[cfg(test)]
mod turmoil_tests;

pub use server::{Listener, Server, ServerHandle, ServingGuard};
pub use tcp::{TcpSink, TcpSource, TcpTransport, TcpTransportBuilder};
