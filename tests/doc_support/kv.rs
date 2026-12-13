// Shared setup for the crate-level doc examples in src/lib.rs. Those examples
// pull this file in through a hidden `include!` line, so the README can show
// each step on its own while every example still compiles and runs.
//
// The key-value store itself is the one in examples/kv-store, so the docs and
// that example cannot drift apart. Only helpers the doc examples need live here.

include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/examples/kv-store/src/kv.rs"
));

/// An in-memory transport serving a fresh `MemoryKv`, for examples that need
/// to run a client without a network.
pub fn in_memory_transport() -> rpc::InMemoryTransport {
    rpc::InMemoryTransport::builder()
        .register(KvStoreDispatcher::new(MemoryKv::default()))
        .build()
}

pub fn in_memory_client() -> KvStoreClient<rpc::InMemoryTransport> {
    KvStoreClient::new(in_memory_transport())
}
