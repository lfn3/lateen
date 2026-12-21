// Shared setup for the crate-level doc examples in src/lib.rs; see kv.rs.
// Keep in step with the `Health` example there.

#[lateen::rpc]
pub trait Health {
    async fn status(&self) -> Result<String, String>;
}

pub struct AlwaysOk;

impl Health for AlwaysOk {
    async fn status(&self) -> Result<String, String> {
        Ok("ok".into())
    }
}
