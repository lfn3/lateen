// Shared setup for the doc examples in src/guide/services.rs; see kv.rs.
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
