//! The indexer's own runtime state in Redis/Dragonfly. Postgres stays read-only, so the follower
//! cursor (`evm:<chain>:cursor`, the last block whose deposits are all delivered) lives here. Run
//! Dragonfly with persistence so it survives restarts; otherwise the follower starts at the head
//! again (set EVM_START_BLOCK to cover a gap).

use futures::future::BoxFuture;
use redis::aio::ConnectionManager;

/// Where the cursor is kept. Redis in production; tests keep it in memory.
pub trait CursorStore: Send + Sync {
    fn load(&self) -> BoxFuture<'_, anyhow::Result<Option<u64>>>;
    fn save(&self, block: u64) -> BoxFuture<'_, anyhow::Result<()>>;
}

pub struct RedisCursor {
    redis: ConnectionManager,
    key: String,
}

impl RedisCursor {
    pub fn new(redis: ConnectionManager, key: String) -> Self {
        Self { redis, key }
    }
}

impl CursorStore for RedisCursor {
    fn load(&self) -> BoxFuture<'_, anyhow::Result<Option<u64>>> {
        Box::pin(async move {
            let mut con = self.redis.clone();
            let v: Option<u64> = redis::cmd("GET").arg(&self.key).query_async(&mut con).await?;
            Ok(v)
        })
    }

    fn save(&self, block: u64) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            let mut con = self.redis.clone();
            let _: () = redis::cmd("SET").arg(&self.key).arg(block).query_async(&mut con).await?;
            Ok(())
        })
    }
}
