//! The indexer's own runtime state in Redis/Dragonfly. Postgres stays read-only,
//! so the follower cursor lives here. Run Dragonfly with persistence so the cursor
//! survives restarts; otherwise the follower resumes near head (set TRON_START_BLOCK
//! to backfill a gap).

use redis::aio::ConnectionManager;

fn cursor_key(network: &str) -> String {
    format!("tron:cursor:{network}")
}

pub async fn load_cursor(redis: &ConnectionManager, network: &str) -> anyhow::Result<Option<u64>> {
    let mut con = redis.clone();
    let v: Option<u64> = redis::cmd("GET")
        .arg(cursor_key(network))
        .query_async(&mut con)
        .await?;
    Ok(v)
}

pub async fn save_cursor(redis: &ConnectionManager, network: &str, block: u64) -> anyhow::Result<()> {
    let mut con = redis.clone();
    let _: () = redis::cmd("SET")
        .arg(cursor_key(network))
        .arg(block)
        .query_async(&mut con)
        .await?;
    Ok(())
}
