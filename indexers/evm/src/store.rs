//! Read-only Postgres access. The indexer NEVER writes here — it only cold-loads the watched
//! address set via a host-supplied query (so it works against any schema). Durable ownership of
//! those addresses belongs to the host app (Prisma).

use futures::TryStreamExt;
use sqlx::{PgPool, Row};

use crate::evm::{self, Addr20};

/// How many decoded addresses to hand the matcher per batch. Bounds the transient allocation and
/// the per-batch lock hold, so a multi-million-row cold-load streams in instead of materializing
/// the whole set at once.
const BATCH: usize = 10_000;

/// Stream the configured watched-address query and feed it to `sink` in batches of decoded 20-byte
/// addresses. Streams row-by-row (`fetch`, NOT `fetch_all`), and the matcher write lock is taken
/// once per batch rather than once for the whole load (so the follower can interleave). The
/// query's FIRST column must be a hex address (EIP-55 as stored; any letter case parses); further
/// columns are ignored, and undecodable values are counted + skipped. Returns `(rows_seen, invalid)`.
pub async fn stream_watched<F>(pg: &PgPool, query: &str, mut sink: F) -> anyhow::Result<(usize, usize)>
where
    F: FnMut(Vec<Addr20>),
{
    let mut rows = sqlx::query(query).fetch(pg);
    let mut batch: Vec<Addr20> = Vec::with_capacity(BATCH);
    let mut seen = 0usize;
    let mut invalid = 0usize;
    while let Some(row) = rows.try_next().await? {
        seen += 1;
        let Ok(addr) = row.try_get::<String, _>(0) else {
            invalid += 1; // first column isn't text
            continue;
        };
        match evm::parse_addr(&addr) {
            Some(a) => batch.push(a),
            None => invalid += 1,
        }
        if batch.len() >= BATCH {
            sink(std::mem::take(&mut batch));
            batch.reserve(BATCH);
        }
    }
    if !batch.is_empty() {
        sink(batch);
    }
    Ok((seen, invalid))
}

/// Run a tenant's service-wallet query (`TENANT_<id>_SERVICE_SQL`): column 1 the wallet type,
/// column 2 its address, both text. A NULL or non-text value (or a missing second column) comes
/// back as None, for the caller to count and skip. Service wallets are a handful per project, so
/// the rows are fetched whole.
pub async fn fetch_service(pg: &PgPool, query: &str) -> anyhow::Result<Vec<(Option<String>, Option<String>)>> {
    let rows = sqlx::query(query).fetch_all(pg).await?;
    Ok(rows
        .iter()
        .map(|r| (r.try_get::<Option<String>, _>(0).ok().flatten(), r.try_get::<Option<String>, _>(1).ok().flatten()))
        .collect())
}
