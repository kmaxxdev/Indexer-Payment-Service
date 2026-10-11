//! Read-only Postgres access. The indexer NEVER writes here — it only cold-loads
//! the watched address set via a host-supplied query (so it works against any
//! schema). Durable ownership of those addresses belongs to the host app (Prisma).

use futures::TryStreamExt;
use sqlx::{PgPool, Row};

use crate::tron::{self, Addr20};

/// How many decoded addresses to hand the matcher per batch. Bounds the transient
/// allocation and the per-batch lock hold, so a 10M-row cold-load streams in instead of
/// materializing the whole set at once.
const BATCH: usize = 10_000;

/// Stream the configured watched-address query and feed it to `sink` in batches of decoded
/// 20-byte addresses. Streams row-by-row (`fetch`, NOT `fetch_all`), so a multi-million-row
/// cold-load never buffers the whole result set client-side, and the matcher write lock is
/// taken once per batch rather than once for the entire load (so the follower can interleave).
/// The query's FIRST column must be a base58 TRON address (`T...`); any further columns are
/// ignored, and undecodable values are counted + skipped. Returns `(rows_seen, invalid)`.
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
        match tron::base58_to_h20(&addr) {
            Some(h20) => batch.push(h20),
            None => invalid += 1, // not a valid base58check TRON address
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

/// Run a tenant's service-wallet query (`TENANT_<id>_SERVICE_SQL`): column 1 = the wallet type,
/// column 2 = its base58 address, any further columns ignored. Returns `(type, address)` per row,
/// None where a value is NULL or not text (the caller counts those as skipped). Service wallets
/// are a handful of rows per project, so they are collected rather than streamed in batches.
pub async fn fetch_service_rows(pg: &PgPool, query: &str) -> anyhow::Result<Vec<(Option<String>, Option<String>)>> {
    let mut rows = sqlx::query(query).fetch(pg);
    let mut out = Vec::new();
    while let Some(row) = rows.try_next().await? {
        out.push((
            row.try_get::<Option<String>, _>(0).ok().flatten(),
            row.try_get::<Option<String>, _>(1).ok().flatten(),
        ));
    }
    Ok(out)
}
