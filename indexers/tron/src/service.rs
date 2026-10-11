//! Service wallets from SQL (`TENANT_<id>_SERVICE_SQL`). Without it a tenant's treasury / hotwallet
//! / gaswallet groups live only in memory, pushed by the project's payments through `POST /watch`,
//! and are missing after every restart until the next push. With it they are read from the
//! tenant's own DB at boot (right after the deposit cold-load) and on every reload (right after
//! the deposit query), merge-only, through the very path `/watch` uses for those groups
//! (`apply_watch`). A failure only logs a warning: the deposit load, the tenant's `loaded` state
//! and the gap recovery never depend on it.

use std::time::Duration;

use sqlx::PgPool;

use crate::matcher::{Group, Matcher};
use crate::store;
use crate::tron::Addr20;

/// How long one service-wallet query may take. It returns a handful of rows; a hung DB must not
/// hold up boot or the reload loop for long.
pub const QUERY_TIMEOUT: Duration = Duration::from_secs(15);

/// Query rows sorted into the `/watch` work list (`Group::ALL` order; deposits stays empty).
#[derive(Debug, PartialEq, Eq)]
pub struct Grouped {
    pub work: [(Group, Vec<String>); 4],
    /// Rows whose type is not treasury / hotwallet / gaswallet (any case), or NULL.
    pub skipped_type: u64,
    /// Rows with a NULL (or non-text) address.
    pub missing_address: u64,
}

/// Sort `(type, address)` rows into the service groups. The type is matched case-insensitively;
/// anything but treasury / hotwallet / gaswallet (deposits included) is skipped. Addresses are
/// passed on as they are: `apply_watch` decodes them and counts the invalid ones, as for `/watch`.
pub fn group_rows(rows: impl IntoIterator<Item = (Option<String>, Option<String>)>) -> Grouped {
    let mut g = Grouped {
        work: [
            (Group::Deposits, Vec::new()),
            (Group::Treasury, Vec::new()),
            (Group::Hotwallet, Vec::new()),
            (Group::Gaswallet, Vec::new()),
        ],
        skipped_type: 0,
        missing_address: 0,
    };
    for (kind, address) in rows {
        let group = kind.as_deref().and_then(Group::parse).filter(|g| *g != Group::Deposits);
        let Some(group) = group else {
            g.skipped_type += 1;
            continue;
        };
        let Some(address) = address else {
            g.missing_address += 1;
            continue;
        };
        let slot = Group::ALL.iter().position(|x| *x == group).expect("a group of Group::ALL");
        g.work[slot].1.push(address);
    }
    g
}

/// What one service load did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Loaded {
    pub rows: usize,
    /// Newly watched per group (`Group::ALL` order).
    pub added: [u64; 4],
    pub skipped_type: u64,
    /// NULL or undecodable addresses.
    pub invalid: u64,
    /// The addresses this load newly watched (what `/watch` would backfill).
    pub fresh: Vec<Addr20>,
}

/// Run `query` against the tenant's DB (bounded by `QUERY_TIMEOUT`) and merge its rows into
/// tenant `idx`'s service groups through `apply_watch`. Nothing is removed. `Err` when the query
/// failed or timed out; the matcher is then untouched.
pub async fn load(pg: &PgPool, query: &str, matcher: &Matcher, idx: usize) -> anyhow::Result<Loaded> {
    let rows = tokio::time::timeout(QUERY_TIMEOUT, store::fetch_service_rows(pg, query))
        .await
        .map_err(|_| anyhow::anyhow!("timed out after {}s", QUERY_TIMEOUT.as_secs()))??;
    let n = rows.len();
    let g = group_rows(rows);
    let (added, _rejected, invalid, fresh) = crate::apply_watch(matcher, idx, &g.work);
    Ok(Loaded { rows: n, added, skipped_type: g.skipped_type, invalid: invalid + g.missing_address, fresh })
}

/// `load` for tenant `name`, logged: one line with the counts at boot, or on a reload that added or
/// skipped something; a warning when the query failed. Returns the freshly watched addresses
/// (none without a query, or when it failed).
pub async fn load_logged(
    name: &str,
    pg: &PgPool,
    query: Option<&str>,
    matcher: &Matcher,
    idx: usize,
    boot: bool,
) -> Vec<Addr20> {
    let Some(query) = query else {
        return Vec::new();
    };
    match load(pg, query, matcher, idx).await {
        Ok(l) => {
            let added: u64 = l.added.iter().sum();
            if boot || added > 0 || l.skipped_type > 0 || l.invalid > 0 {
                tracing::info!(
                    tenant = %name, rows = l.rows, added,
                    treasury = matcher.count_group(idx, Group::Treasury),
                    hotwallet = matcher.count_group(idx, Group::Hotwallet),
                    gaswallet = matcher.count_group(idx, Group::Gaswallet),
                    skipped_type = l.skipped_type, invalid = l.invalid,
                    "service wallets loaded (TENANT_<id>_SERVICE_SQL)"
                );
            }
            l.fresh
        }
        Err(e) => {
            tracing::warn!(
                tenant = %name,
                "service wallet query failed ({e:#}) — keeping the current service groups; deposits are unaffected"
            );
            Vec::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tron;

    fn row(kind: Option<&str>, address: Option<&str>) -> (Option<String>, Option<String>) {
        (kind.map(str::to_string), address.map(str::to_string))
    }

    // Valid mainnet addresses (base58check).
    const USDT: &str = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t";
    const A: &str = "TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf";
    const B: &str = "TJRabPrwbZy45sbavfcjinPJC18kjpRTv8";

    #[test]
    fn rows_are_grouped_by_type_case_insensitively_and_the_rest_is_counted() {
        let g = group_rows([
            row(Some("treasury"), Some(A)),
            row(Some("HotWallet"), Some(B)),
            row(Some("GASWALLET"), Some(USDT)),
            row(Some("gaswallet"), Some(A)),
            row(Some("deposits"), Some(A)), // the deposit query owns that group
            row(Some("cold"), Some(A)),
            row(None, Some(A)),
            row(Some("treasury"), None),
        ]);
        assert_eq!(g.work[0], (Group::Deposits, vec![]));
        assert_eq!(g.work[1], (Group::Treasury, vec![A.to_string()]));
        assert_eq!(g.work[2], (Group::Hotwallet, vec![B.to_string()]));
        assert_eq!(g.work[3], (Group::Gaswallet, vec![USDT.to_string(), A.to_string()]));
        assert_eq!((g.skipped_type, g.missing_address), (3, 1));
    }

    #[test]
    fn grouped_rows_merge_into_the_service_groups_like_a_watch_push() {
        let m = Matcher::new(vec![]);
        // payments pushed a hot wallet through /watch before
        let b = tron::base58_to_h20(B).unwrap();
        m.add_grouped(b, 0, Group::Hotwallet);

        let g = group_rows([row(Some("treasury"), Some(A)), row(Some("hotwallet"), Some(B)), row(Some("gaswallet"), Some("Tnope"))]);
        let (added, rejected, invalid, fresh) = crate::apply_watch(&m, 0, &g.work);
        assert_eq!((added, rejected, invalid), ([0, 1, 0, 0], [0; 4], 1));
        assert_eq!(fresh, vec![tron::base58_to_h20(A).unwrap()]);
        // what /watch/count reports, and the detection bit for the follower
        assert_eq!(m.count_group(0, Group::Treasury), 1);
        assert_eq!(m.count_group(0, Group::Hotwallet), 1);
        assert_eq!(m.count_group(0, Group::Deposits), 0);
        assert_eq!(m.owners(&tron::base58_to_h20(A).unwrap()), 0b1);

        // the same rows again: nothing new; an emptied table removes nothing (merge-only)
        let (added, _, _, fresh) = crate::apply_watch(&m, 0, &g.work);
        assert_eq!((added, fresh.len()), ([0; 4], 0));
        let (added, _, _, _) = crate::apply_watch(&m, 0, &group_rows([]).work);
        assert_eq!(added, [0; 4]);
        assert_eq!(m.count_group(0, Group::Treasury) + m.count_group(0, Group::Hotwallet), 2);

        // service wallets may be shared: another tenant's own copy is accepted, unlike a deposit
        let (added, rejected, _, _) = crate::apply_watch(&m, 1, &g.work);
        assert_eq!((added, rejected), ([0, 1, 1, 0], [0; 4]));
        assert_eq!(m.owners(&b), 0b11);
    }
}
