//! The tenants (projects) one ton-indexer serves — the tron-indexer model.
//!
//! Each tenant has its own read-only Postgres (its watched deposit addresses, cold-loaded with its
//! own SQL) and its own output stream on the indexer's Dragonfly. Every tenant's addresses live in
//! the one shared [`Registry`](crate::registry::Registry) under the tenant's owner bit (its
//! position in the list); tonapi (one webhook, one subscription set, one rate limiter, one backfill
//! budget) is shared, and a detected deposit is XADDed to the stream of every owner.
//!
//! Config (a `TON_`-prefixed key wins over the generic one, as for every key of this service):
//! - `TENANT_IDS=0,1,…` → for each id `TENANT_<id>_NAME` (required), `TENANT_<id>_DATABASE_URL`
//!   (required), `TENANT_<id>_SQL` (default [`DEFAULT_SQL`]), `TENANT_<id>_STREAM` (default
//!   `ton:deposits:<name>`), `TENANT_<id>_TOKEN_SHA256` (optional: the project token's sha256, 64
//!   lowercase hex; that token may only use this tenant's watch routes, see `auth.rs`),
//!   `TENANT_<id>_SERVICE_SQL` (optional: rows `(type, address)` merged into the service-wallet
//!   groups at every load, see [`sort_service_row`]; unset or empty = none).
//! - `TENANT_IDS` unset → the single-tenant setup this service always had: name
//!   `TENANT_0_NAME` (default `appzenith`), database `TENANT_0_DATABASE_URL` / `DATABASE_URL`,
//!   SQL `TON_TENANT_0_SQL`, service SQL `TON_TENANT_0_SERVICE_SQL`, stream `TON_TENANT_0_STREAM`
//!   (default `ton:deposits:appzenith`) — SQL, service SQL and stream prefixed-only, as before;
//!   `TENANT_0_TOKEN_SHA256` as in the multi-tenant setup. Without any database URL: zero tenants (boots,
//!   serves `/health`, emits nothing).
//!
//! Fail-closed: a degenerate `TENANT_IDS`, a missing required key, duplicate ids / names / streams,
//! more than [`MAX_TENANTS`].

use std::future::Future;
use std::sync::atomic::AtomicBool;

use sqlx::PgPool;

use crate::auth::{self, TokenHash};
use crate::registry::{bits, pack, Addr, Registry, MAX_TENANTS};
use crate::tonapi;

pub const DEFAULT_SQL: &str = "SELECT address FROM deposit_address WHERE network='ton' AND status='ACTIVE'";
const LEGACY_NAME: &str = "appzenith";
const LEGACY_STREAM: &str = "ton:deposits:appzenith";

#[derive(Clone, Debug, PartialEq)]
pub struct TenantCfg {
    pub id: u32,
    pub name: String,
    pub database_url: String,
    pub sql: String,
    /// The service-wallet SQL (`TENANT_<id>_SERVICE_SQL`); None = the groups come from `/watch` only.
    pub service_sql: Option<String>,
    pub stream: String,
    /// sha256 of the project token (`TENANT_<id>_TOKEN_SHA256`); None = no project token.
    pub token_sha256: Option<TokenHash>,
}

/// First non-empty value among `keys`.
fn first(get: &dyn Fn(&str) -> Option<String>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| get(k).filter(|v| !v.is_empty()))
}

/// The first non-empty of `keys` as a project token hash; fails (naming the key) on anything but
/// 64 lowercase hex characters.
fn token(get: &dyn Fn(&str) -> Option<String>, keys: &[&str]) -> anyhow::Result<Option<TokenHash>> {
    match keys.iter().find_map(|k| get(k).filter(|v| !v.is_empty()).map(|v| (k, v))) {
        None => Ok(None),
        Some((k, v)) => auth::parse_token_sha256(k, &v).map(Some),
    }
}

/// `TON_<key>` then `<key>`.
fn pref(get: &dyn Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    first(get, &[&format!("TON_{key}"), key])
}

/// Build the tenant list from `get` (the process env in production). Returns `(tenants,
/// default_tenant_id)`: `/watch` without `?name=` goes to id 0, or to the first listed tenant.
pub fn parse_tenants(get: &dyn Fn(&str) -> Option<String>) -> anyhow::Result<(Vec<TenantCfg>, u32)> {
    let raw_ids = pref(get, "TENANT_IDS");
    let Some(raw_ids) = raw_ids else {
        return legacy(get);
    };
    let mut ids: Vec<u32> = Vec::new();
    for part in raw_ids.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        ids.push(part.parse().map_err(|_| anyhow::anyhow!("TENANT_IDS entry `{part}` is not a number"))?);
    }
    // Present but listing nothing (`,`, spaces): the operator meant multi-tenant — fail closed.
    anyhow::ensure!(
        !ids.is_empty(),
        "TENANT_IDS is set but lists no valid tenant ids — fail-closed (unset it entirely for the single-tenant setup)"
    );
    anyhow::ensure!(ids.len() <= MAX_TENANTS, "too many tenants: {} (max {MAX_TENANTS} — owners are packed into a u64 bitmask)", ids.len());

    let mut tenants = Vec::with_capacity(ids.len());
    for id in &ids {
        let name = pref(get, &format!("TENANT_{id}_NAME")).ok_or_else(|| anyhow::anyhow!("TENANT_{id}_NAME is required (TENANT_IDS lists {id})"))?;
        let database_url = pref(get, &format!("TENANT_{id}_DATABASE_URL"))
            .ok_or_else(|| anyhow::anyhow!("TENANT_{id}_DATABASE_URL is required (TENANT_IDS lists {id})"))?;
        let sql = pref(get, &format!("TENANT_{id}_SQL")).unwrap_or_else(|| DEFAULT_SQL.to_string());
        let service_sql = pref(get, &format!("TENANT_{id}_SERVICE_SQL"));
        let stream = pref(get, &format!("TENANT_{id}_STREAM")).unwrap_or_else(|| format!("ton:deposits:{name}"));
        let token_sha256 = token(get, &[&format!("TON_TENANT_{id}_TOKEN_SHA256"), &format!("TENANT_{id}_TOKEN_SHA256")])?;
        tenants.push(TenantCfg { id: *id, name, database_url, sql, service_sql, stream, token_sha256 });
    }
    check_unique(&tenants)?;
    let default_id = if ids.contains(&0) {
        0
    } else {
        tracing::warn!("no tenant with id 0; /watch without ?name= will default to tenant `{}` (id {})", tenants[0].name, tenants[0].id);
        tenants[0].id
    };
    Ok((tenants, default_id))
}

/// `TENANT_IDS` unset: exactly the old single-tenant keys, or zero tenants without a database.
fn legacy(get: &dyn Fn(&str) -> Option<String>) -> anyhow::Result<(Vec<TenantCfg>, u32)> {
    let sql = first(get, &["TON_TENANT_0_SQL"]);
    let service_sql = first(get, &["TON_TENANT_0_SERVICE_SQL"]);
    let stream = first(get, &["TON_TENANT_0_STREAM"]);
    let Some(database_url) = first(get, &["TON_TENANT_0_DATABASE_URL", "TENANT_0_DATABASE_URL", "DATABASE_URL"]) else {
        anyhow::ensure!(
            sql.is_none() && service_sql.is_none() && stream.is_none(),
            "TON_TENANT_0_SQL / TON_TENANT_0_SERVICE_SQL / TON_TENANT_0_STREAM is set but no database url (TON_TENANT_0_DATABASE_URL / TENANT_0_DATABASE_URL / DATABASE_URL) — fail-closed"
        );
        return Ok((Vec::new(), 0));
    };
    let tenant = TenantCfg {
        id: 0,
        name: first(get, &["TON_TENANT_0_NAME", "TENANT_0_NAME"]).unwrap_or_else(|| LEGACY_NAME.into()),
        database_url,
        sql: sql.unwrap_or_else(|| DEFAULT_SQL.into()),
        service_sql,
        stream: stream.unwrap_or_else(|| LEGACY_STREAM.into()),
        token_sha256: token(get, &["TON_TENANT_0_TOKEN_SHA256", "TENANT_0_TOKEN_SHA256"])?,
    };
    Ok((vec![tenant], 0))
}

/// Ids, names (case-insensitive: they key `?name=` routing) and streams (a shared stream would mix
/// two projects' deposits) must be unique.
fn check_unique(tenants: &[TenantCfg]) -> anyhow::Result<()> {
    for (i, t) in tenants.iter().enumerate() {
        for o in &tenants[i + 1..] {
            anyhow::ensure!(t.id != o.id, "duplicate tenant id {}", t.id);
            anyhow::ensure!(!t.name.eq_ignore_ascii_case(&o.name), "duplicate tenant name `{}` (names must be unique — they key /watch routing)", t.name);
            anyhow::ensure!(t.stream != o.stream, "tenants `{}` and `{}` resolve to the same stream `{}` (each tenant needs its own stream)", t.name, o.name, t.stream);
        }
    }
    let named: Vec<(&str, Option<TokenHash>)> = tenants.iter().map(|t| (t.name.as_str(), t.token_sha256)).collect();
    auth::check_unique_hashes(&named)
}

/// Keys of the repo-root `.env` that belong to the TRON indexer: the dev stack shares that file,
/// and its `TENANT_IDS` / `TENANT_<n>_SQL` / `TENANT_<n>_SERVICE_SQL` / `TENANT_<n>_STREAM` /
/// `TENANT_<n>_TOKEN_SHA256` describe TRON tenants. They are
/// not loaded from it (the `TON_`-prefixed forms are); the process env is not filtered.
pub fn tron_owned_key(key: &str) -> bool {
    if key == "TENANT_IDS" {
        return true;
    }
    let Some(rest) = key.strip_prefix("TENANT_") else { return false };
    let Some((id, field)) = rest.split_once('_') else { return false };
    !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()) && matches!(field, "SQL" | "SERVICE_SQL" | "STREAM" | "TOKEN_SHA256")
}

/// One tenant at run time. `idx` = position in `App.tenants` = its owner bit in the registry.
pub struct Tenant {
    pub id: u32,
    pub idx: usize,
    pub name: String,
    pub sql: String,
    /// `TENANT_<id>_SERVICE_SQL`, run after `sql` at every load; None = no service load.
    pub service_sql: Option<String>,
    pub stream: String,
    /// Lazy pool to the tenant's own read-only Postgres (a DB that is down never blocks boot).
    pub pg: PgPool,
    /// The tenant's SQL ran at least once. Its first load does not mark every address "recent"
    /// (that would flood the backfill's hot list); later loads mark the ones they add.
    pub loaded: AtomicBool,
}

/// Why a `?name=` did not resolve (both are a 400, like tron-indexer).
#[derive(Debug, PartialEq)]
pub enum ResolveError {
    NoTenants,
    Unknown(String),
}

impl ResolveError {
    pub fn message(&self) -> String {
        match self {
            Self::NoTenants => "no tenants configured — set TENANT_IDS + TENANT_<N>_* (or DATABASE_URL) and restart".into(),
            Self::Unknown(n) => format!("unknown tenant `{n}`"),
        }
    }
}

/// `?name=` (case-insensitive) → tenant index; absent → the default tenant.
pub fn resolve(names: &[&str], default_idx: usize, name: Option<&str>) -> Result<usize, ResolveError> {
    if names.is_empty() {
        return Err(ResolveError::NoTenants);
    }
    match name {
        None => Ok(default_idx),
        Some(n) => names.iter().position(|t| t.eq_ignore_ascii_case(n)).ok_or_else(|| ResolveError::Unknown(n.to_string())),
    }
}

/// XADD a deposit to the stream of every tenant in `mask` (bit k = tenant k, `n` tenants), in
/// tenant order. `xadd(k)` publishes to tenant k; the first failure is returned (the caller leaves
/// the deposit unmarked, so it is published again — to every owner, the consumers dedupe).
/// Returns (tenant index, stream id) per publish; an empty mask is an error (the address stopped
/// being watched between the check and the emit).
pub async fn emit_to_owners<F, Fut>(n: usize, mask: u64, mut xadd: F) -> anyhow::Result<Vec<(usize, String)>>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = anyhow::Result<String>>,
{
    let mut out = Vec::new();
    for k in bits(mask).filter(|k| *k < n) {
        out.push((k, xadd(k).await?));
    }
    anyhow::ensure!(!out.is_empty(), "the address has no owning tenant any more");
    Ok(out)
}

/// What one tenant's SQL load merged into the shared registry.
#[derive(Debug, Default)]
pub struct LoadStats {
    pub rows: usize,
    pub invalid: usize,
    /// Addresses no tenant watched before: their subscription flag is restored from Dragonfly.
    pub fresh: Vec<Addr>,
    /// Addresses another tenant already watched and this one now owns too (a collision).
    pub shared: Vec<Addr>,
}

/// Merge one SQL row (any TON form: `UQ…` / `EQ…` / raw) into the registry under tenant `idx`.
pub fn merge_row(registry: &Registry, idx: usize, row: Option<&str>, st: &mut LoadStats) {
    st.rows += 1;
    let Some(a) = row.and_then(tonapi::normalize).and_then(|raw| pack(&raw)) else {
        st.invalid += 1;
        return;
    };
    let l = registry.load(a, idx);
    if l.new_address {
        st.fresh.push(a);
    } else if l.newly_owned {
        st.shared.push(a);
    }
}

/// What one tenant's service SQL merged: rows read, rows skipped for their type or address, and
/// the valid addresses (raw) per group ([`Group::ALL`](crate::registry::Group::ALL) order), handed to the `/watch` code path.
#[derive(Debug, Default, PartialEq)]
pub struct ServiceRows {
    pub rows: usize,
    pub bad_type: usize,
    pub invalid: usize,
    pub groups: [Vec<String>; 3],
}

/// Sort one service SQL row `(type, address)`: type `treasury` / `hotwallet` / `gaswallet`
/// (case-insensitive, surrounding spaces ignored) and any TON address form. Another type, a NULL
/// or an undecodable address is counted and skipped.
pub fn sort_service_row(kind: Option<&str>, addr: Option<&str>, out: &mut ServiceRows) {
    out.rows += 1;
    // the index in `Group::ALL` (= `ServiceRows::groups`)
    let gi = match kind.map(|k| k.trim().to_ascii_lowercase()).as_deref() {
        Some("treasury") => 0,
        Some("hotwallet") => 1,
        Some("gaswallet") => 2,
        _ => {
            out.bad_type += 1;
            return;
        }
    };
    let Some(raw) = addr.and_then(tonapi::normalize).filter(|raw| pack(raw).is_some()) else {
        out.invalid += 1;
        return;
    };
    out.groups[gi].push(raw);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::HashMap;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |k| m.get(k).cloned()
    }

    #[test]
    fn multi_tenant_config() {
        let get = env(&[
            ("TENANT_IDS", "0, 1"),
            ("TENANT_0_NAME", "zenith"),
            ("TENANT_0_DATABASE_URL", "postgresql://a/zenith"),
            ("TENANT_1_NAME", "other"),
            ("TENANT_1_DATABASE_URL", "postgresql://b/other"),
            ("TENANT_1_SQL", "SELECT addr FROM wallets"),
            ("TENANT_1_STREAM", "ton:in:other"),
        ]);
        let (t, def) = parse_tenants(&get).unwrap();
        assert_eq!(def, 0);
        assert_eq!(
            t,
            vec![
                TenantCfg { id: 0, name: "zenith".into(), database_url: "postgresql://a/zenith".into(), sql: DEFAULT_SQL.into(), service_sql: None, stream: "ton:deposits:zenith".into(), token_sha256: None },
                TenantCfg { id: 1, name: "other".into(), database_url: "postgresql://b/other".into(), sql: "SELECT addr FROM wallets".into(), service_sql: None, stream: "ton:in:other".into(), token_sha256: None },
            ]
        );
        // the TON_ prefix wins, for the id list and for every per-tenant key
        let get = env(&[
            ("TENANT_IDS", "0"),
            ("TON_TENANT_IDS", "3,7"),
            ("TENANT_3_NAME", "a"),
            ("TON_TENANT_3_NAME", "b"),
            ("TENANT_3_DATABASE_URL", "pg3"),
            ("TON_TENANT_7_NAME", "c"),
            ("TON_TENANT_7_DATABASE_URL", "pg7"),
            ("TENANT_7_STREAM", "tron:deposits:c"),
            ("TON_TENANT_7_STREAM", "ton:deposits:c"),
        ]);
        let (t, def) = parse_tenants(&get).unwrap();
        assert_eq!(def, 3, "no id 0: the first listed tenant is the default");
        assert_eq!((t[0].name.as_str(), t[0].database_url.as_str()), ("b", "pg3"));
        assert_eq!(t[1].stream, "ton:deposits:c");
    }

    #[test]
    fn legacy_single_tenant_is_the_old_setup() {
        // today's production env: generic DATABASE_URL + TENANT_0_NAME, the stream prefixed
        let get = env(&[("DATABASE_URL", "pg"), ("TENANT_0_NAME", "zenith"), ("TON_TENANT_0_STREAM", "ton:deposits:zenith")]);
        let (t, def) = parse_tenants(&get).unwrap();
        assert_eq!(def, 0);
        assert_eq!(t, vec![TenantCfg { id: 0, name: "zenith".into(), database_url: "pg".into(), sql: DEFAULT_SQL.into(), service_sql: None, stream: "ton:deposits:zenith".into(), token_sha256: None }]);
        // defaults: name appzenith, stream ton:deposits:appzenith; the generic TENANT_0_SQL/STREAM are TRON's
        let get = env(&[("TENANT_0_DATABASE_URL", "pg0"), ("DATABASE_URL", "pg"), ("TENANT_0_SQL", "tron sql"), ("TENANT_0_STREAM", "tron:deposits:x")]);
        let (t, _) = parse_tenants(&get).unwrap();
        assert_eq!(t, vec![TenantCfg { id: 0, name: "appzenith".into(), database_url: "pg0".into(), sql: DEFAULT_SQL.into(), service_sql: None, stream: "ton:deposits:appzenith".into(), token_sha256: None }]);
        let get = env(&[("TON_TENANT_0_DATABASE_URL", "pgt"), ("DATABASE_URL", "pg"), ("TON_TENANT_0_SQL", "SELECT 1"), ("TON_TENANT_0_NAME", "n")]);
        let (t, _) = parse_tenants(&get).unwrap();
        assert_eq!((t[0].database_url.as_str(), t[0].sql.as_str(), t[0].name.as_str()), ("pgt", "SELECT 1", "n"));
    }

    #[test]
    fn nothing_set_is_zero_tenants() {
        let (t, def) = parse_tenants(&env(&[])).unwrap();
        assert!(t.is_empty());
        assert_eq!(def, 0);
        // a name alone configures nothing either
        assert!(parse_tenants(&env(&[("TENANT_0_NAME", "zenith")])).unwrap().0.is_empty());
    }

    #[test]
    fn tenant_config_fails_closed() {
        let err = |pairs: &[(&str, &str)]| parse_tenants(&env(pairs)).unwrap_err().to_string();
        assert!(err(&[("TENANT_IDS", " , ")]).contains("lists no valid tenant ids"));
        assert!(err(&[("TENANT_IDS", "0,x")]).contains("not a number"));
        assert!(err(&[("TENANT_IDS", "0"), ("TENANT_0_DATABASE_URL", "pg")]).contains("TENANT_0_NAME is required"));
        assert!(err(&[("TENANT_IDS", "0"), ("TENANT_0_NAME", "a"), ("DATABASE_URL", "pg")]).contains("TENANT_0_DATABASE_URL is required"));
        let two = |extra: &[(&'static str, &'static str)]| {
            let mut v = vec![("TENANT_IDS", "0,1"), ("TENANT_0_NAME", "a"), ("TENANT_0_DATABASE_URL", "p"), ("TENANT_1_NAME", "b"), ("TENANT_1_DATABASE_URL", "q")];
            v.extend_from_slice(extra);
            parse_tenants(&env(&v)).map(|_| ()).map_err(|e| e.to_string())
        };
        assert!(two(&[]).is_ok());
        assert!(two(&[("TENANT_1_NAME", "A")]).unwrap_err().contains("duplicate tenant name"));
        assert!(two(&[("TENANT_1_STREAM", "ton:deposits:a")]).unwrap_err().contains("same stream"));
        assert!(err(&[("TENANT_IDS", "0,0"), ("TENANT_0_NAME", "a"), ("TENANT_0_DATABASE_URL", "p")]).contains("duplicate tenant id 0"));
        let many: Vec<String> = (0..65).map(|i| i.to_string()).collect();
        let many = many.join(",");
        assert!(parse_tenants(&env(&[("TENANT_IDS", &many)])).unwrap_err().to_string().contains("too many tenants"));
        // the single-tenant keys without a database
        assert!(err(&[("TON_TENANT_0_STREAM", "ton:deposits:x")]).contains("no database url"));
    }

    #[test]
    fn the_shared_root_env_keeps_its_tron_tenant_keys() {
        for k in ["TENANT_IDS", "TENANT_0_SQL", "TENANT_12_STREAM", "TENANT_3_TOKEN_SHA256", "TENANT_4_SERVICE_SQL"] {
            assert!(tron_owned_key(k), "{k}");
        }
        for k in ["TON_TENANT_IDS", "TENANT_0_NAME", "TENANT_0_DATABASE_URL", "TON_TENANT_0_SQL", "TENANT_X_SQL", "TENANT__SQL", "DATABASE_URL", "TON_TENANT_3_TOKEN_SHA256", "TON_TENANT_4_SERVICE_SQL"] {
            assert!(!tron_owned_key(k), "{k}");
        }
    }

    // sha256("abc") and sha256("")
    const H1: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    const H2: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    #[test]
    fn project_token_hashes() {
        let two = |extra: &[(&'static str, &'static str)]| {
            let mut v = vec![("TENANT_IDS", "0,1"), ("TENANT_0_NAME", "a"), ("TENANT_0_DATABASE_URL", "p"), ("TENANT_1_NAME", "b"), ("TENANT_1_DATABASE_URL", "q")];
            v.extend_from_slice(extra);
            parse_tenants(&env(&v))
        };
        // valid, per tenant, optional
        let (t, _) = two(&[("TENANT_1_TOKEN_SHA256", H1)]).unwrap();
        assert_eq!((t[0].token_sha256, t[1].token_sha256), (None, Some(auth::sha256("abc"))));
        // the TON_ form wins; an empty TON_ value falls back to the generic one
        let (t, _) = two(&[("TENANT_0_TOKEN_SHA256", H1), ("TON_TENANT_0_TOKEN_SHA256", H2)]).unwrap();
        assert_eq!(t[0].token_sha256, Some(auth::sha256("")));
        let (t, _) = two(&[("TENANT_0_TOKEN_SHA256", H1), ("TON_TENANT_0_TOKEN_SHA256", "")]).unwrap();
        assert_eq!(t[0].token_sha256, Some(auth::sha256("abc")));
        // invalid hex fails the config, naming the key it came from
        let e = two(&[("TENANT_1_TOKEN_SHA256", "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD")]).unwrap_err().to_string();
        assert!(e.contains("TENANT_1_TOKEN_SHA256"), "{e}");
        let e = two(&[("TENANT_1_TOKEN_SHA256", H1), ("TON_TENANT_1_TOKEN_SHA256", &H1[1..])]).unwrap_err().to_string();
        assert!(e.contains("TON_TENANT_1_TOKEN_SHA256"), "{e}");
        // two tenants with one token
        assert!(two(&[("TENANT_0_TOKEN_SHA256", H1), ("TON_TENANT_1_TOKEN_SHA256", H1)]).unwrap_err().to_string().contains("same TOKEN_SHA256"));
        // the single-tenant setup reads TENANT_0_TOKEN_SHA256 (TON_ first) too
        let (t, _) = parse_tenants(&env(&[("DATABASE_URL", "pg"), ("TENANT_0_TOKEN_SHA256", H1)])).unwrap();
        assert_eq!(t[0].token_sha256, Some(auth::sha256("abc")));
        let (t, _) = parse_tenants(&env(&[("DATABASE_URL", "pg"), ("TENANT_0_TOKEN_SHA256", H1), ("TON_TENANT_0_TOKEN_SHA256", H2)])).unwrap();
        assert_eq!(t[0].token_sha256, Some(auth::sha256("")));
        assert!(parse_tenants(&env(&[("DATABASE_URL", "pg"), ("TENANT_0_TOKEN_SHA256", "nope")])).unwrap_err().to_string().contains("TENANT_0_TOKEN_SHA256"));
    }

    #[test]
    fn name_routing() {
        let names = ["zenith", "other"];
        assert_eq!(resolve(&names, 0, None), Ok(0));
        assert_eq!(resolve(&names, 1, None), Ok(1));
        assert_eq!(resolve(&names, 0, Some("OTHER")), Ok(1));
        assert_eq!(resolve(&names, 0, Some("nope")), Err(ResolveError::Unknown("nope".into())));
        assert_eq!(resolve(&[], 0, None), Err(ResolveError::NoTenants));
    }

    #[tokio::test]
    async fn a_deposit_goes_to_every_owner() {
        let streams = ["ton:deposits:a", "ton:deposits:b", "ton:deposits:c"];
        let sent = RefCell::new(Vec::new());
        let xadd = |k: usize| {
            sent.borrow_mut().push(streams[k]);
            std::future::ready(Ok::<_, anyhow::Error>(format!("{k}-0")))
        };
        let out = emit_to_owners(3, 0b101, xadd).await.unwrap();
        assert_eq!(out, vec![(0, "0-0".to_string()), (2, "2-0".to_string())]);
        assert_eq!(*sent.borrow(), vec!["ton:deposits:a", "ton:deposits:c"]);
        // one owner: one stream
        sent.borrow_mut().clear();
        emit_to_owners(3, 0b010, |k| {
            sent.borrow_mut().push(streams[k]);
            std::future::ready(Ok::<_, anyhow::Error>(String::new()))
        })
        .await
        .unwrap();
        assert_eq!(*sent.borrow(), vec!["ton:deposits:b"]);
        // a failure stops and is returned (the deposit stays unmarked and is published again)
        let r = emit_to_owners(3, 0b111, |k| std::future::ready(if k == 1 { Err(anyhow::anyhow!("XADD failed")) } else { Ok(String::new()) })).await;
        assert!(r.is_err());
        // nobody owns it any more
        assert!(emit_to_owners(3, 0, |_| std::future::ready(Ok::<_, anyhow::Error>(String::new()))).await.is_err());
        assert!(emit_to_owners(1, 0b10, |_| std::future::ready(Ok::<_, anyhow::Error>(String::new()))).await.is_err());
    }

    fn raw(i: u8) -> String {
        format!("0:{}", hex::encode([i; 32]))
    }

    #[test]
    fn each_tenant_sql_loads_into_the_shared_registry() {
        let reg = Registry::default();
        // tenant 0's rows (friendly and raw forms both normalize)
        let friendly = tonapi::to_friendly(&raw(1), false).unwrap();
        let rows0 = [Some(friendly.as_str()), Some(&*raw(2)), None, Some("not an address")];
        let mut st0 = LoadStats::default();
        for r in rows0 {
            merge_row(&reg, 0, r, &mut st0);
        }
        assert_eq!((st0.rows, st0.invalid, st0.fresh.len(), st0.shared.len()), (4, 2, 2, 0));
        // tenant 1's rows: one of its own, one that overlaps tenant 0 (a collision, shared)
        let mut st1 = LoadStats::default();
        for r in [raw(3), raw(2)] {
            merge_row(&reg, 1, Some(&r), &mut st1);
        }
        assert_eq!((st1.fresh.len(), st1.shared.len()), (1, 1));
        assert_eq!((reg.len(), reg.count(0), reg.count(1), reg.collisions()), (3, 2, 2, 1));
        assert_eq!(reg.owners_raw(&raw(1)), 0b01);
        assert_eq!(reg.owners_raw(&raw(2)), 0b11);
        assert_eq!(reg.owners_raw(&raw(3)), 0b10);
        // a reload merges only what is new
        let mut again = LoadStats::default();
        for r in [raw(3), raw(4)] {
            merge_row(&reg, 1, Some(&r), &mut again);
        }
        assert_eq!((again.fresh.len(), again.shared.len(), reg.count(1)), (1, 0, 3));
    }

    #[test]
    fn service_sql_is_optional_and_parsed_like_the_deposit_sql() {
        const Q: &str = "SELECT \"type\", address FROM service_wallet WHERE network='ton'";
        let two = |extra: &[(&'static str, &'static str)]| {
            let mut v = vec![("TENANT_IDS", "0,1"), ("TENANT_0_NAME", "a"), ("TENANT_0_DATABASE_URL", "p"), ("TENANT_1_NAME", "b"), ("TENANT_1_DATABASE_URL", "q")];
            v.extend_from_slice(extra);
            parse_tenants(&env(&v)).unwrap().0
        };
        // unset or empty: no service load (the groups come from /watch only)
        let t = two(&[("TENANT_1_SERVICE_SQL", "")]);
        assert_eq!((t[0].service_sql.as_deref(), t[1].service_sql.as_deref()), (None, None));
        // per tenant; the TON_ form wins; an empty TON_ value falls back to the generic one
        let t = two(&[("TENANT_1_SERVICE_SQL", Q)]);
        assert_eq!((t[0].service_sql.as_deref(), t[1].service_sql.as_deref()), (None, Some(Q)));
        let t = two(&[("TENANT_0_SERVICE_SQL", "tron"), ("TON_TENANT_0_SERVICE_SQL", Q)]);
        assert_eq!(t[0].service_sql.as_deref(), Some(Q));
        let t = two(&[("TENANT_0_SERVICE_SQL", Q), ("TON_TENANT_0_SERVICE_SQL", "")]);
        assert_eq!(t[0].service_sql.as_deref(), Some(Q));
        // single-tenant setup: prefixed-only, like TON_TENANT_0_SQL (the generic key is TRON's)
        let (t, _) = parse_tenants(&env(&[("DATABASE_URL", "pg"), ("TENANT_0_SERVICE_SQL", "tron")])).unwrap();
        assert_eq!(t[0].service_sql, None);
        let (t, _) = parse_tenants(&env(&[("DATABASE_URL", "pg"), ("TON_TENANT_0_SERVICE_SQL", Q)])).unwrap();
        assert_eq!(t[0].service_sql.as_deref(), Some(Q));
        assert!(parse_tenants(&env(&[("TON_TENANT_0_SERVICE_SQL", Q)])).unwrap_err().to_string().contains("no database url"));
    }

    #[test]
    fn service_rows_are_sorted_into_groups() {
        let friendly = tonapi::to_friendly(&raw(1), true).unwrap();
        let mut st = ServiceRows::default();
        for (kind, addr) in [
            (Some("treasury"), Some(friendly.as_str())),
            (Some(" HotWallet "), Some(&*raw(2))),
            (Some("GASWALLET"), Some(&*raw(3))),
            (Some("gaswallet"), Some(&*raw(4))),
            (Some("cold"), Some(&*raw(5))),
            (None, Some(&*raw(6))),
            (Some("treasury"), Some("not an address")),
            (Some("hotwallet"), None),
        ] {
            sort_service_row(kind, addr, &mut st);
        }
        assert_eq!((st.rows, st.bad_type, st.invalid), (8, 2, 2));
        assert_eq!(st.groups, [vec![raw(1)], vec![raw(2)], vec![raw(3), raw(4)]]);
    }
}
