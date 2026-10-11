//! Who may call the registry API (`X-Indexer-Token`).
//!
//! - `INDEXER_ADMIN_TOKEN`: full access, as before. Without it (the dev stack) loopback callers get
//!   full access, as before.
//! - A project token (`TENANT_<id>_TOKEN_SHA256` = lowercase hex sha256 of it): only `POST /watch`,
//!   `POST /watch/bulk`, `GET /watch/count` and `DELETE /watch/:address`, always on ITS tenant. A
//!   `?name=` / `?tenant=` naming another tenant is a 403, and so is every other route.
//!
//! The presented token is hashed once and compared in constant time with EVERY tenant hash (no
//! early exit on the first mismatch). The same module is copied in tron-, sol- and ton-indexer.

use std::net::IpAddr;

use sha2::{Digest, Sha256};
use subtle::{Choice, ConditionallySelectable, ConstantTimeEq};

/// sha256 of a project token.
pub type TokenHash = [u8; 32];

/// The header carrying the admin or a project token.
pub const HEADER: &str = "x-indexer-token";

/// Parse a `TENANT_<id>_TOKEN_SHA256` value: exactly 64 lowercase hex characters, else an error
/// that names `key` (the config fails closed).
pub fn parse_token_sha256(key: &str, value: &str) -> anyhow::Result<TokenHash> {
    anyhow::ensure!(
        value.len() == 64 && value.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "{key} must be the sha256 of the project token as 64 lowercase hex characters"
    );
    let mut out = [0u8; 32];
    for (i, pair) in value.as_bytes().chunks(2).enumerate() {
        let nib = |c: u8| if c.is_ascii_digit() { c - b'0' } else { c - b'a' + 10 };
        out[i] = (nib(pair[0]) << 4) | nib(pair[1]);
    }
    Ok(out)
}

pub fn sha256(token: &str) -> TokenHash {
    Sha256::digest(token.as_bytes()).into()
}

/// Two tenants with the same token hash could not be told apart: refuse the config.
pub fn check_unique_hashes(named: &[(&str, Option<TokenHash>)]) -> anyhow::Result<()> {
    for (i, (name, h)) in named.iter().enumerate() {
        let Some(h) = h else { continue };
        for (other, o) in &named[i + 1..] {
            anyhow::ensure!(o.as_ref() != Some(h), "tenants `{name}` and `{other}` have the same TOKEN_SHA256 (each project needs its own token)");
        }
    }
    Ok(())
}

/// The tenant whose hash is the sha256 of `presented`, compared in constant time against every
/// configured hash (`hashes[i]` = tenant index i; `None` = that tenant has no project token).
pub fn match_tenant(hashes: &[Option<TokenHash>], presented: &str) -> Option<usize> {
    if hashes.iter().all(Option::is_none) {
        return None;
    }
    let digest = sha256(presented);
    let mut found = Choice::from(0);
    let mut idx = 0u64;
    for (i, h) in hashes.iter().enumerate() {
        if let Some(h) = h {
            let eq = h.ct_eq(&digest);
            idx = u64::conditional_select(&idx, &(i as u64), eq);
            found |= eq;
        }
    }
    bool::from(found).then_some(idx as usize)
}

/// Constant-time string compare (a length mismatch returns early; the length is not secret).
pub fn ct_eq(a: &str, b: &str) -> bool {
    a.len() == b.len() && bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}

/// What a route is open to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// `POST /watch`, `POST /watch/bulk`, `GET /watch/count`, `DELETE /watch/:address`.
    Watch,
    /// Every other registry route (`/reload`, `/provider/resync`, …): admin only.
    Admin,
    /// Routes without auth (`/health`, `/status`): anyone, but a project token is refused.
    Open,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    /// The admin token, a loopback caller without an admin token configured, or an open route.
    Full,
    /// A project token: tenant index.
    Tenant(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deny {
    /// 401: no valid token.
    Unauthorized,
    /// 403: a project token outside its routes or its tenant.
    Forbidden,
}

/// The caller's access to `route`. `admin` = `INDEXER_ADMIN_TOKEN`, `hashes[i]` = tenant i's
/// project token hash. With no project token configured this is exactly the old rule (admin token,
/// else loopback only).
pub fn authorize(admin: Option<&str>, hashes: &[Option<TokenHash>], presented: Option<&str>, peer: IpAddr, route: Route) -> Result<Access, Deny> {
    if let (Some(t), Some(p)) = (admin, presented) {
        if ct_eq(p, t) {
            return Ok(Access::Full);
        }
    }
    if let Some(idx) = presented.and_then(|p| match_tenant(hashes, p)) {
        return match route {
            Route::Watch => Ok(Access::Tenant(idx)),
            Route::Admin | Route::Open => Err(Deny::Forbidden),
        };
    }
    match (route, admin) {
        (Route::Open, _) => Ok(Access::Full),
        (_, Some(_)) => Err(Deny::Unauthorized),
        (_, None) if peer.to_canonical().is_loopback() => Ok(Access::Full),
        (_, None) => Err(Deny::Unauthorized),
    }
}

/// The tenant a watch call acts on, given `?name=` / `?tenant=`: `Ok(None)` = resolve it as before
/// (full access), `Ok(Some(idx))` = the project's own tenant, `Err(Forbidden)` = it named another
/// tenant (or one that does not exist). `names[i]` = tenant i's name.
pub fn scope(access: Access, requested: Option<&str>, names: &[&str]) -> Result<Option<usize>, Deny> {
    match access {
        Access::Full => Ok(None),
        Access::Tenant(idx) => match requested {
            None => Ok(Some(idx)),
            Some(n) if names.get(idx).is_some_and(|own| own.eq_ignore_ascii_case(n)) => Ok(Some(idx)),
            Some(_) => Err(Deny::Forbidden),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ADMIN: &str = "admin-secret";

    fn h(token: &str) -> Option<TokenHash> {
        Some(sha256(token))
    }

    fn lan() -> IpAddr {
        "10.0.0.7".parse().unwrap()
    }

    fn lo() -> IpAddr {
        "127.0.0.1".parse().unwrap()
    }

    #[test]
    fn token_hashes_parse_as_64_lowercase_hex() {
        // sha256("abc")
        let hex = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        assert_eq!(parse_token_sha256("K", hex).unwrap(), sha256("abc"));
        for bad in [&hex[..63], &format!("{hex}0"), &hex.to_uppercase(), &hex.replace('a', "g"), "", &format!(" {}", &hex[1..])] {
            let e = parse_token_sha256("TENANT_3_TOKEN_SHA256", bad).unwrap_err().to_string();
            assert!(e.contains("TENANT_3_TOKEN_SHA256"), "{e}");
        }
    }

    #[test]
    fn duplicate_hashes_are_refused() {
        assert!(check_unique_hashes(&[("a", h("x")), ("b", None), ("c", h("y"))]).is_ok());
        assert!(check_unique_hashes(&[("a", None), ("b", None)]).is_ok());
        assert!(check_unique_hashes(&[("a", h("x")), ("b", h("x"))]).unwrap_err().to_string().contains("same TOKEN_SHA256"));
    }

    #[test]
    fn a_project_token_matches_its_tenant_only() {
        let hashes = [h("t0"), None, h("t2")];
        assert_eq!(match_tenant(&hashes, "t0"), Some(0));
        assert_eq!(match_tenant(&hashes, "t2"), Some(2));
        assert_eq!(match_tenant(&hashes, "t1"), None);
        assert_eq!(match_tenant(&hashes, ""), None);
        assert_eq!(match_tenant(&[None, None], "t0"), None);
        assert_eq!(match_tenant(&[], "t0"), None);
    }

    #[test]
    fn a_project_token_may_only_watch_on_its_own_tenant() {
        let hashes = [h("t0"), h("t1")];
        let names = ["zenith", "polaris"];
        let watch = |tok: &str| authorize(Some(ADMIN), &hashes, Some(tok), lan(), Route::Watch);
        // own tenant, with or without ?name= / ?tenant= (case-insensitive)
        assert_eq!(watch("t1"), Ok(Access::Tenant(1)));
        assert_eq!(scope(watch("t1").unwrap(), None, &names), Ok(Some(1)));
        assert_eq!(scope(watch("t1").unwrap(), Some("Polaris"), &names), Ok(Some(1)));
        // another tenant, or an unknown one → 403
        assert_eq!(scope(watch("t1").unwrap(), Some("zenith"), &names), Err(Deny::Forbidden));
        assert_eq!(scope(watch("t1").unwrap(), Some("nobody"), &names), Err(Deny::Forbidden));
        // every other route → 403, even the open ones
        assert_eq!(authorize(Some(ADMIN), &hashes, Some("t0"), lan(), Route::Admin), Err(Deny::Forbidden));
        assert_eq!(authorize(Some(ADMIN), &hashes, Some("t0"), lan(), Route::Open), Err(Deny::Forbidden));
        // without an admin token, from loopback, a project token is still only a project token
        assert_eq!(authorize(None, &hashes, Some("t0"), lo(), Route::Watch), Ok(Access::Tenant(0)));
        assert_eq!(authorize(None, &hashes, Some("t0"), lo(), Route::Admin), Err(Deny::Forbidden));
        // a wrong token is a 401 as before
        assert_eq!(watch("t9"), Err(Deny::Unauthorized));
        assert_eq!(authorize(Some(ADMIN), &hashes, None, lan(), Route::Watch), Err(Deny::Unauthorized));
    }

    #[test]
    fn the_admin_token_keeps_full_access() {
        let hashes = [h("t0"), h("t1")];
        for route in [Route::Watch, Route::Admin, Route::Open] {
            assert_eq!(authorize(Some(ADMIN), &hashes, Some(ADMIN), lan(), route), Ok(Access::Full));
        }
        // full access resolves ?name= as before (any tenant)
        assert_eq!(scope(Access::Full, Some("zenith"), &["zenith", "polaris"]), Ok(None));
        // the admin token wins even if a project token had the same value
        assert_eq!(authorize(Some("t0"), &hashes, Some("t0"), lan(), Route::Admin), Ok(Access::Full));
        // open routes stay open without a token
        assert_eq!(authorize(Some(ADMIN), &hashes, None, lan(), Route::Open), Ok(Access::Full));
        assert_eq!(authorize(Some(ADMIN), &hashes, Some("junk"), lan(), Route::Open), Ok(Access::Full));
    }

    #[test]
    fn without_project_tokens_the_old_rule_holds() {
        let none: [Option<TokenHash>; 2] = [None, None];
        for route in [Route::Watch, Route::Admin] {
            assert_eq!(authorize(Some(ADMIN), &none, Some(ADMIN), lan(), route), Ok(Access::Full));
            assert_eq!(authorize(Some(ADMIN), &none, Some("admin-secre"), lan(), route), Err(Deny::Unauthorized));
            assert_eq!(authorize(Some(ADMIN), &none, None, lo(), route), Err(Deny::Unauthorized));
            assert_eq!(authorize(None, &none, None, lo(), route), Ok(Access::Full));
            assert_eq!(authorize(None, &none, Some("anything"), "::ffff:127.0.0.1".parse().unwrap(), route), Ok(Access::Full));
            assert_eq!(authorize(None, &none, None, lan(), route), Err(Deny::Unauthorized));
        }
    }
}
