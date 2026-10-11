//! The hub wrapper (`hub/with-config.sh`) and the tenant list: for a chain no project uses the
//! panel writes `TENANT_IDS=` (empty), which the wrapper applies as `unset TENANT_IDS`. Either way
//! the indexer must boot with zero tenants (and follow, emitting nothing), never fail its config
//! and crash-loop. Runs the real wrapper against a fake panel, with busybox when the host has it
//! (as in the image), else the host's `sh` and `wget`; skipped when neither is available.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use axum::routing::get;
use axum::Router;
use tron_indexer::config::parse_tenants;

/// What the panel answers for an indexer whose chain has no enabled project: '' = unset.
const OVERLAY: &str = "# tron-indexer\n\
unset TENANT_IDS\n\
unset TENANT_0_NAME\n\
unset TENANT_0_DATABASE_URL\n\
unset TENANT_0_SQL\n\
export HUB_DEPOSITS_STREAM='hub:deposits'\n";

fn wrapper() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../hub/with-config.sh")
}

fn which(cmd: &str) -> Option<PathBuf> {
    std::env::var_os("PATH")?.to_str()?.split(':').map(|d| Path::new(d).join(cmd)).find(|p| p.is_file())
}

/// A PATH for the wrapper: busybox applets in a scratch dir (the image's setup), else the host's.
fn tool_path(scratch: &Path) -> Option<String> {
    if let Some(bb) = which("busybox") {
        std::fs::create_dir_all(scratch).ok()?;
        for applet in ["sh", "wget", "grep", "sleep", "rm", "mv", "cat", "env"] {
            let link = scratch.join(applet);
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(&bb, &link).ok()?;
        }
        return Some(scratch.display().to_string());
    }
    (which("sh").is_some() && which("wget").is_some()).then(|| std::env::var("PATH").unwrap())
}

/// Run `env` through the wrapper with `vars` as the compose env; the environment it got.
async fn env_through_wrapper(path: &str, scratch: &Path, vars: &[(&str, &str)]) -> HashMap<String, String> {
    let out = tokio::process::Command::new("sh")
        .arg(wrapper())
        .arg("env")
        .env_clear()
        .env("PATH", path)
        .env("TMPDIR", scratch)
        .envs(vars.iter().copied())
        .stdin(Stdio::null())
        .output()
        .await
        .expect("run the wrapper");
    assert!(out.status.success(), "wrapper failed: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_tenant_list_from_the_panel_boots_zero_tenants() {
    if !wrapper().is_file() {
        eprintln!("skipped: {} not found", wrapper().display());
        return;
    }
    let scratch = std::env::temp_dir().join(format!("tron-indexer-overlay-{}", std::process::id()));
    let Some(path) = tool_path(&scratch.join("bin")) else {
        eprintln!("skipped: neither busybox nor sh + wget on PATH");
        return;
    };

    let panel = Router::new().route("/internal/env/tron-indexer", get(|| async { OVERLAY }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, panel).await.unwrap() });

    // Through the panel: the compose env still lists a tenant, the overlay unsets it.
    let got = env_through_wrapper(
        &path,
        &scratch,
        &[
            ("HUB_COMPONENT", "tron-indexer"),
            ("HUB_PANEL_URL", &url),
            ("HUB_REQUIRE_PANEL", "1"),
            ("TENANT_IDS", "0"),
            ("TENANT_0_NAME", "zenith"),
            ("TENANT_0_DATABASE_URL", "postgresql://u:p@db/zenith"),
        ],
    )
    .await;
    assert_eq!(got.get("HUB_DEPOSITS_STREAM").map(String::as_str), Some("hub:deposits"), "overlay not applied: {got:?}");
    assert!(!got.contains_key("TENANT_IDS"), "'' must arrive as unset: {got:?}");
    let (tenants, _) = parse_tenants(&|k| got.get(k).cloned()).expect("zero tenants, not a config error");
    assert!(tenants.is_empty());

    // Without the panel (no HUB_COMPONENT): the compose env's own empty value reaches the indexer.
    let got = env_through_wrapper(&path, &scratch, &[("TENANT_IDS", "")]).await;
    assert_eq!(got.get("TENANT_IDS").map(String::as_str), Some(""));
    let (tenants, _) = parse_tenants(&|k| got.get(k).cloned()).expect("zero tenants, not a config error");
    assert!(tenants.is_empty());

    let _ = std::fs::remove_dir_all(&scratch);
}
