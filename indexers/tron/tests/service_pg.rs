//! Service wallets from SQL (`TENANT_<id>_SERVICE_SQL`) against a real (throwaway) Postgres.
//! Ignored by default. Run:
//! `docker run --rm -d -e POSTGRES_PASSWORD=t -p 127.0.0.1:15432:5432 postgres:16-alpine`
//! then `HUB_TEST_PG_URL=postgresql://postgres:t@127.0.0.1:15432/postgres cargo test --test service_pg -- --ignored`.
//! Everything it creates lives in a schema named after the run and is dropped at the end.

use sqlx::postgres::PgPoolOptions;
use tron_indexer::matcher::{Group, Matcher};
use tron_indexer::service;
use tron_indexer::tron;

const A: &str = "TXYZopYRdj2D9XRtbG411XZZ3kM5VkAeBf";
const B: &str = "TJRabPrwbZy45sbavfcjinPJC18kjpRTv8";
const C: &str = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t";

#[tokio::test]
#[ignore = "needs a throwaway Postgres at HUB_TEST_PG_URL"]
async fn service_wallets_load_from_the_projects_table_merge_only() {
    let url = std::env::var("HUB_TEST_PG_URL").expect("HUB_TEST_PG_URL");
    let pg = PgPoolOptions::new().max_connections(2).connect(&url).await.expect("connect");
    let schema = format!("svc{}", std::process::id());
    for q in [
        format!("CREATE SCHEMA {schema}"),
        // the projects' table: service_wallet(network, "type", address, ...)
        format!(r#"CREATE TABLE {schema}.service_wallet (network text, "type" text, address text, label text)"#),
        format!(
            r#"INSERT INTO {schema}.service_wallet VALUES
                ('tron', 'TREASURY', '{A}', 'main'), ('tron', 'hotwallet', '{B}', NULL),
                ('tron', 'gaswallet', '{C}', NULL), ('tron', 'cold', '{A}', NULL),
                ('tron', 'gaswallet', 'not-an-address', NULL), ('ethereum', 'treasury', '{B}', NULL)"#
        ),
    ] {
        sqlx::query(&q).execute(&pg).await.unwrap();
    }
    // the hub default, on this run's schema
    let query = format!(r#"SELECT "type", address FROM {schema}.service_wallet WHERE network='tron'"#);
    let m = Matcher::new(vec![]);

    let l = service::load(&pg, &query, &m, 0).await.unwrap();
    assert_eq!((l.rows, l.added, l.skipped_type, l.invalid, l.fresh.len()), (5, [0, 1, 1, 1], 1, 1, 3));
    assert_eq!(
        [Group::Deposits, Group::Treasury, Group::Hotwallet, Group::Gaswallet].map(|g| m.count_group(0, g)),
        [0, 1, 1, 1]
    );
    assert_eq!(m.owners(&tron::base58_to_h20(A).unwrap()), 0b1);

    // again, after a row was deleted: nothing new, nothing removed (merge-only)
    sqlx::query(&format!("DELETE FROM {schema}.service_wallet WHERE \"type\" = 'hotwallet'")).execute(&pg).await.unwrap();
    let l = service::load(&pg, &query, &m, 0).await.unwrap();
    assert_eq!((l.added, l.fresh.len()), ([0; 4], 0));
    assert_eq!(m.count_group(0, Group::Hotwallet), 1);

    // a failing query: an error for the caller to log, the groups untouched
    assert!(service::load(&pg, &format!("SELECT nope FROM {schema}.service_wallet"), &m, 0).await.is_err());
    assert_eq!(m.count_group(0, Group::Treasury) + m.count_group(0, Group::Hotwallet) + m.count_group(0, Group::Gaswallet), 3);

    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE")).execute(&pg).await.unwrap();
}
