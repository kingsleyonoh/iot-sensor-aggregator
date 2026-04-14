mod common;

use sqlx::Row;

/// Smoke test: connect to the local dev TimescaleDB and run SELECT 1.
/// This verifies Docker services are running and the DATABASE_URL is correct.
#[tokio::test]
async fn timescaledb_connectivity() {
    let pool = common::dev_pool().await;

    let row = sqlx::query("SELECT 1 AS result")
        .fetch_one(&pool)
        .await
        .expect("SELECT 1 should succeed");

    let result: i32 = row.get("result");
    assert_eq!(result, 1, "SELECT 1 should return 1");
}

/// Smoke test: verify TimescaleDB extension is available.
#[tokio::test]
async fn timescaledb_extension_available() {
    let pool = common::dev_pool().await;

    // TimescaleDB may not be installed as extension yet, but the
    // image should have it available. Try to create it.
    sqlx::query("CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE")
        .execute(&pool)
        .await
        .expect("TimescaleDB extension should be available");

    let row = sqlx::query(
        "SELECT extname FROM pg_extension WHERE extname = 'timescaledb'",
    )
    .fetch_one(&pool)
    .await
    .expect("TimescaleDB extension should be queryable");

    let ext_name: &str = row.get("extname");
    assert_eq!(ext_name, "timescaledb");
}
