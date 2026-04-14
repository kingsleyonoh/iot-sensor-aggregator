mod common;

use iot_sensor_aggregator::db::pool;

/// Test: pool connects to real TimescaleDB via `connect()` and the
/// returned pool is usable for queries.
#[tokio::test]
async fn connect_creates_usable_pool() {
    dotenvy::dotenv().ok();
    let url =
        std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    let pool = pool::connect(&url, Some(5)).await;

    // The pool should be usable — run a simple query
    let row = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&pool)
        .await
        .expect("Pool should execute queries");

    assert_eq!(row, 1);
}

/// Test: `connect()` uses the default max_connections when None is passed.
#[tokio::test]
async fn connect_with_default_max_connections() {
    dotenvy::dotenv().ok();
    let url =
        std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    // Passing None uses the default (20)
    let pool = pool::connect(&url, None).await;

    let row = sqlx::query_scalar::<_, i32>("SELECT 42")
        .fetch_one(&pool)
        .await
        .expect("Pool should execute queries with default max connections");

    assert_eq!(row, 42);
}

/// Test: `health_check()` succeeds on a valid pool.
#[tokio::test]
async fn health_check_succeeds_on_valid_pool() {
    let pool = common::dev_pool().await;

    // Should not panic
    pool::health_check(&pool).await;
}

/// Test: `is_healthy()` returns true on a valid pool.
#[tokio::test]
async fn is_healthy_returns_true_on_valid_pool() {
    let pool = common::dev_pool().await;

    let healthy = pool::is_healthy(&pool).await;

    assert!(healthy, "is_healthy should return true for a live database");
}

/// Test: `is_healthy()` returns false when the pool is closed.
#[tokio::test]
async fn is_healthy_returns_false_when_pool_closed() {
    dotenvy::dotenv().ok();
    let url =
        std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    // Create a dedicated pool so closing it doesn't affect other tests
    let pool = pool::connect(&url, Some(1)).await;

    // Close the pool — all connections are terminated
    pool.close().await;

    let healthy = pool::is_healthy(&pool).await;

    assert!(
        !healthy,
        "is_healthy should return false after pool is closed"
    );
}
