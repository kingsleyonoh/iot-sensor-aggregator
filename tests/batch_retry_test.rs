//! Batch insert retry logic tests — retry once on transient failure,
//! drop batch after second failure.
//!
//! Uses `dev_pool()` to test against the local TimescaleDB instance.

mod common;

use sqlx::PgPool;
use uuid::Uuid;

use iot_sensor_aggregator::consumer::batch::{BatchBuffer, ValidatedReading};

/// Helper: create a valid reading for testing.
fn make_reading(tenant_id: Uuid, device_id: Uuid) -> ValidatedReading {
    ValidatedReading {
        time: time::OffsetDateTime::now_utc(),
        tenant_id,
        device_id,
        metric: "temperature".to_string(),
        value: 22.5,
        unit: "celsius".to_string(),
        quality: "good".to_string(),
    }
}

/// Helper: count readings in the DB for a specific tenant.
async fn count_readings(pool: &PgPool, tenant_id: Uuid) -> i64 {
    let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM readings WHERE tenant_id = $1")
        .bind(tenant_id)
        .fetch_one(pool)
        .await
        .expect("Failed to count readings");
    row.0
}

/// Helper: delete readings for a specific tenant.
async fn cleanup_readings(pool: &PgPool, tenant_id: Uuid) {
    sqlx::query("DELETE FROM readings WHERE tenant_id = $1")
        .bind(tenant_id)
        .execute(pool)
        .await
        .expect("Failed to delete test readings");
}

// ===================================================================
// Successful flush still works (retry path not triggered)
// ===================================================================

#[tokio::test]
async fn flush_succeeds_on_first_attempt_with_retry_logic() {
    let pool = common::dev_pool().await;
    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    let buffer = BatchBuffer::new(pool.clone(), 100, 60_000);

    buffer
        .push(make_reading(tenant_id, device_id))
        .await
        .unwrap();
    buffer
        .push(make_reading(tenant_id, device_id))
        .await
        .unwrap();

    let flushed = buffer.flush().await.unwrap();
    assert_eq!(flushed.len(), 2, "Flush should succeed on first attempt");

    let count = count_readings(&pool, tenant_id).await;
    assert_eq!(count, 2, "All readings should be in DB");

    cleanup_readings(&pool, tenant_id).await;
}

// ===================================================================
// Retry on transient failure: closed pool triggers retry path
// ===================================================================

#[tokio::test]
async fn flush_drops_batch_after_second_failure() {
    dotenvy::dotenv().ok();
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    // Create a dedicated pool that we'll close to simulate failure
    let pool = iot_sensor_aggregator::db::pool::connect(&url, Some(1)).await;

    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    let buffer = BatchBuffer::new(pool.clone(), 100, 60_000);

    buffer
        .push(make_reading(tenant_id, device_id))
        .await
        .unwrap();

    // Close the pool to simulate a persistent DB failure
    pool.close().await;

    // Flush should fail after retry — returns Err
    let result = buffer.flush().await;
    assert!(
        result.is_err(),
        "Flush should return Err after both attempts fail on a closed pool"
    );
}

// ===================================================================
// Buffer size flush also retries
// ===================================================================

#[tokio::test]
async fn push_triggered_flush_drops_on_persistent_failure() {
    dotenvy::dotenv().ok();
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    // Create a dedicated pool
    let pool = iot_sensor_aggregator::db::pool::connect(&url, Some(1)).await;

    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    // Batch size of 2 so the second push triggers flush
    let buffer = BatchBuffer::new(pool.clone(), 2, 60_000);

    buffer
        .push(make_reading(tenant_id, device_id))
        .await
        .unwrap();

    // Close pool before the flush-triggering push
    pool.close().await;

    // The second push triggers flush, which should fail after retry
    let result = buffer.push(make_reading(tenant_id, device_id)).await;
    assert!(
        result.is_err(),
        "Push-triggered flush should return Err after both attempts fail"
    );
}
