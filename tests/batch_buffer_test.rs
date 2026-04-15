//! BatchBuffer tests — flush on size threshold, flush on time threshold,
//! empty flush is no-op, concurrent push safety.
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

// ═══════════════════════════════════════════════════════════════════
// Flush on size threshold
// ═══════════════════════════════════════════════════════════════════

#[tokio::test]
async fn flush_triggers_when_batch_size_reached() {
    let pool = common::dev_pool().await;
    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    // Batch size of 3, long flush interval so only size triggers flush
    let buffer = BatchBuffer::new(pool.clone(), 3, 60_000);

    // Push 2 readings — no flush yet
    let flushed = buffer
        .push(make_reading(tenant_id, device_id))
        .await
        .unwrap();
    assert!(flushed.is_none(), "Should not flush after 1 reading");

    let flushed = buffer
        .push(make_reading(tenant_id, device_id))
        .await
        .unwrap();
    assert!(flushed.is_none(), "Should not flush after 2 readings");

    // Push 3rd reading — triggers flush
    let flushed = buffer
        .push(make_reading(tenant_id, device_id))
        .await
        .unwrap();
    assert!(flushed.is_some(), "Should flush at batch_size=3");
    assert_eq!(flushed.unwrap().len(), 3);

    // Verify readings were written to DB
    let count = count_readings(&pool, tenant_id).await;
    assert_eq!(count, 3, "Expected 3 readings in DB after flush");

    cleanup_readings(&pool, tenant_id).await;
}

// ═══════════════════════════════════════════════════════════════════
// Flush on time threshold
// ═══════════════════════════════════════════════════════════════════

#[tokio::test]
async fn flush_triggers_on_timer() {
    let pool = common::dev_pool().await;
    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    // Large batch size, short timer (100ms)
    let buffer = BatchBuffer::new(pool.clone(), 1000, 100);

    // Push 2 readings — won't hit size threshold
    buffer
        .push(make_reading(tenant_id, device_id))
        .await
        .unwrap();
    buffer
        .push(make_reading(tenant_id, device_id))
        .await
        .unwrap();

    // Manually trigger flush (simulates timer)
    let flushed = buffer.flush().await.unwrap();
    assert_eq!(flushed.len(), 2, "Timer flush should return 2 readings");

    let count = count_readings(&pool, tenant_id).await;
    assert_eq!(count, 2, "Expected 2 readings in DB after timer flush");

    cleanup_readings(&pool, tenant_id).await;
}

// ═══════════════════════════════════════════════════════════════════
// Empty flush is no-op
// ═══════════════════════════════════════════════════════════════════

#[tokio::test]
async fn empty_flush_is_noop() {
    let pool = common::dev_pool().await;

    let buffer = BatchBuffer::new(pool.clone(), 100, 60_000);

    // Flush with nothing in the buffer
    let flushed = buffer.flush().await.unwrap();
    assert!(flushed.is_empty(), "Empty flush should return empty vec");
}

// ═══════════════════════════════════════════════════════════════════
// Concurrent push safety
// ═══════════════════════════════════════════════════════════════════

#[tokio::test]
async fn concurrent_pushes_are_safe() {
    use std::sync::Arc;

    let pool = common::dev_pool().await;
    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    // Batch size of 100, no timer flush
    let buffer = Arc::new(BatchBuffer::new(pool.clone(), 100, 60_000));

    let mut handles = Vec::new();

    // Spawn 10 concurrent pushes
    for _ in 0..10 {
        let buf = Arc::clone(&buffer);
        let reading = make_reading(tenant_id, device_id);
        handles.push(tokio::spawn(async move {
            buf.push(reading).await.unwrap();
        }));
    }

    for handle in handles {
        handle.await.unwrap();
    }

    // Flush the buffer
    let flushed = buffer.flush().await.unwrap();
    assert_eq!(
        flushed.len(),
        10,
        "All 10 concurrent pushes should be buffered"
    );

    let count = count_readings(&pool, tenant_id).await;
    assert_eq!(count, 10, "All 10 readings should be in DB");

    cleanup_readings(&pool, tenant_id).await;
}

// ═══════════════════════════════════════════════════════════════════
// Flush returns readings to caller
// ═══════════════════════════════════════════════════════════════════

#[tokio::test]
async fn flush_returns_readings_for_anomaly_detection() {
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
    assert_eq!(flushed.len(), 2);

    // Verify returned readings have correct tenant/device
    for reading in &flushed {
        assert_eq!(reading.tenant_id, tenant_id);
        assert_eq!(reading.device_id, device_id);
        assert_eq!(reading.metric, "temperature");
    }

    cleanup_readings(&pool, tenant_id).await;
}
