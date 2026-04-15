//! Consumer integration tests — end-to-end ingestion via real NATS
//! and TimescaleDB. Publishes a sensor message, waits for the consumer
//! to process it, verifies the reading lands in the database.
//!
//! Requires local NATS and TimescaleDB to be running (docker-compose up).

mod common;

use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use uuid::Uuid;

use iot_sensor_aggregator::consumer::batch::BatchBuffer;
use iot_sensor_aggregator::consumer::nats::run_consumer;
use iot_sensor_aggregator::shared::notifications::NotificationEmitter;
use iot_sensor_aggregator::shared::tenant::TenantResolver;
use iot_sensor_aggregator::shared::workflows::WorkflowTrigger;

/// Helper: insert a test tenant with a known plain-text key.
/// Uses argon2 hash generated from "integration-test-key".
async fn insert_test_tenant(pool: &PgPool, tenant_id: Uuid) -> String {
    let api_key = format!("int-test-key-{}", Uuid::new_v4());

    // Hash the key with argon2
    use argon2::password_hash::{SaltString, rand_core::OsRng};
    use argon2::{Argon2, PasswordHasher};

    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::default();
    let hash = argon2
        .hash_password(api_key.as_bytes(), &salt)
        .expect("Failed to hash API key")
        .to_string();

    let prefix = common::api_key_prefix(&api_key);

    sqlx::query(
        "INSERT INTO tenants (id, name, api_key_hash, api_key_prefix, is_active) \
         VALUES ($1, 'integration-test', $2, $3, true) \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(tenant_id)
    .bind(&hash)
    .bind(&prefix)
    .execute(pool)
    .await
    .expect("Failed to insert test tenant");

    api_key
}

/// Helper: count readings for a tenant.
async fn count_readings(pool: &PgPool, tenant_id: Uuid) -> i64 {
    let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM readings WHERE tenant_id = $1")
        .bind(tenant_id)
        .fetch_one(pool)
        .await
        .expect("Failed to count readings");
    row.0
}

/// Helper: cleanup test data.
async fn cleanup(pool: &PgPool, tenant_id: Uuid) {
    sqlx::query("DELETE FROM readings WHERE tenant_id = $1")
        .bind(tenant_id)
        .execute(pool)
        .await
        .expect("Failed to delete test readings");
    sqlx::query("DELETE FROM devices WHERE tenant_id = $1")
        .bind(tenant_id)
        .execute(pool)
        .await
        .expect("Failed to delete test devices");
    sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(tenant_id)
        .execute(pool)
        .await
        .expect("Failed to delete test tenant");
}

// ===================================================================
// Full ingestion pipeline: NATS publish -> consumer -> DB
// ===================================================================

#[tokio::test]
async fn consumer_ingests_message_and_writes_to_db() {
    dotenvy::dotenv().ok();
    let nats_url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4223".to_string());

    let pool = common::dev_pool().await;
    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    let api_key = insert_test_tenant(&pool, tenant_id).await;

    // Create tenant resolver and batch buffer
    let tenant_resolver = Arc::new(TenantResolver::new(pool.clone()));
    // Batch size 1 so each message triggers immediate flush
    let batch_buffer = Arc::new(BatchBuffer::new(pool.clone(), 1, 60_000));

    // Use a unique subject to avoid interference from other tests
    let subject = format!("sensors.integration.{}", Uuid::new_v4());

    // Spawn the consumer
    let consumer_subject = subject.clone();
    let consumer_resolver = Arc::clone(&tenant_resolver);
    let consumer_buffer = Arc::clone(&batch_buffer);
    let consumer_nats_url = nats_url.clone();
    let consumer_pool = pool.clone();

    let consumer_emitter = NotificationEmitter::new(false, String::new(), String::new());
    let consumer_trigger = WorkflowTrigger::new(false, String::new(), String::new(), None);

    let consumer_handle = tokio::spawn(async move {
        if let Err(e) = run_consumer(
            &consumer_nats_url,
            &consumer_subject,
            None,
            consumer_resolver,
            consumer_buffer,
            consumer_pool,
            consumer_emitter,
            consumer_trigger,
        )
        .await
        {
            eprintln!("Consumer error: {e}");
        }
    });

    // Give the consumer time to connect and subscribe
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Connect a separate NATS client to publish a message
    let client = async_nats::connect(&nats_url)
        .await
        .expect("Failed to connect to NATS for publishing");

    let message = serde_json::json!({
        "device_id": device_id.to_string(),
        "metric": "temperature",
        "value": 22.5,
        "unit": "celsius",
        "timestamp": "2026-04-14T10:30:00Z",
        "tenant_api_key": api_key,
    });

    client
        .publish(subject.clone(), serde_json::to_vec(&message).unwrap().into())
        .await
        .expect("Failed to publish message");

    client.flush().await.expect("Failed to flush NATS");

    // Poll for the reading to appear (argon2 is slow under load).
    let mut count = 0i64;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        count = count_readings(&pool, tenant_id).await;
        if count > 0 {
            break;
        }
    }
    assert_eq!(
        count, 1,
        "Expected 1 reading in DB after consuming message"
    );

    // Verify reading fields
    let row = sqlx::query_as::<_, (String, f64, String)>(
        "SELECT metric, value, unit FROM readings WHERE tenant_id = $1 LIMIT 1",
    )
    .bind(tenant_id)
    .fetch_one(&pool)
    .await
    .expect("Failed to fetch reading");

    assert_eq!(row.0, "temperature");
    assert!((row.1 - 22.5).abs() < f64::EPSILON);
    assert_eq!(row.2, "celsius");

    // Verify device was auto-registered
    let device = sqlx::query_as::<_, (String, String)>(
        "SELECT name, device_type FROM devices WHERE id = $1",
    )
    .bind(device_id)
    .fetch_optional(&pool)
    .await
    .expect("Failed to query device");

    assert!(
        device.is_some(),
        "Device should be auto-registered during ingestion"
    );
    let (name, dtype) = device.unwrap();
    assert_eq!(name, device_id.to_string());
    assert_eq!(dtype, "unknown");

    // Cleanup
    consumer_handle.abort();
    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Consumer drops message with invalid tenant API key
// ===================================================================

#[tokio::test]
async fn consumer_drops_message_with_invalid_tenant_key() {
    dotenvy::dotenv().ok();
    let nats_url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4223".to_string());

    let pool = common::dev_pool().await;
    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    // Do NOT insert tenant — the key will be invalid

    let tenant_resolver = Arc::new(TenantResolver::new(pool.clone()));
    let batch_buffer = Arc::new(BatchBuffer::new(pool.clone(), 1, 60_000));

    let subject = format!("sensors.integration.{}", Uuid::new_v4());

    let consumer_subject = subject.clone();
    let consumer_resolver = Arc::clone(&tenant_resolver);
    let consumer_buffer = Arc::clone(&batch_buffer);
    let consumer_nats_url = nats_url.clone();
    let consumer_pool = pool.clone();

    let consumer_emitter = NotificationEmitter::new(false, String::new(), String::new());
    let consumer_trigger = WorkflowTrigger::new(false, String::new(), String::new(), None);

    let consumer_handle = tokio::spawn(async move {
        if let Err(e) = run_consumer(
            &consumer_nats_url,
            &consumer_subject,
            None,
            consumer_resolver,
            consumer_buffer,
            consumer_pool,
            consumer_emitter,
            consumer_trigger,
        )
        .await
        {
            eprintln!("Consumer error: {e}");
        }
    });

    tokio::time::sleep(Duration::from_millis(500)).await;

    let client = async_nats::connect(&nats_url)
        .await
        .expect("Failed to connect to NATS");

    let message = serde_json::json!({
        "device_id": device_id.to_string(),
        "metric": "temperature",
        "value": 22.5,
        "unit": "celsius",
        "tenant_api_key": "totally-invalid-key",
    });

    client
        .publish(subject.clone(), serde_json::to_vec(&message).unwrap().into())
        .await
        .expect("Failed to publish");

    client.flush().await.expect("Failed to flush");

    tokio::time::sleep(Duration::from_millis(1500)).await;

    // No reading should be in the DB since tenant is invalid
    let count = count_readings(&pool, tenant_id).await;
    assert_eq!(count, 0, "No readings should exist for invalid tenant key");

    consumer_handle.abort();
}
