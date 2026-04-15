//! Evaluator wiring tests -- src/anomaly/evaluator.rs evaluate_batch.
//!
//! Tests: batch of readings triggers anomaly evaluation,
//! anomaly-free batch produces no alerts,
//! batch with threshold violation creates alert.

mod common;

use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use iot_sensor_aggregator::anomaly::evaluator::evaluate_batch;
use iot_sensor_aggregator::consumer::batch::ValidatedReading;
use iot_sensor_aggregator::shared::notifications::NotificationEmitter;
use iot_sensor_aggregator::shared::workflows::WorkflowTrigger;

/// Helper: insert a test tenant.
async fn insert_test_tenant(pool: &PgPool) -> Uuid {
    let id = Uuid::new_v4();
    let raw_key = format!("iot_sk_test_{}", Uuid::new_v4());

    use argon2::password_hash::{SaltString, rand_core::OsRng};
    use argon2::{Argon2, PasswordHasher};

    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default()
        .hash_password(raw_key.as_bytes(), &salt)
        .expect("hash failed")
        .to_string();

    let prefix = common::api_key_prefix(&raw_key);

    sqlx::query(
        "INSERT INTO tenants (id, name, api_key_hash, api_key_prefix, is_active) \
         VALUES ($1, $2, $3, $4, true)",
    )
    .bind(id)
    .bind(format!("evaluator-test-{id}"))
    .bind(&hash)
    .bind(&prefix)
    .execute(pool)
    .await
    .expect("insert tenant");

    id
}

/// Helper: insert a test device.
async fn insert_test_device(pool: &PgPool, tenant_id: Uuid) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Evaluator Test Device', 'sensor')",
    )
    .bind(id)
    .bind(tenant_id)
    .execute(pool)
    .await
    .expect("insert device");
    id
}

/// Helper: cleanup all test data.
async fn cleanup(pool: &PgPool, tenant_id: Uuid) {
    sqlx::query("DELETE FROM alerts WHERE tenant_id = $1")
        .bind(tenant_id)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM alert_rules WHERE tenant_id = $1")
        .bind(tenant_id)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM readings WHERE tenant_id = $1")
        .bind(tenant_id)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM devices WHERE tenant_id = $1")
        .bind(tenant_id)
        .execute(pool)
        .await
        .ok();
    sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(tenant_id)
        .execute(pool)
        .await
        .ok();
}

/// Helper: count alerts for a tenant.
async fn count_alerts(pool: &PgPool, tenant_id: Uuid) -> i64 {
    let row: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM alerts WHERE tenant_id = $1")
            .bind(tenant_id)
            .fetch_one(pool)
            .await
            .expect("count alerts");
    row.0
}

// ===================================================================
// Anomaly-free batch produces no alerts (no matching rules)
// ===================================================================

#[tokio::test]
async fn evaluate_batch_no_rules_produces_no_alerts() {
    dotenvy::dotenv().ok();
    let nats_url = std::env::var("NATS_URL")
        .unwrap_or_else(|_| "nats://localhost:4223".to_string());

    let pool = common::dev_pool().await;
    let client = async_nats::connect(&nats_url)
        .await
        .expect("connect to NATS");

    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    // No alert rules exist — batch should produce no alerts
    let readings = vec![ValidatedReading {
        time: OffsetDateTime::now_utc(),
        tenant_id,
        device_id,
        metric: "temperature".to_string(),
        value: 22.0,
        unit: "celsius".to_string(),
        quality: "good".to_string(),
    }];

    let alert_ids = evaluate_batch(
        &pool,
        &client,
        &readings,
        &NotificationEmitter::new(false, String::new(), String::new()),
        &WorkflowTrigger::new(false, String::new(), String::new(), None),
    )
        .await
        .expect("evaluate_batch should succeed");

    assert!(
        alert_ids.is_empty(),
        "No rules configured — should produce no alerts"
    );

    assert_eq!(
        count_alerts(&pool, tenant_id).await,
        0,
        "No alert rows should exist"
    );

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Batch with threshold violation creates alert
// ===================================================================

#[tokio::test]
async fn evaluate_batch_threshold_violation_creates_alert() {
    dotenvy::dotenv().ok();
    let nats_url = std::env::var("NATS_URL")
        .unwrap_or_else(|_| "nats://localhost:4223".to_string());

    let pool = common::dev_pool().await;
    let client = async_nats::connect(&nats_url)
        .await
        .expect("connect to NATS");

    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    // Insert an above_threshold rule: fire if value > 50
    sqlx::query(
        "INSERT INTO alert_rules \
         (tenant_id, device_id, metric, condition_type, \
          threshold_value, severity, enabled, cooldown_minutes) \
         VALUES ($1, $2, 'temperature', 'above_threshold', \
                 50.0, 'critical', true, 0)",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .expect("insert rule");

    // Reading with value 55 > threshold 50
    let readings = vec![ValidatedReading {
        time: OffsetDateTime::now_utc(),
        tenant_id,
        device_id,
        metric: "temperature".to_string(),
        value: 55.0,
        unit: "celsius".to_string(),
        quality: "good".to_string(),
    }];

    let alert_ids = evaluate_batch(
        &pool,
        &client,
        &readings,
        &NotificationEmitter::new(false, String::new(), String::new()),
        &WorkflowTrigger::new(false, String::new(), String::new(), None),
    )
        .await
        .expect("evaluate_batch should succeed");

    assert_eq!(
        alert_ids.len(),
        1,
        "One threshold violation should create one alert"
    );

    // Verify alert exists in DB with correct fields
    let row = sqlx::query_as::<_, (String, String, f64, f64)>(
        "SELECT metric, severity, value, threshold \
         FROM alerts WHERE id = $1",
    )
    .bind(alert_ids[0])
    .fetch_one(&pool)
    .await
    .expect("fetch alert");

    assert_eq!(row.0, "temperature");
    assert_eq!(row.1, "critical");
    assert!((row.2 - 55.0).abs() < f64::EPSILON);
    assert!((row.3 - 50.0).abs() < f64::EPSILON);

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Batch with value below threshold produces no alert
// ===================================================================

#[tokio::test]
async fn evaluate_batch_value_below_threshold_no_alert() {
    dotenvy::dotenv().ok();
    let nats_url = std::env::var("NATS_URL")
        .unwrap_or_else(|_| "nats://localhost:4223".to_string());

    let pool = common::dev_pool().await;
    let client = async_nats::connect(&nats_url)
        .await
        .expect("connect to NATS");

    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    // above_threshold rule: fire if value > 50
    sqlx::query(
        "INSERT INTO alert_rules \
         (tenant_id, device_id, metric, condition_type, \
          threshold_value, severity, enabled) \
         VALUES ($1, $2, 'temperature', 'above_threshold', \
                 50.0, 'warning', true)",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .expect("insert rule");

    // Reading with value 22 < threshold 50 — normal reading
    let readings = vec![ValidatedReading {
        time: OffsetDateTime::now_utc(),
        tenant_id,
        device_id,
        metric: "temperature".to_string(),
        value: 22.0,
        unit: "celsius".to_string(),
        quality: "good".to_string(),
    }];

    let alert_ids = evaluate_batch(
        &pool,
        &client,
        &readings,
        &NotificationEmitter::new(false, String::new(), String::new()),
        &WorkflowTrigger::new(false, String::new(), String::new(), None),
    )
        .await
        .expect("evaluate_batch should succeed");

    assert!(
        alert_ids.is_empty(),
        "Value below threshold should not create alert"
    );

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Cooldown prevents duplicate alert
// ===================================================================

#[tokio::test]
async fn evaluate_batch_cooldown_prevents_duplicate_alert() {
    dotenvy::dotenv().ok();
    let nats_url = std::env::var("NATS_URL")
        .unwrap_or_else(|_| "nats://localhost:4223".to_string());

    let pool = common::dev_pool().await;
    let client = async_nats::connect(&nats_url)
        .await
        .expect("connect to NATS");

    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    // Rule with 60-minute cooldown
    sqlx::query(
        "INSERT INTO alert_rules \
         (tenant_id, device_id, metric, condition_type, \
          threshold_value, severity, enabled, cooldown_minutes) \
         VALUES ($1, $2, 'temperature', 'above_threshold', \
                 50.0, 'warning', true, 60)",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .expect("insert rule");

    // First batch — should fire
    let readings = vec![ValidatedReading {
        time: OffsetDateTime::now_utc(),
        tenant_id,
        device_id,
        metric: "temperature".to_string(),
        value: 55.0,
        unit: "celsius".to_string(),
        quality: "good".to_string(),
    }];

    let first_alerts = evaluate_batch(
        &pool,
        &client,
        &readings,
        &NotificationEmitter::new(false, String::new(), String::new()),
        &WorkflowTrigger::new(false, String::new(), String::new(), None),
    )
        .await
        .expect("first evaluate_batch");

    assert_eq!(
        first_alerts.len(),
        1,
        "First evaluation should create one alert"
    );

    // Second batch — same reading, should be suppressed by cooldown
    let second_alerts = evaluate_batch(
        &pool,
        &client,
        &readings,
        &NotificationEmitter::new(false, String::new(), String::new()),
        &WorkflowTrigger::new(false, String::new(), String::new(), None),
    )
        .await
        .expect("second evaluate_batch");

    assert!(
        second_alerts.is_empty(),
        "Second evaluation should be suppressed by cooldown"
    );

    // Only 1 alert total in DB
    assert_eq!(count_alerts(&pool, tenant_id).await, 1);

    cleanup(&pool, tenant_id).await;
}
