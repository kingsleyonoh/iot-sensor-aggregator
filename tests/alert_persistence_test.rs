//! Alert persistence tests -- src/anomaly/alerts.rs persist_alert.
//!
//! Tests: alert row created with correct fields and status 'open',
//! correct severity, baseline values nullable.

mod common;

use sqlx::PgPool;
use uuid::Uuid;

use iot_sensor_aggregator::anomaly::alerts::{PersistAlertInput, persist_alert};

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
    .bind(format!("alert-persist-test-{id}"))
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
         VALUES ($1, $2, 'Alert Test Device', 'sensor')",
    )
    .bind(id)
    .bind(tenant_id)
    .execute(pool)
    .await
    .expect("insert device");
    id
}

/// Helper: insert an alert rule.
async fn insert_alert_rule(
    pool: &PgPool,
    tenant_id: Uuid,
    device_id: Uuid,
    severity: &str,
) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alert_rules \
         (id, tenant_id, device_id, metric, condition_type, \
          threshold_value, severity, enabled) \
         VALUES ($1, $2, $3, 'temperature', 'above_threshold', \
                 50.0, $4, true)",
    )
    .bind(id)
    .bind(tenant_id)
    .bind(device_id)
    .bind(severity)
    .execute(pool)
    .await
    .expect("insert alert rule");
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

// ===================================================================
// Alert persisted with correct fields and status 'open'
// ===================================================================

#[tokio::test]
async fn persist_alert_creates_row_with_correct_fields() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;
    let rule_id =
        insert_alert_rule(&pool, tenant_id, device_id, "warning").await;

    let alert_id = persist_alert(
        &pool,
        &PersistAlertInput {
            tenant_id,
            rule_id,
            device_id,
            metric: "temperature",
            value: 55.0,
            threshold: 50.0,
            baseline_mean: Some(20.0),
            baseline_stddev: Some(1.5),
            severity: "warning",
        },
    )
    .await
    .expect("persist_alert should succeed");

    // Verify the alert row
    let row = sqlx::query_as::<_, (
        Uuid,    // id
        Uuid,    // tenant_id
        Uuid,    // rule_id
        Uuid,    // device_id
        String,  // metric
        f64,     // value
        f64,     // threshold
        Option<f64>, // baseline_mean
        Option<f64>, // baseline_stddev
        String,  // severity
        String,  // status
    )>(
        "SELECT id, tenant_id, rule_id, device_id, metric, value, \
         threshold, baseline_mean, baseline_stddev, severity, status \
         FROM alerts WHERE id = $1",
    )
    .bind(alert_id)
    .fetch_one(&pool)
    .await
    .expect("fetch alert");

    assert_eq!(row.0, alert_id);
    assert_eq!(row.1, tenant_id);
    assert_eq!(row.2, rule_id);
    assert_eq!(row.3, device_id);
    assert_eq!(row.4, "temperature");
    assert!((row.5 - 55.0).abs() < f64::EPSILON);
    assert!((row.6 - 50.0).abs() < f64::EPSILON);
    assert!((row.7.unwrap() - 20.0).abs() < f64::EPSILON);
    assert!((row.8.unwrap() - 1.5).abs() < f64::EPSILON);
    assert_eq!(row.9, "warning");
    assert_eq!(row.10, "open");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Alert persisted with NULL baseline (threshold-only check)
// ===================================================================

#[tokio::test]
async fn persist_alert_allows_null_baseline() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;
    let rule_id =
        insert_alert_rule(&pool, tenant_id, device_id, "critical").await;

    let alert_id = persist_alert(
        &pool,
        &PersistAlertInput {
            tenant_id,
            rule_id,
            device_id,
            metric: "temperature",
            value: 60.0,
            threshold: 50.0,
            baseline_mean: None,
            baseline_stddev: None,
            severity: "critical",
        },
    )
    .await
    .expect("persist_alert should succeed");

    let row = sqlx::query_as::<_, (Option<f64>, Option<f64>, String)>(
        "SELECT baseline_mean, baseline_stddev, severity \
         FROM alerts WHERE id = $1",
    )
    .bind(alert_id)
    .fetch_one(&pool)
    .await
    .expect("fetch alert");

    assert!(row.0.is_none(), "baseline_mean should be NULL");
    assert!(row.1.is_none(), "baseline_stddev should be NULL");
    assert_eq!(row.2, "critical");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Alert returns valid UUID
// ===================================================================

#[tokio::test]
async fn persist_alert_returns_valid_uuid() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;
    let rule_id =
        insert_alert_rule(&pool, tenant_id, device_id, "info").await;

    let alert_id = persist_alert(
        &pool,
        &PersistAlertInput {
            tenant_id,
            rule_id,
            device_id,
            metric: "humidity",
            value: 95.0,
            threshold: 90.0,
            baseline_mean: None,
            baseline_stddev: None,
            severity: "info",
        },
    )
    .await
    .expect("persist_alert should succeed");

    // UUID should be valid and non-nil
    assert_ne!(alert_id, Uuid::nil(), "Alert ID should not be nil");

    // Should exist in DB
    let count: (i64,) =
        sqlx::query_as("SELECT COUNT(*) FROM alerts WHERE id = $1")
            .bind(alert_id)
            .fetch_one(&pool)
            .await
            .expect("count alerts");

    assert_eq!(count.0, 1, "Alert should exist in database");

    cleanup(&pool, tenant_id).await;
}
