//! Alert rule query tests — src/anomaly/rules.rs.
//!
//! Tests: matching rules returned, global rules (device_id NULL)
//! match all devices, disabled rules excluded.

mod common;

use argon2::password_hash::{SaltString, rand_core::OsRng};
use argon2::{Argon2, PasswordHasher};
use sqlx::PgPool;
use uuid::Uuid;

use iot_sensor_aggregator::anomaly::rules::fetch_matching_rules;

/// Helper: insert a test tenant.
async fn insert_test_tenant(pool: &PgPool, name: &str) -> Uuid {
    let id = Uuid::new_v4();
    let raw_key = format!("iot_sk_test_{}", Uuid::new_v4());

    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::default();
    let hash = argon2
        .hash_password(raw_key.as_bytes(), &salt)
        .expect("hash failed")
        .to_string();

    let prefix = common::api_key_prefix(&raw_key);

    sqlx::query(
        "INSERT INTO tenants (id, name, api_key_hash, api_key_prefix, is_active) \
         VALUES ($1, $2, $3, $4, true)",
    )
    .bind(id)
    .bind(name)
    .bind(&hash)
    .bind(&prefix)
    .execute(pool)
    .await
    .expect("insert tenant failed");

    id
}

/// Helper: insert a test device.
async fn insert_test_device(pool: &PgPool, tenant_id: Uuid) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Rule Test Device', 'sensor')",
    )
    .bind(id)
    .bind(tenant_id)
    .execute(pool)
    .await
    .expect("insert device failed");

    id
}

/// Helper: cleanup all test data for a tenant.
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
// Matching rules returned for specific device + metric
// ===================================================================

#[tokio::test]
async fn fetch_rules_returns_matching_device_specific_rule() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool, "Rule Match Tenant").await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    // Insert a device-specific rule
    sqlx::query(
        "INSERT INTO alert_rules (tenant_id, device_id, metric, condition_type, \
         threshold_value, severity, enabled) \
         VALUES ($1, $2, 'temperature', 'above_threshold', 50.0, 'warning', true)",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .unwrap();

    let rules = fetch_matching_rules(&pool, tenant_id, device_id, "temperature")
        .await
        .unwrap();

    assert_eq!(rules.len(), 1, "Should return exactly one matching rule");
    assert_eq!(rules[0].metric, "temperature");
    assert_eq!(rules[0].condition_type, "above_threshold");
    assert!((rules[0].threshold_value - 50.0).abs() < 0.01);

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Global rules (device_id NULL) match all devices
// ===================================================================

#[tokio::test]
async fn fetch_rules_returns_global_rules() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool, "Global Rule Tenant").await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    // Insert a global rule (device_id IS NULL)
    sqlx::query(
        "INSERT INTO alert_rules (tenant_id, device_id, metric, condition_type, \
         threshold_value, severity, enabled) \
         VALUES ($1, NULL, 'humidity', 'below_threshold', 20.0, 'critical', true)",
    )
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    let rules = fetch_matching_rules(&pool, tenant_id, device_id, "humidity")
        .await
        .unwrap();

    assert_eq!(rules.len(), 1, "Global rule should match any device");
    assert_eq!(rules[0].metric, "humidity");
    assert!(rules[0].device_id.is_none(), "Global rule has NULL device_id");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Disabled rules excluded
// ===================================================================

#[tokio::test]
async fn fetch_rules_excludes_disabled_rules() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool, "Disabled Rule Tenant").await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    // Insert a disabled rule
    sqlx::query(
        "INSERT INTO alert_rules (tenant_id, device_id, metric, condition_type, \
         threshold_value, severity, enabled) \
         VALUES ($1, $2, 'temperature', 'above_threshold', 100.0, 'info', false)",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .unwrap();

    let rules = fetch_matching_rules(&pool, tenant_id, device_id, "temperature")
        .await
        .unwrap();

    assert!(rules.is_empty(), "Disabled rules must be excluded");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Both device-specific and global rules returned
// ===================================================================

#[tokio::test]
async fn fetch_rules_returns_both_device_and_global_rules() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool, "Both Rules Tenant").await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    // Device-specific rule
    sqlx::query(
        "INSERT INTO alert_rules (tenant_id, device_id, metric, condition_type, \
         threshold_value, severity, enabled) \
         VALUES ($1, $2, 'temperature', 'above_threshold', 50.0, 'warning', true)",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .unwrap();

    // Global rule
    sqlx::query(
        "INSERT INTO alert_rules (tenant_id, device_id, metric, condition_type, \
         threshold_value, severity, enabled) \
         VALUES ($1, NULL, 'temperature', 'below_threshold', 0.0, 'critical', true)",
    )
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    let rules = fetch_matching_rules(&pool, tenant_id, device_id, "temperature")
        .await
        .unwrap();

    assert_eq!(rules.len(), 2, "Should return both device and global rules");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Rules for different metric not returned
// ===================================================================

#[tokio::test]
async fn fetch_rules_excludes_different_metric() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool, "Diff Metric Tenant").await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    // Rule for 'humidity', but we query 'temperature'
    sqlx::query(
        "INSERT INTO alert_rules (tenant_id, device_id, metric, condition_type, \
         threshold_value, severity, enabled) \
         VALUES ($1, $2, 'humidity', 'above_threshold', 90.0, 'warning', true)",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .unwrap();

    let rules = fetch_matching_rules(&pool, tenant_id, device_id, "temperature")
        .await
        .unwrap();

    assert!(rules.is_empty(), "Rules for different metric must not match");

    cleanup(&pool, tenant_id).await;
}
