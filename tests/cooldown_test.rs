//! Cooldown enforcement tests -- src/anomaly/cooldown.rs.
//!
//! Tests: alert fires when no recent alert, alert skipped within
//! cooldown window.

mod common;

use sqlx::PgPool;
use uuid::Uuid;

use iot_sensor_aggregator::anomaly::cooldown::check_cooldown;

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
    .bind(format!("cooldown-test-{id}"))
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
         VALUES ($1, $2, 'Cooldown Test Device', 'sensor')",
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
) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alert_rules \
         (id, tenant_id, device_id, metric, condition_type, \
          threshold_value, severity, enabled) \
         VALUES ($1, $2, $3, 'temperature', 'above_threshold', \
                 50.0, 'warning', true)",
    )
    .bind(id)
    .bind(tenant_id)
    .bind(device_id)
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
// No recent alert — cooldown returns false (should fire)
// ===================================================================

#[tokio::test]
async fn cooldown_returns_false_when_no_recent_alert() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;
    let rule_id = insert_alert_rule(&pool, tenant_id, device_id).await;

    let within_cooldown =
        check_cooldown(&pool, rule_id, device_id, 15).await.unwrap();

    assert!(
        !within_cooldown,
        "No recent alert exists, cooldown should be false"
    );

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Recent alert within cooldown window — returns true (skip)
// ===================================================================

#[tokio::test]
async fn cooldown_returns_true_when_recent_alert_exists() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;
    let rule_id = insert_alert_rule(&pool, tenant_id, device_id).await;

    // Insert a recent alert (created_at = NOW())
    sqlx::query(
        "INSERT INTO alerts \
         (tenant_id, rule_id, device_id, metric, value, threshold, \
          severity, status, created_at) \
         VALUES ($1, $2, $3, 'temperature', 55.0, 50.0, \
                 'warning', 'open', NOW())",
    )
    .bind(tenant_id)
    .bind(rule_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .expect("insert recent alert");

    let within_cooldown =
        check_cooldown(&pool, rule_id, device_id, 15).await.unwrap();

    assert!(
        within_cooldown,
        "Recent alert exists within 15 min, cooldown should be true"
    );

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Old alert outside cooldown window — returns false (should fire)
// ===================================================================

#[tokio::test]
async fn cooldown_returns_false_when_alert_outside_window() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;
    let rule_id = insert_alert_rule(&pool, tenant_id, device_id).await;

    // Insert an old alert (created_at = 1 hour ago)
    sqlx::query(
        "INSERT INTO alerts \
         (tenant_id, rule_id, device_id, metric, value, threshold, \
          severity, status, created_at) \
         VALUES ($1, $2, $3, 'temperature', 55.0, 50.0, \
                 'warning', 'open', NOW() - INTERVAL '1 hour')",
    )
    .bind(tenant_id)
    .bind(rule_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .expect("insert old alert");

    let within_cooldown =
        check_cooldown(&pool, rule_id, device_id, 15).await.unwrap();

    assert!(
        !within_cooldown,
        "Alert is older than 15 min, cooldown should be false"
    );

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Different rule_id does not trigger cooldown
// ===================================================================

#[tokio::test]
async fn cooldown_ignores_alerts_for_different_rule() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;
    let rule_id = insert_alert_rule(&pool, tenant_id, device_id).await;
    let other_rule_id = insert_alert_rule(&pool, tenant_id, device_id).await;

    // Insert a recent alert for the OTHER rule
    sqlx::query(
        "INSERT INTO alerts \
         (tenant_id, rule_id, device_id, metric, value, threshold, \
          severity, status, created_at) \
         VALUES ($1, $2, $3, 'temperature', 55.0, 50.0, \
                 'warning', 'open', NOW())",
    )
    .bind(tenant_id)
    .bind(other_rule_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .expect("insert alert for other rule");

    let within_cooldown =
        check_cooldown(&pool, rule_id, device_id, 15).await.unwrap();

    assert!(
        !within_cooldown,
        "Alert for different rule should not trigger cooldown"
    );

    cleanup(&pool, tenant_id).await;
}
