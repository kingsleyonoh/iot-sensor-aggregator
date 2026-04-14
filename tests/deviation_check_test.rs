//! Deviation check tests -- src/anomaly/detector.rs evaluate_deviation.
//!
//! Tests: deviation fires with sufficient samples, skips with < 5 samples,
//! correct mean/stddev calculation, at-boundary does not fire.
//!
//! Each test uses unique time offsets and a single combined test for
//! cases requiring continuous aggregate refresh, to avoid concurrent
//! refresh range conflicts in TimescaleDB.

mod common;

use sqlx::PgPool;
use uuid::Uuid;

use iot_sensor_aggregator::anomaly::detector::{
    evaluate_deviation, DeviationResult,
};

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
    .bind(format!("dev-test-{id}"))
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
         VALUES ($1, $2, 'Deviation Test Device', 'sensor')",
    )
    .bind(id)
    .bind(tenant_id)
    .execute(pool)
    .await
    .expect("insert device");
    id
}

/// Helper: insert readings at a specific hours-ago offset and refresh
/// a non-overlapping window for that offset.
async fn insert_readings_at_offset(
    pool: &PgPool,
    tenant_id: Uuid,
    device_id: Uuid,
    metric: &str,
    values: &[f64],
    hours_ago: i32,
) {
    let base_minutes = hours_ago * 60;
    for (i, &val) in values.iter().enumerate() {
        let offset_mins = base_minutes + (values.len() as i32 - i as i32);
        sqlx::query(
            "INSERT INTO readings \
             (time, tenant_id, device_id, metric, value, unit, quality) \
             VALUES (\
                 NOW() - make_interval(mins => $1), \
                 $2, $3, $4, $5, 'celsius', 'good')",
        )
        .bind(offset_mins)
        .bind(tenant_id)
        .bind(device_id)
        .bind(metric)
        .bind(val)
        .execute(pool)
        .await
        .expect("insert reading");
    }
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

// ===================================================================
// Deviation skips when no readings exist at all
// ===================================================================

#[tokio::test]
async fn deviation_skips_when_no_readings_exist() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool).await;
    let device_id = insert_test_device(&pool, tenant_id).await;

    let result = evaluate_deviation(
        &pool,
        tenant_id,
        device_id,
        "nonexistent_metric",
        50.0,
        2.0,
        60,
    )
    .await
    .expect("evaluate_deviation should not fail");

    assert_eq!(
        result,
        DeviationResult::Skipped,
        "Should skip when no data in window"
    );

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Combined test: all deviation scenarios using a single refresh call
// to avoid TimescaleDB concurrent refresh range overlap.
// ===================================================================

#[tokio::test]
async fn deviation_combined_scenarios() {
    let pool = common::dev_pool().await;
    let tenant_id = insert_test_tenant(&pool).await;

    // Device A: 3 readings (insufficient samples)
    let device_a = insert_test_device(&pool, tenant_id).await;
    let metric_a = format!("insuff_{}", Uuid::new_v4());
    insert_readings_at_offset(
        &pool, tenant_id, device_a, &metric_a,
        &[20.0, 21.0, 22.0],
        3, // 3 hours ago
    )
    .await;

    // Device B: 10 readings around 20.0 (for fire + ok tests)
    let device_b = insert_test_device(&pool, tenant_id).await;
    let metric_b = format!("deviation_{}", Uuid::new_v4());
    let values_b = vec![
        20.0, 20.1, 19.9, 20.2, 19.8, 20.1, 19.9, 20.0, 20.1, 19.9,
    ];
    insert_readings_at_offset(
        &pool, tenant_id, device_b, &metric_b,
        &values_b,
        3, // 3 hours ago
    )
    .await;

    // Single refresh covering all test data (6h ago to 2h ago)
    sqlx::query(
        "CALL refresh_continuous_aggregate(\
             'readings_1m', \
             NOW() - INTERVAL '6 hours', \
             NOW() - INTERVAL '2 hours')",
    )
    .execute(&pool)
    .await
    .expect("refresh readings_1m");

    // --- Test 1: Insufficient samples → Skipped ---
    let result = evaluate_deviation(
        &pool, tenant_id, device_a, &metric_a,
        100.0, 2.0, 240,
    )
    .await
    .expect("evaluate_deviation");

    assert_eq!(
        result,
        DeviationResult::Skipped,
        "Should skip when fewer than 5 samples in window"
    );

    // --- Test 2: Anomaly fires (value far from mean) ---
    let result = evaluate_deviation(
        &pool, tenant_id, device_b, &metric_b,
        100.0, 2.0, 240,
    )
    .await
    .expect("evaluate_deviation");

    match result {
        DeviationResult::Fired { mean, stddev } => {
            assert!(
                (mean - 20.0).abs() < 1.0,
                "Mean should be near 20.0, got {mean}"
            );
            assert!(
                stddev < 1.0,
                "Stddev should be small, got {stddev}"
            );
        }
        other => panic!("Expected Fired, got {other:?}"),
    }

    // --- Test 3: Value within normal range → Ok ---
    let result = evaluate_deviation(
        &pool, tenant_id, device_b, &metric_b,
        20.05, 2.0, 240,
    )
    .await
    .expect("evaluate_deviation");

    assert_eq!(
        result,
        DeviationResult::Ok,
        "Value near mean should not fire"
    );

    cleanup(&pool, tenant_id).await;
}
