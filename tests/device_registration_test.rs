//! Device auto-registration tests — on unknown device_id, auto-register
//! with device_type='unknown', name=device_id string. Known device skips.
//!
//! Uses `dev_pool()` to test against the local TimescaleDB instance.

mod common;

use sqlx::PgPool;
use uuid::Uuid;

use iot_sensor_aggregator::consumer::devices::ensure_device_registered;

/// Helper: insert a test tenant with a unique hash.
async fn insert_tenant(pool: &PgPool, tenant_id: Uuid) {
    let unique_hash = format!("hash-{}", Uuid::new_v4());
    sqlx::query(
        "INSERT INTO tenants (id, name, api_key_hash, is_active) \
         VALUES ($1, 'test-tenant', $2, true) \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(tenant_id)
    .bind(&unique_hash)
    .execute(pool)
    .await
    .expect("Failed to insert test tenant");
}

/// Helper: insert a known device for a tenant.
async fn insert_device(pool: &PgPool, device_id: Uuid, tenant_id: Uuid) {
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'known-sensor', 'temperature_sensor') \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(pool)
    .await
    .expect("Failed to insert test device");
}

/// Helper: query device by id.
async fn get_device(
    pool: &PgPool,
    device_id: Uuid,
) -> Option<(String, String)> {
    sqlx::query_as::<_, (String, String)>(
        "SELECT name, device_type FROM devices WHERE id = $1",
    )
    .bind(device_id)
    .fetch_optional(pool)
    .await
    .expect("Failed to query device")
}

/// Helper: cleanup test data.
async fn cleanup(pool: &PgPool, tenant_id: Uuid) {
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
// Unknown device is auto-registered
// ===================================================================

#[tokio::test]
async fn unknown_device_is_auto_registered() {
    let pool = common::dev_pool().await;
    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    insert_tenant(&pool, tenant_id).await;

    // Device does not exist yet
    let before = get_device(&pool, device_id).await;
    assert!(before.is_none(), "Device should not exist yet");

    // Auto-register
    ensure_device_registered(&pool, device_id, tenant_id).await.unwrap();

    // Device should now exist with type='unknown' and name=device_id
    let after = get_device(&pool, device_id).await;
    assert!(after.is_some(), "Device should exist after auto-registration");
    let (name, device_type) = after.unwrap();
    assert_eq!(name, device_id.to_string(), "Name should equal device_id string");
    assert_eq!(device_type, "unknown", "Device type should be 'unknown'");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Known device skips registration
// ===================================================================

#[tokio::test]
async fn known_device_skips_registration() {
    let pool = common::dev_pool().await;
    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    insert_tenant(&pool, tenant_id).await;
    insert_device(&pool, device_id, tenant_id).await;

    // Verify existing device attributes
    let before = get_device(&pool, device_id).await.unwrap();
    assert_eq!(before.0, "known-sensor");
    assert_eq!(before.1, "temperature_sensor");

    // Call ensure_device_registered — should not change anything
    ensure_device_registered(&pool, device_id, tenant_id).await.unwrap();

    // Device should still have original attributes
    let after = get_device(&pool, device_id).await.unwrap();
    assert_eq!(
        after.0, "known-sensor",
        "Name should not change for known device"
    );
    assert_eq!(
        after.1, "temperature_sensor",
        "Device type should not change for known device"
    );

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// Auto-registration is idempotent (calling twice does not error)
// ===================================================================

#[tokio::test]
async fn auto_registration_is_idempotent() {
    let pool = common::dev_pool().await;
    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();

    insert_tenant(&pool, tenant_id).await;

    // Register twice
    ensure_device_registered(&pool, device_id, tenant_id).await.unwrap();
    ensure_device_registered(&pool, device_id, tenant_id).await.unwrap();

    // Should still have exactly one device
    let count: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM devices WHERE id = $1"
    )
    .bind(device_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count.0, 1, "Should have exactly one device entry");

    cleanup(&pool, tenant_id).await;
}
