//! Tenant isolation integration tests — verifies zero cross-tenant data
//! leakage through the consumer ingestion path and the TenantResolver.
//!
//! Creates two tenants with separate API keys, devices, and readings,
//! then asserts strict data scoping. Uses `dev_pool()` to test against
//! the local TimescaleDB instance.

mod common;

use std::sync::Arc;

use argon2::password_hash::{SaltString, rand_core::OsRng};
use argon2::{Argon2, PasswordHasher};
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use iot_sensor_aggregator::consumer::batch::{BatchBuffer, ValidatedReading};
use iot_sensor_aggregator::shared::tenant::TenantResolver;

/// Helper: insert a test tenant with a random argon2-hashed key.
/// Returns the plain-text API key for resolution testing.
async fn insert_tenant(pool: &PgPool, name: &str) -> (Uuid, String) {
    let tenant_id = Uuid::new_v4();
    let api_key = format!("isolation-key-{}", Uuid::new_v4());

    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::default();
    let hash = argon2
        .hash_password(api_key.as_bytes(), &salt)
        .expect("Failed to hash API key")
        .to_string();

    let prefix = common::api_key_prefix(&api_key);

    sqlx::query(
        "INSERT INTO tenants (id, name, api_key_hash, api_key_prefix, is_active) \
         VALUES ($1, $2, $3, $4, true)",
    )
    .bind(tenant_id)
    .bind(name)
    .bind(&hash)
    .bind(&prefix)
    .execute(pool)
    .await
    .expect("Failed to insert test tenant");

    (tenant_id, api_key)
}

/// Helper: insert a device for a specific tenant.
async fn insert_device(pool: &PgPool, device_id: Uuid, tenant_id: Uuid) {
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, $3, 'sensor') \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(device_id)
    .bind(tenant_id)
    .bind(format!("device-{device_id}"))
    .execute(pool)
    .await
    .expect("Failed to insert test device");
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

/// Helper: fetch all device_ids from readings for a tenant.
async fn reading_device_ids(pool: &PgPool, tenant_id: Uuid) -> Vec<Uuid> {
    let rows: Vec<(Uuid,)> =
        sqlx::query_as("SELECT DISTINCT device_id FROM readings WHERE tenant_id = $1")
            .bind(tenant_id)
            .fetch_all(pool)
            .await
            .expect("Failed to fetch device ids");
    rows.into_iter().map(|(id,)| id).collect()
}

/// Helper: build a ValidatedReading for tests.
fn make_reading(tenant_id: Uuid, device_id: Uuid, metric: &str, value: f64) -> ValidatedReading {
    ValidatedReading {
        time: OffsetDateTime::now_utc(),
        tenant_id,
        device_id,
        metric: metric.to_string(),
        value,
        unit: "celsius".to_string(),
        quality: "good".to_string(),
    }
}

/// Helper: cleanup test data for a tenant (readings, devices, tenant row).
async fn cleanup_tenant(pool: &PgPool, tenant_id: Uuid) {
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
// BatchBuffer path: two tenants, readings scoped correctly
// ===================================================================

#[tokio::test]
async fn two_tenants_readings_are_scoped_to_own_tenant_via_batch_buffer() {
    let pool = common::dev_pool().await;

    // Create two tenants
    let (tenant_a_id, _key_a) = insert_tenant(&pool, "Isolation Tenant A").await;
    let (tenant_b_id, _key_b) = insert_tenant(&pool, "Isolation Tenant B").await;

    // Create a device for each tenant
    let device_a = Uuid::new_v4();
    let device_b = Uuid::new_v4();
    insert_device(&pool, device_a, tenant_a_id).await;
    insert_device(&pool, device_b, tenant_b_id).await;

    // Batch size 1 for immediate flush on each push
    let batch = Arc::new(BatchBuffer::new(pool.clone(), 1, 60_000));

    // Push 3 readings for tenant A
    for i in 0..3 {
        let reading = make_reading(tenant_a_id, device_a, "temperature", 20.0 + i as f64);
        batch
            .push(reading)
            .await
            .expect("Failed to push tenant A reading");
    }

    // Push 2 readings for tenant B
    for i in 0..2 {
        let reading = make_reading(tenant_b_id, device_b, "humidity", 50.0 + i as f64);
        batch
            .push(reading)
            .await
            .expect("Failed to push tenant B reading");
    }

    // Verify tenant A sees exactly 3 readings
    let count_a = count_readings(&pool, tenant_a_id).await;
    assert_eq!(
        count_a, 3,
        "Tenant A should have exactly 3 readings, got {count_a}"
    );

    // Verify tenant B sees exactly 2 readings
    let count_b = count_readings(&pool, tenant_b_id).await;
    assert_eq!(
        count_b, 2,
        "Tenant B should have exactly 2 readings, got {count_b}"
    );

    // Verify tenant A's readings only contain device_a
    let a_devices = reading_device_ids(&pool, tenant_a_id).await;
    assert_eq!(a_devices.len(), 1, "Tenant A should have exactly 1 device");
    assert_eq!(
        a_devices[0], device_a,
        "Tenant A's readings should only reference device_a"
    );

    // Verify tenant B's readings only contain device_b
    let b_devices = reading_device_ids(&pool, tenant_b_id).await;
    assert_eq!(b_devices.len(), 1, "Tenant B should have exactly 1 device");
    assert_eq!(
        b_devices[0], device_b,
        "Tenant B's readings should only reference device_b"
    );

    // Verify no cross-tenant leakage: tenant A has no readings with device_b
    let leaked_a: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM readings WHERE tenant_id = $1 AND device_id = $2",
    )
    .bind(tenant_a_id)
    .bind(device_b)
    .fetch_one(&pool)
    .await
    .expect("Failed to check cross-tenant leakage A->B");
    assert_eq!(
        leaked_a.0, 0,
        "Tenant A must not contain any readings from device_b"
    );

    // Verify no cross-tenant leakage: tenant B has no readings with device_a
    let leaked_b: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM readings WHERE tenant_id = $1 AND device_id = $2",
    )
    .bind(tenant_b_id)
    .bind(device_a)
    .fetch_one(&pool)
    .await
    .expect("Failed to check cross-tenant leakage B->A");
    assert_eq!(
        leaked_b.0, 0,
        "Tenant B must not contain any readings from device_a"
    );

    // Cleanup
    cleanup_tenant(&pool, tenant_a_id).await;
    cleanup_tenant(&pool, tenant_b_id).await;
}

// ===================================================================
// BatchBuffer path: shared buffer does not mix tenant data
// ===================================================================

#[tokio::test]
async fn shared_batch_buffer_does_not_mix_tenant_readings() {
    let pool = common::dev_pool().await;

    let (tenant_a_id, _key_a) = insert_tenant(&pool, "Shared Buffer Tenant A").await;
    let (tenant_b_id, _key_b) = insert_tenant(&pool, "Shared Buffer Tenant B").await;

    let device_a = Uuid::new_v4();
    let device_b = Uuid::new_v4();
    insert_device(&pool, device_a, tenant_a_id).await;
    insert_device(&pool, device_b, tenant_b_id).await;

    // Batch size 4 — interleave readings so they flush together
    let batch = Arc::new(BatchBuffer::new(pool.clone(), 4, 60_000));

    // Interleave: A, B, A, B — the 4th push triggers flush of all 4
    batch
        .push(make_reading(tenant_a_id, device_a, "temperature", 21.0))
        .await
        .expect("Push A-1 failed");
    batch
        .push(make_reading(tenant_b_id, device_b, "humidity", 55.0))
        .await
        .expect("Push B-1 failed");
    batch
        .push(make_reading(tenant_a_id, device_a, "temperature", 22.0))
        .await
        .expect("Push A-2 failed");
    batch
        .push(make_reading(tenant_b_id, device_b, "humidity", 56.0))
        .await
        .expect("Push B-2 failed");

    // Each tenant should have exactly 2 readings
    let count_a = count_readings(&pool, tenant_a_id).await;
    let count_b = count_readings(&pool, tenant_b_id).await;
    assert_eq!(count_a, 2, "Tenant A should have 2 readings after interleaved batch");
    assert_eq!(count_b, 2, "Tenant B should have 2 readings after interleaved batch");

    // Verify values are correct per tenant
    let a_values: Vec<(f64,)> = sqlx::query_as(
        "SELECT value FROM readings WHERE tenant_id = $1 ORDER BY value",
    )
    .bind(tenant_a_id)
    .fetch_all(&pool)
    .await
    .expect("Failed to fetch tenant A values");
    assert_eq!(a_values.len(), 2);
    assert!((a_values[0].0 - 21.0).abs() < f64::EPSILON);
    assert!((a_values[1].0 - 22.0).abs() < f64::EPSILON);

    let b_values: Vec<(f64,)> = sqlx::query_as(
        "SELECT value FROM readings WHERE tenant_id = $1 ORDER BY value",
    )
    .bind(tenant_b_id)
    .fetch_all(&pool)
    .await
    .expect("Failed to fetch tenant B values");
    assert_eq!(b_values.len(), 2);
    assert!((b_values[0].0 - 55.0).abs() < f64::EPSILON);
    assert!((b_values[1].0 - 56.0).abs() < f64::EPSILON);

    // Cleanup
    cleanup_tenant(&pool, tenant_a_id).await;
    cleanup_tenant(&pool, tenant_b_id).await;
}

// ===================================================================
// TenantResolver isolation: keys don't cross-resolve
// ===================================================================

#[tokio::test]
async fn tenant_resolver_resolves_each_key_to_correct_tenant() {
    let pool = common::dev_pool().await;

    let (tenant_a_id, key_a) = insert_tenant(&pool, "Resolver Tenant A").await;
    let (tenant_b_id, key_b) = insert_tenant(&pool, "Resolver Tenant B").await;

    let resolver = TenantResolver::new(pool.clone());

    // Resolve tenant A's key
    let resolved_a = resolver.resolve(&key_a).await;
    assert!(
        resolved_a.is_some(),
        "Tenant A's key should resolve to a tenant"
    );
    assert_eq!(
        resolved_a.as_ref().unwrap().id,
        tenant_a_id,
        "Tenant A's key should resolve to tenant A's ID"
    );
    assert_eq!(resolved_a.unwrap().name, "Resolver Tenant A");

    // Resolve tenant B's key
    let resolved_b = resolver.resolve(&key_b).await;
    assert!(
        resolved_b.is_some(),
        "Tenant B's key should resolve to a tenant"
    );
    assert_eq!(
        resolved_b.as_ref().unwrap().id,
        tenant_b_id,
        "Tenant B's key should resolve to tenant B's ID"
    );
    assert_eq!(resolved_b.unwrap().name, "Resolver Tenant B");

    // Cleanup
    sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(tenant_a_id)
        .execute(&pool)
        .await
        .expect("cleanup A");
    sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(tenant_b_id)
        .execute(&pool)
        .await
        .expect("cleanup B");
}

#[tokio::test]
async fn tenant_resolver_keys_do_not_cross_resolve() {
    let pool = common::dev_pool().await;

    let (tenant_a_id, key_a) = insert_tenant(&pool, "CrossCheck Tenant A").await;
    let (tenant_b_id, key_b) = insert_tenant(&pool, "CrossCheck Tenant B").await;

    let resolver = TenantResolver::new(pool.clone());

    // Key A must NOT resolve to tenant B
    let resolved_a = resolver.resolve(&key_a).await;
    assert!(resolved_a.is_some(), "Key A should resolve");
    assert_ne!(
        resolved_a.unwrap().id,
        tenant_b_id,
        "Key A must NOT resolve to tenant B"
    );

    // Key B must NOT resolve to tenant A
    let resolved_b = resolver.resolve(&key_b).await;
    assert!(resolved_b.is_some(), "Key B should resolve");
    assert_ne!(
        resolved_b.unwrap().id,
        tenant_a_id,
        "Key B must NOT resolve to tenant A"
    );

    // A random key should not resolve to any tenant
    let bogus = resolver.resolve("completely-invalid-key-xyz").await;
    assert!(
        bogus.is_none(),
        "A random key must not resolve to any tenant"
    );

    // Cleanup
    sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(tenant_a_id)
        .execute(&pool)
        .await
        .expect("cleanup A");
    sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(tenant_b_id)
        .execute(&pool)
        .await
        .expect("cleanup B");
}
