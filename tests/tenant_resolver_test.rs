//! TenantResolver tests — cache hit, cache miss + DB lookup, expired TTL,
//! invalid key, inactive tenant.
//!
//! Uses `dev_pool()` to test against the local TimescaleDB instance.

mod common;

use argon2::password_hash::SaltString;
use argon2::{Argon2, PasswordHasher};
use sqlx::PgPool;
use uuid::Uuid;

use iot_sensor_aggregator::shared::tenant::TenantResolver;

/// Helper: hash a raw API key with argon2 for test tenant insertion.
fn hash_api_key(raw_key: &str) -> String {
    let salt = SaltString::from_b64("dGVzdHNhbHRmb3J0ZXN0").unwrap();
    let argon2 = Argon2::default();
    argon2
        .hash_password(raw_key.as_bytes(), &salt)
        .unwrap()
        .to_string()
}

/// Helper: insert a test tenant into the DB, returning its UUID.
async fn insert_test_tenant(
    pool: &PgPool,
    name: &str,
    raw_key: &str,
    api_key_hash: &str,
    is_active: bool,
) -> Uuid {
    let id = Uuid::new_v4();
    let prefix = common::api_key_prefix(raw_key);
    sqlx::query(
        "INSERT INTO tenants (id, name, api_key_hash, api_key_prefix, is_active) \
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(id)
    .bind(name)
    .bind(api_key_hash)
    .bind(&prefix)
    .bind(is_active)
    .execute(pool)
    .await
    .expect("Failed to insert test tenant");
    id
}

/// Helper: clean up a test tenant by ID.
async fn cleanup_tenant(pool: &PgPool, id: Uuid) {
    sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await
        .expect("Failed to delete test tenant");
}

// ── Cache miss + DB lookup: valid key resolves to correct tenant ──

#[tokio::test]
async fn resolve_valid_key_returns_tenant() {
    let pool = common::dev_pool().await;
    let raw_key = format!("test-key-valid-{}", Uuid::new_v4());
    let hash = hash_api_key(&raw_key);
    let tenant_id = insert_test_tenant(&pool, "Test Tenant Valid", &raw_key, &hash, true).await;

    let resolver = TenantResolver::new(pool.clone());
    let result = resolver.resolve(&raw_key).await;

    assert!(result.is_some(), "Expected Some(Tenant) for valid key");
    let tenant = result.unwrap();
    assert_eq!(tenant.id, tenant_id);
    assert_eq!(tenant.name, "Test Tenant Valid");
    assert!(tenant.is_active);

    cleanup_tenant(&pool, tenant_id).await;
}

// ── Cache hit: second resolve uses cache (no DB) ──

#[tokio::test]
async fn resolve_cache_hit_returns_same_tenant() {
    let pool = common::dev_pool().await;
    let raw_key = format!("test-key-cache-{}", Uuid::new_v4());
    let hash = hash_api_key(&raw_key);
    let tenant_id = insert_test_tenant(&pool, "Test Cache Hit", &raw_key, &hash, true).await;

    let resolver = TenantResolver::new(pool.clone());

    // First call: cache miss -> DB lookup
    let first = resolver.resolve(&raw_key).await;
    assert!(first.is_some());

    // Second call: should be a cache hit
    let second = resolver.resolve(&raw_key).await;
    assert!(second.is_some());
    assert_eq!(second.unwrap().id, tenant_id);

    cleanup_tenant(&pool, tenant_id).await;
}

// ── Invalid key returns None ──

#[tokio::test]
async fn resolve_invalid_key_returns_none() {
    let pool = common::dev_pool().await;
    let resolver = TenantResolver::new(pool.clone());

    let result = resolver
        .resolve("totally-bogus-key-that-does-not-exist")
        .await;
    assert!(result.is_none(), "Expected None for invalid key");
}

// ── Inactive tenant returns None ──

#[tokio::test]
async fn resolve_inactive_tenant_returns_none() {
    let pool = common::dev_pool().await;
    let raw_key = format!("test-key-inactive-{}", Uuid::new_v4());
    let hash = hash_api_key(&raw_key);
    let tenant_id = insert_test_tenant(&pool, "Test Inactive", &raw_key, &hash, false).await;

    let resolver = TenantResolver::new(pool.clone());
    let result = resolver.resolve(&raw_key).await;

    assert!(result.is_none(), "Expected None for inactive tenant");

    cleanup_tenant(&pool, tenant_id).await;
}

// ── Expired TTL: after manual expiry, resolver re-queries DB ──

#[tokio::test]
async fn resolve_expired_cache_entry_re_queries_db() {
    let pool = common::dev_pool().await;
    let raw_key = format!("test-key-ttl-{}", Uuid::new_v4());
    let hash = hash_api_key(&raw_key);
    let tenant_id = insert_test_tenant(&pool, "Test TTL", &raw_key, &hash, true).await;

    let resolver = TenantResolver::new(pool.clone());

    // Populate cache
    let first = resolver.resolve(&raw_key).await;
    assert!(first.is_some());

    // Force cache expiry
    resolver.expire_all();

    // Should re-query DB and still resolve
    let second = resolver.resolve(&raw_key).await;
    assert!(second.is_some());
    assert_eq!(second.unwrap().id, tenant_id);

    cleanup_tenant(&pool, tenant_id).await;
}
