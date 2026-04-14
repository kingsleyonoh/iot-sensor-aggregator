//! Device soft-delete endpoint tests — DELETE /api/devices/:id.
//!
//! Tests: device disabled (enabled=false), readings preserved after delete,
//! wrong tenant returns 404, nonexistent device returns 404.

mod common;

use std::sync::Arc;
use std::time::Instant;

use argon2::password_hash::{SaltString, rand_core::OsRng};
use argon2::{Argon2, PasswordHasher};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use iot_sensor_aggregator::api;
use iot_sensor_aggregator::shared::tenant::TenantResolver;
use iot_sensor_aggregator::state::AppState;

/// Helper: insert a test tenant returning (id, plaintext_key).
async fn insert_test_tenant(pool: &PgPool, name: &str) -> (Uuid, String) {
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

    (id, raw_key)
}

/// Build app router with state.
fn build_app(pool: PgPool) -> (Arc<AppState>, axum::Router) {
    let resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, resolver);
    state.set_start_time(Instant::now());
    let app = api::router(state.clone(), common::test_prom_handle());
    (state, app)
}

/// Helper: cleanup all test data for a tenant.
async fn cleanup(pool: &PgPool, tenant_id: Uuid) {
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
// DELETE /api/devices/:id — device gets disabled (enabled=false)
// ===================================================================

#[tokio::test]
async fn delete_device_sets_enabled_false() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Delete Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Delete Me', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/api/devices/{device_id}"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["disabled"], true);

    // Verify device is disabled in DB
    let row: (bool,) =
        sqlx::query_as("SELECT enabled FROM devices WHERE id = $1")
            .bind(device_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!row.0, "Device should be disabled after DELETE");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// DELETE /api/devices/:id — readings are preserved
// ===================================================================

#[tokio::test]
async fn delete_device_preserves_readings() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Delete Readings Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Delete Readings Device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    // Insert a reading for this device
    sqlx::query(
        "INSERT INTO readings (time, tenant_id, device_id, metric, value, unit) \
         VALUES (NOW(), $1, $2, 'temperature', 25.0, 'celsius')",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/api/devices/{device_id}"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Verify readings still exist
    let count: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM readings WHERE device_id = $1 AND tenant_id = $2",
    )
    .bind(device_id)
    .bind(tenant_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(count.0 > 0, "Readings must be preserved after device delete");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// DELETE /api/devices/:id — wrong tenant returns 404
// ===================================================================

#[tokio::test]
async fn delete_device_wrong_tenant_returns_404() {
    let pool = common::dev_pool().await;
    let (tenant_a_id, _key_a) = insert_test_tenant(&pool, "Owner Tenant DEL").await;
    let (tenant_b_id, key_b) = insert_test_tenant(&pool, "Other Tenant DEL").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'A-device-del', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_a_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/api/devices/{device_id}"))
        .header("X-API-Key", &key_b)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    cleanup(&pool, tenant_a_id).await;
    cleanup(&pool, tenant_b_id).await;
}

// ===================================================================
// DELETE /api/devices/:id — nonexistent device returns 404
// ===================================================================

#[tokio::test]
async fn delete_nonexistent_device_returns_404() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Delete Nonexist Tenant").await;

    let (_state, app) = build_app(pool.clone());
    let fake_id = Uuid::new_v4();

    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/api/devices/{fake_id}"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    cleanup(&pool, tenant_id).await;
}
