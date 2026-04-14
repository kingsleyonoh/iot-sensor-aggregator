//! Device update endpoint tests — PUT /api/devices/:id.
//!
//! Tests: successful update, cannot change tenant_id, wrong tenant 404.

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
// PUT /api/devices/:id — successful update
// ===================================================================

#[tokio::test]
async fn update_device_returns_200() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Update Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type, location) \
         VALUES ($1, $2, 'Old Name', 'sensor', 'Old Location')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({
        "name": "New Name",
        "location": "New Location"
    });

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/devices/{device_id}"))
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["name"], "New Name");
    assert_eq!(json["location"], "New Location");
    assert_eq!(json["device_type"], "sensor");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/devices/:id — cannot change tenant_id
// ===================================================================

#[tokio::test]
async fn update_device_cannot_change_tenant_id() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Immutable Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Immutable Device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    let other_tenant_id = Uuid::new_v4();
    let body = serde_json::json!({
        "tenant_id": other_tenant_id.to_string(),
        "name": "Still Mine"
    });

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/devices/{device_id}"))
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Verify tenant_id unchanged in DB
    let row: (Uuid,) =
        sqlx::query_as("SELECT tenant_id FROM devices WHERE id = $1")
            .bind(device_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row.0, tenant_id, "tenant_id must not change via PUT");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/devices/:id — wrong tenant returns 404
// ===================================================================

#[tokio::test]
async fn update_device_wrong_tenant_returns_404() {
    let pool = common::dev_pool().await;
    let (tenant_a_id, _key_a) = insert_test_tenant(&pool, "Owner Tenant PUT").await;
    let (tenant_b_id, key_b) = insert_test_tenant(&pool, "Other Tenant PUT").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'A-device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_a_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({ "name": "Hacked" });

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/devices/{device_id}"))
        .header("Content-Type", "application/json")
        .header("X-API-Key", &key_b)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    cleanup(&pool, tenant_a_id).await;
    cleanup(&pool, tenant_b_id).await;
}
