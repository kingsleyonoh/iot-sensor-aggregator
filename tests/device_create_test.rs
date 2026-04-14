//! Device creation endpoint tests — POST /api/devices.
//!
//! Tests: successful creation, missing required fields, optional fields.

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
// POST /api/devices — successful creation returns 201
// ===================================================================

#[tokio::test]
async fn create_device_returns_201() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Device Create Tenant").await;

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({
        "name": "Temperature Sensor A",
        "device_type": "temperature_sensor",
        "location": "Building 1, Floor 2",
        "metadata": { "firmware": "v1.2" }
    });

    let req = Request::builder()
        .method("POST")
        .uri("/api/devices")
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();

    assert!(json["id"].is_string(), "Response must include 'id'");
    assert_eq!(json["name"], "Temperature Sensor A");
    assert_eq!(json["device_type"], "temperature_sensor");
    assert_eq!(json["location"], "Building 1, Floor 2");
    assert_eq!(json["metadata"]["firmware"], "v1.2");
    assert_eq!(json["enabled"], true);
    assert!(json["created_at"].is_string());

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// POST /api/devices — missing required fields returns 400
// ===================================================================

#[tokio::test]
async fn create_device_missing_name_returns_400() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Validation Tenant").await;

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({
        "device_type": "temperature_sensor"
    });

    let req = Request::builder()
        .method("POST")
        .uri("/api/devices")
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["error"]["code"], "VALIDATION_ERROR");

    cleanup(&pool, tenant_id).await;
}

#[tokio::test]
async fn create_device_missing_device_type_returns_400() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Validation Tenant 2").await;

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({
        "name": "Sensor X"
    });

    let req = Request::builder()
        .method("POST")
        .uri("/api/devices")
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// POST /api/devices — optional fields can be omitted
// ===================================================================

#[tokio::test]
async fn create_device_with_only_required_fields() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Minimal Device Tenant").await;

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({
        "name": "Bare Sensor",
        "device_type": "humidity_sensor"
    });

    let req = Request::builder()
        .method("POST")
        .uri("/api/devices")
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["name"], "Bare Sensor");
    assert_eq!(json["device_type"], "humidity_sensor");
    assert!(json["location"].is_null());

    cleanup(&pool, tenant_id).await;
}
