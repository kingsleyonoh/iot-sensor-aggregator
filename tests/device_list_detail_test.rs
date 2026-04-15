//! Device list and detail endpoint tests — GET /api/devices, GET /api/devices/:id.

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

// === GET /api/devices — lists tenant devices ===

#[tokio::test]
async fn list_devices_returns_tenant_devices() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "List Devices Tenant").await;

    for i in 1..=2 {
        sqlx::query(
            "INSERT INTO devices (id, tenant_id, name, device_type) \
             VALUES ($1, $2, $3, 'sensor')",
        )
        .bind(Uuid::new_v4())
        .bind(tenant_id)
        .bind(format!("Device {i}"))
        .execute(&pool)
        .await
        .unwrap();
    }

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .uri("/api/devices")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    let data = json["data"].as_array().unwrap();
    assert_eq!(data.len(), 2);

    cleanup(&pool, tenant_id).await;
}

// === GET /api/devices — empty list returns [] ===

#[tokio::test]
async fn list_devices_empty_returns_empty_array() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Empty Devices Tenant").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .uri("/api/devices")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    let data = json["data"].as_array().unwrap();
    assert!(data.is_empty());

    cleanup(&pool, tenant_id).await;
}

// === GET /api/devices — pagination works ===

#[tokio::test]
async fn list_devices_pagination_works() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Paginated Tenant").await;

    for i in 1..=3 {
        sqlx::query(
            "INSERT INTO devices (id, tenant_id, name, device_type, created_at) \
             VALUES ($1, $2, $3, 'sensor', NOW() - $4 * INTERVAL '1 minute')",
        )
        .bind(Uuid::new_v4())
        .bind(tenant_id)
        .bind(format!("Page Device {i}"))
        .bind(i)
        .execute(&pool)
        .await
        .unwrap();
    }

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .uri("/api/devices?page_size=2")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    let data = json["data"].as_array().unwrap();
    assert_eq!(data.len(), 2, "First page should have 2 items");
    assert!(json["cursor"].is_string(), "Should have cursor for next page");

    let cursor = json["cursor"].as_str().unwrap();
    let (_state2, app2) = build_app(pool.clone());

    let req2 = Request::builder()
        .uri(format!("/api/devices?page_size=2&cursor={cursor}"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp2 = app2.oneshot(req2).await.unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);

    let resp_body2 = resp2.into_body().collect().await.unwrap().to_bytes();
    let json2: serde_json::Value = serde_json::from_slice(&resp_body2).unwrap();
    let data2 = json2["data"].as_array().unwrap();
    assert_eq!(data2.len(), 1, "Second page should have 1 item");

    cleanup(&pool, tenant_id).await;
}

// === GET /api/devices/:id — returns device with latest readings ===

#[tokio::test]
async fn get_device_returns_device_with_latest_readings() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Detail Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Detail Sensor', 'temperature_sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO readings (time, tenant_id, device_id, metric, value, unit) VALUES \
         (NOW() - INTERVAL '2 minutes', $1, $2, 'temperature', 22.5, 'C'), \
         (NOW() - INTERVAL '1 minute', $1, $2, 'temperature', 23.0, 'C'), \
         (NOW() - INTERVAL '2 minutes', $1, $2, 'humidity', 60.0, '%'), \
         (NOW() - INTERVAL '1 minute', $1, $2, 'humidity', 62.5, '%')",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .uri(format!("/api/devices/{device_id}"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();

    assert_eq!(json["device"]["id"], device_id.to_string());
    assert_eq!(json["device"]["name"], "Detail Sensor");

    let readings = json["latest_readings"].as_array().unwrap();
    assert_eq!(readings.len(), 2, "Should have 2 distinct metrics");

    let temp = readings.iter().find(|r| r["metric"] == "temperature").unwrap();
    assert_eq!(temp["value"], 23.0);

    let humidity = readings.iter().find(|r| r["metric"] == "humidity").unwrap();
    assert_eq!(humidity["value"], 62.5);

    cleanup(&pool, tenant_id).await;
}

// === GET /api/devices/:id — wrong tenant returns 404 ===

#[tokio::test]
async fn get_device_wrong_tenant_returns_404() {
    let pool = common::dev_pool().await;
    let (tenant_a_id, _key_a) = insert_test_tenant(&pool, "Tenant A Isolation").await;
    let (tenant_b_id, key_b) = insert_test_tenant(&pool, "Tenant B Isolation").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'A-only device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_a_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .uri(format!("/api/devices/{device_id}"))
        .header("X-API-Key", &key_b)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["error"]["code"], "DEVICE_NOT_FOUND");

    cleanup(&pool, tenant_a_id).await;
    cleanup(&pool, tenant_b_id).await;
}
