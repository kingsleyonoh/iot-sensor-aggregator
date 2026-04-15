//! Integration tests: API endpoints with auth middleware.
//! Verifies full request/response cycle with API key auth.

mod common;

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

async fn tenant(pool: &PgPool, name: &str) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let key = format!("iot_sk_test_{}", Uuid::new_v4());
    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default().hash_password(key.as_bytes(), &salt).expect("hash").to_string();
    let prefix = common::api_key_prefix(&key);
    sqlx::query("INSERT INTO tenants (id,name,api_key_hash,api_key_prefix,is_active) VALUES ($1,$2,$3,$4,true)")
        .bind(id).bind(name).bind(&hash).bind(&prefix).execute(pool).await.expect("ins tenant");
    (id, key)
}

fn app(pool: PgPool) -> axum::Router {
    let r = TenantResolver::new(pool.clone());
    let s = common::test_app_state(pool, r);
    s.set_start_time(Instant::now());
    api::router(s, common::test_prom_handle())
}

async fn cleanup(pool: &PgPool, tid: Uuid) {
    for q in &[
        "DELETE FROM alerts WHERE tenant_id=$1",
        "DELETE FROM alert_rules WHERE tenant_id=$1",
        "DELETE FROM readings WHERE tenant_id=$1",
        "DELETE FROM devices WHERE tenant_id=$1",
        "DELETE FROM tenants WHERE id=$1",
    ] { sqlx::query(q).bind(tid).execute(pool).await.ok(); }
}

// ── Auth enforcement: 401 for protected endpoints ───────────────

#[tokio::test]
async fn devices_without_auth_401() {
    let pool = common::dev_pool().await;
    let req = Request::builder().method("GET").uri("/api/devices")
        .body(Body::empty()).unwrap();
    assert_eq!(app(pool).oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn devices_invalid_key_401() {
    let pool = common::dev_pool().await;
    let req = Request::builder().method("GET").uri("/api/devices")
        .header("X-API-Key","bogus_key_12345").body(Body::empty()).unwrap();
    assert_eq!(app(pool).oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn alerts_without_auth_401() {
    let pool = common::dev_pool().await;
    let req = Request::builder().method("GET").uri("/api/alerts")
        .body(Body::empty()).unwrap();
    assert_eq!(app(pool).oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn readings_without_auth_401() {
    let pool = common::dev_pool().await;
    let req = Request::builder().method("GET").uri("/api/readings")
        .body(Body::empty()).unwrap();
    assert_eq!(app(pool).oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn alert_rules_without_auth_401() {
    let pool = common::dev_pool().await;
    let req = Request::builder().method("GET").uri("/api/alert-rules")
        .body(Body::empty()).unwrap();
    assert_eq!(app(pool).oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn health_is_public_no_auth_needed() {
    let pool = common::dev_pool().await;
    let req = Request::builder().method("GET").uri("/api/health")
        .body(Body::empty()).unwrap();
    let resp = app(pool).oneshot(req).await.unwrap();
    // Health endpoint is public (not 401). Status may be 200 or 503
    // depending on NATS connectivity -- but it must NOT be 401.
    assert_ne!(resp.status(), StatusCode::UNAUTHORIZED,
        "health endpoint should be public, not require auth");
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(j["status"].is_string(), "health response should have status field");
}

// ── Auth success: valid key returns 200 ─────────────────────────

#[tokio::test]
async fn devices_with_auth_200() {
    let pool = common::dev_pool().await;
    let (tid, key) = tenant(&pool, "AuthOK Dev").await;
    let req = Request::builder().method("GET").uri("/api/devices")
        .header("X-API-Key",&key).body(Body::empty()).unwrap();
    assert_eq!(app(pool.clone()).oneshot(req).await.unwrap().status(), StatusCode::OK);
    cleanup(&pool, tid).await;
}

// ── Full CRUD cycle with auth ───────────────────────────────────

#[tokio::test]
async fn device_crud_with_auth() {
    let pool = common::dev_pool().await;
    let (tid, key) = tenant(&pool, "AuthCRUD Dev").await;

    // Create
    let b = serde_json::json!({"name":"Auth Sensor","device_type":"sensor"});
    let req = Request::builder().method("POST").uri("/api/devices")
        .header("Content-Type","application/json").header("X-API-Key",&key)
        .body(Body::from(serde_json::to_vec(&b).unwrap())).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let dev_id = j["id"].as_str().unwrap();

    // List contains created device
    let req = Request::builder().method("GET").uri("/api/devices")
        .header("X-API-Key",&key).body(Body::empty()).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(j["data"].as_array().unwrap().iter().any(|d| d["id"].as_str() == Some(dev_id)));

    // Get by ID
    let req = Request::builder().method("GET").uri(format!("/api/devices/{dev_id}"))
        .header("X-API-Key",&key).body(Body::empty()).unwrap();
    assert_eq!(app(pool.clone()).oneshot(req).await.unwrap().status(), StatusCode::OK);

    cleanup(&pool, tid).await;
}

#[tokio::test]
async fn alert_rule_full_lifecycle_with_auth() {
    let pool = common::dev_pool().await;
    let (tid, key) = tenant(&pool, "AuthCRUD Rule").await;

    // Create rule
    let b = serde_json::json!({"metric":"humidity","condition_type":"above_threshold","threshold_value":80.0,"severity":"critical"});
    let req = Request::builder().method("POST").uri("/api/alert-rules")
        .header("Content-Type","application/json").header("X-API-Key",&key)
        .body(Body::from(serde_json::to_vec(&b).unwrap())).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let rid = j["id"].as_str().unwrap().to_string();

    // List rules
    let req = Request::builder().method("GET").uri("/api/alert-rules")
        .header("X-API-Key",&key).body(Body::empty()).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(j["data"].as_array().unwrap().iter().any(|r| r["id"].as_str() == Some(&rid)));

    // Update rule
    let b = serde_json::json!({"threshold_value":90.0});
    let req = Request::builder().method("PUT").uri(format!("/api/alert-rules/{rid}"))
        .header("Content-Type","application/json").header("X-API-Key",&key)
        .body(Body::from(serde_json::to_vec(&b).unwrap())).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(j["threshold_value"], 90.0);

    // Delete rule
    let req = Request::builder().method("DELETE").uri(format!("/api/alert-rules/{rid}"))
        .header("X-API-Key",&key).body(Body::empty()).unwrap();
    assert_eq!(app(pool.clone()).oneshot(req).await.unwrap().status(), StatusCode::OK);

    cleanup(&pool, tid).await;
}
