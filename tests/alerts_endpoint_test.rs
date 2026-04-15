//! Alert history + acknowledge/resolve endpoint tests.
//!
//! Tests: list with filters, acknowledge open->acknowledged,
//! resolve transitions, already-resolved returns 409.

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

/// Insert a test device and alert rule, then insert an alert.
/// Returns (device_id, rule_id, alert_id).
async fn seed_alert(
    pool: &PgPool,
    tenant_id: Uuid,
    status: &str,
    severity: &str,
    metric: &str,
) -> (Uuid, Uuid, Uuid) {
    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Alert Test Device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(pool)
    .await
    .expect("insert device failed");

    let rule_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alert_rules (id, tenant_id, device_id, metric, condition_type, threshold_value, severity) \
         VALUES ($1, $2, $3, $4, 'above_threshold', 50.0, $5)",
    )
    .bind(rule_id)
    .bind(tenant_id)
    .bind(device_id)
    .bind(metric)
    .bind(severity)
    .execute(pool)
    .await
    .expect("insert alert rule failed");

    let alert_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alerts (id, tenant_id, rule_id, device_id, metric, value, threshold, severity, status) \
         VALUES ($1, $2, $3, $4, $5, 75.0, 50.0, $6, $7)",
    )
    .bind(alert_id)
    .bind(tenant_id)
    .bind(rule_id)
    .bind(device_id)
    .bind(metric)
    .bind(severity)
    .bind(status)
    .execute(pool)
    .await
    .expect("insert alert failed");

    (device_id, rule_id, alert_id)
}

/// Helper: cleanup all test data for a tenant.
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
// GET /api/alerts — list returns 200 with data
// ===================================================================

#[tokio::test]
async fn list_alerts_returns_200() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Alert List Tenant").await;
    let (_device_id, _rule_id, _alert_id) =
        seed_alert(&pool, tenant_id, "open", "warning", "temperature").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("GET")
        .uri("/api/alerts")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let data = json["data"].as_array().expect("data must be an array");
    assert!(!data.is_empty(), "should return at least one alert");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// GET /api/alerts?status=open — filter by status
// ===================================================================

#[tokio::test]
async fn list_alerts_filter_by_status() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Alert Status Filter Tenant").await;
    seed_alert(&pool, tenant_id, "open", "warning", "temperature").await;
    seed_alert(&pool, tenant_id, "resolved", "warning", "humidity").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("GET")
        .uri("/api/alerts?status=open")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let data = json["data"].as_array().expect("data must be an array");

    // All returned alerts must have status=open
    for alert in data {
        assert_eq!(alert["status"], "open", "expected only open alerts");
    }

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// GET /api/alerts?severity=critical — filter by severity
// ===================================================================

#[tokio::test]
async fn list_alerts_filter_by_severity() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Alert Severity Filter Tenant").await;
    seed_alert(&pool, tenant_id, "open", "critical", "temperature").await;
    seed_alert(&pool, tenant_id, "open", "warning", "humidity").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("GET")
        .uri("/api/alerts?severity=critical")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let data = json["data"].as_array().expect("data must be an array");

    for alert in data {
        assert_eq!(alert["severity"], "critical", "expected only critical alerts");
    }

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// GET /api/alerts — pagination returns cursor
// ===================================================================

#[tokio::test]
async fn list_alerts_pagination() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Alert Pagination Tenant").await;

    // Seed 3 alerts
    for i in 0..3 {
        seed_alert(
            &pool,
            tenant_id,
            "open",
            "warning",
            &format!("metric_{i}"),
        )
        .await;
    }

    let (_state, app) = build_app(pool.clone());

    // Request page_size=2 to force pagination
    let req = Request::builder()
        .method("GET")
        .uri("/api/alerts?page_size=2")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let data = json["data"].as_array().expect("data must be an array");
    assert_eq!(data.len(), 2, "page should have exactly 2 items");
    assert!(json["cursor"].is_string(), "should have a next cursor");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/alerts/:id/acknowledge — open -> acknowledged
// ===================================================================

#[tokio::test]
async fn acknowledge_open_alert_returns_200() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Ack Open Tenant").await;
    let (_device_id, _rule_id, alert_id) =
        seed_alert(&pool, tenant_id, "open", "warning", "temperature").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/alerts/{alert_id}/acknowledge"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "acknowledged");
    assert!(json["acknowledged_at"].is_string(), "should have acknowledged_at");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/alerts/:id/acknowledge — resolved -> 409
// ===================================================================

#[tokio::test]
async fn acknowledge_resolved_alert_returns_409() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Ack Resolved Tenant").await;
    let (_device_id, _rule_id, alert_id) =
        seed_alert(&pool, tenant_id, "resolved", "warning", "temperature").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/alerts/{alert_id}/acknowledge"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["error"]["code"], "ALERT_ALREADY_RESOLVED");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/alerts/:id/resolve — open -> resolved
// ===================================================================

#[tokio::test]
async fn resolve_open_alert_returns_200() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Resolve Open Tenant").await;
    let (_device_id, _rule_id, alert_id) =
        seed_alert(&pool, tenant_id, "open", "warning", "temperature").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/alerts/{alert_id}/resolve"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "resolved");
    assert!(json["resolved_at"].is_string(), "should have resolved_at");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/alerts/:id/resolve — acknowledged -> resolved
// ===================================================================

#[tokio::test]
async fn resolve_acknowledged_alert_returns_200() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Resolve Ack Tenant").await;
    let (_device_id, _rule_id, alert_id) =
        seed_alert(&pool, tenant_id, "acknowledged", "warning", "temperature").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/alerts/{alert_id}/resolve"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "resolved");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/alerts/:id/resolve — already resolved -> 409
// ===================================================================

#[tokio::test]
async fn resolve_already_resolved_returns_409() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Resolve Resolved Tenant").await;
    let (_device_id, _rule_id, alert_id) =
        seed_alert(&pool, tenant_id, "resolved", "warning", "temperature").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/alerts/{alert_id}/resolve"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CONFLICT);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["error"]["code"], "ALERT_ALREADY_RESOLVED");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/alerts/:id/acknowledge — nonexistent alert -> 404
// ===================================================================

#[tokio::test]
async fn acknowledge_nonexistent_alert_returns_404() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Ack Missing Tenant").await;
    let fake_id = Uuid::new_v4();

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/alerts/{fake_id}/acknowledge"))
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["error"]["code"], "ALERT_NOT_FOUND");

    cleanup(&pool, tenant_id).await;
}
