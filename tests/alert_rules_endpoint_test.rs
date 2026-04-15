//! Alert rule CRUD endpoint tests — POST, PUT /api/alert-rules.
//!
//! Tests: successful creation, invalid condition_type rejected,
//! missing required fields, successful update, wrong tenant 404.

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
// POST /api/alert-rules — successful creation returns 201
// ===================================================================

#[tokio::test]
async fn create_alert_rule_returns_201() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Rule Create Tenant").await;

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({
        "metric": "temperature",
        "condition_type": "above_threshold",
        "threshold_value": 50.0,
        "severity": "critical",
        "window_minutes": 30,
        "cooldown_minutes": 10
    });

    let req = Request::builder()
        .method("POST")
        .uri("/api/alert-rules")
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert!(json["id"].is_string(), "must include id");
    assert_eq!(json["metric"], "temperature");
    assert_eq!(json["condition_type"], "above_threshold");
    assert_eq!(json["threshold_value"], 50.0);
    assert_eq!(json["severity"], "critical");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// POST /api/alert-rules — invalid condition_type returns 400
// ===================================================================

#[tokio::test]
async fn create_alert_rule_invalid_condition_type_returns_400() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Rule Bad CondType Tenant").await;

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({
        "metric": "temperature",
        "condition_type": "invalid_condition",
        "threshold_value": 50.0
    });

    let req = Request::builder()
        .method("POST")
        .uri("/api/alert-rules")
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

// ===================================================================
// POST /api/alert-rules — missing required fields returns 400
// ===================================================================

#[tokio::test]
async fn create_alert_rule_missing_fields_returns_400() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Rule Missing Fields Tenant").await;

    let (_state, app) = build_app(pool.clone());

    // Missing metric and threshold_value
    let body = serde_json::json!({
        "condition_type": "above_threshold"
    });

    let req = Request::builder()
        .method("POST")
        .uri("/api/alert-rules")
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/alert-rules/:id — successful update returns 200
// ===================================================================

#[tokio::test]
async fn update_alert_rule_returns_200() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Rule Update Tenant").await;

    // Insert a rule directly
    let rule_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alert_rules (id, tenant_id, metric, condition_type, threshold_value, severity) \
         VALUES ($1, $2, 'temperature', 'above_threshold', 50.0, 'warning')",
    )
    .bind(rule_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .expect("insert rule failed");

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({
        "threshold_value": 75.0,
        "severity": "critical"
    });

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/alert-rules/{rule_id}"))
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["threshold_value"], 75.0);
    assert_eq!(json["severity"], "critical");
    // Original values should be preserved
    assert_eq!(json["metric"], "temperature");
    assert_eq!(json["condition_type"], "above_threshold");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// PUT /api/alert-rules/:id — wrong tenant returns 404
// ===================================================================

#[tokio::test]
async fn update_alert_rule_wrong_tenant_returns_404() {
    let pool = common::dev_pool().await;
    let (tenant_a_id, _api_key_a) = insert_test_tenant(&pool, "Rule Owner Tenant").await;
    let (tenant_b_id, api_key_b) = insert_test_tenant(&pool, "Rule Intruder Tenant").await;

    // Insert a rule owned by tenant A
    let rule_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alert_rules (id, tenant_id, metric, condition_type, threshold_value, severity) \
         VALUES ($1, $2, 'temperature', 'above_threshold', 50.0, 'warning')",
    )
    .bind(rule_id)
    .bind(tenant_a_id)
    .execute(&pool)
    .await
    .expect("insert rule failed");

    let (_state, app) = build_app(pool.clone());

    // Tenant B tries to update tenant A's rule
    let body = serde_json::json!({
        "threshold_value": 99.0
    });

    let req = Request::builder()
        .method("PUT")
        .uri(format!("/api/alert-rules/{rule_id}"))
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key_b)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["error"]["code"], "RULE_NOT_FOUND");

    cleanup(&pool, tenant_a_id).await;
    cleanup(&pool, tenant_b_id).await;
}

// ===================================================================
// POST /api/alert-rules — with device_id returns 201
// ===================================================================

#[tokio::test]
async fn create_alert_rule_with_device_id_returns_201() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Rule DeviceScope Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Scoped Device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .expect("insert device failed");

    let (_state, app) = build_app(pool.clone());

    let body = serde_json::json!({
        "metric": "humidity",
        "condition_type": "below_threshold",
        "threshold_value": 20.0,
        "device_id": device_id.to_string()
    });

    let req = Request::builder()
        .method("POST")
        .uri("/api/alert-rules")
        .header("Content-Type", "application/json")
        .header("X-API-Key", &api_key)
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["device_id"], device_id.to_string());
    assert_eq!(json["condition_type"], "below_threshold");

    cleanup(&pool, tenant_id).await;
}
