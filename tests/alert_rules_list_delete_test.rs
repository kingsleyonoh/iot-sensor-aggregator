//! Tests for GET /api/alert-rules (list) and DELETE /api/alert-rules/:id.
//!
//! Covers: list returns rules, empty list returns [], delete removes rule,
//! delete preserves existing alerts, delete wrong tenant returns 404.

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

async fn insert_test_tenant(pool: &PgPool, name: &str) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let raw_key = format!("iot_sk_test_{}", Uuid::new_v4());
    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default()
        .hash_password(raw_key.as_bytes(), &salt)
        .expect("hash failed")
        .to_string();
    let prefix = common::api_key_prefix(&raw_key);
    sqlx::query("INSERT INTO tenants (id, name, api_key_hash, api_key_prefix, is_active) VALUES ($1,$2,$3,$4,true)")
        .bind(id).bind(name).bind(&hash).bind(&prefix)
        .execute(pool).await.expect("insert tenant");
    (id, raw_key)
}

fn build_app(pool: PgPool) -> axum::Router {
    let resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, resolver);
    state.set_start_time(Instant::now());
    api::router(state, common::test_prom_handle())
}

async fn cleanup(pool: &PgPool, tenant_id: Uuid) {
    sqlx::query("DELETE FROM alerts WHERE tenant_id = $1").bind(tenant_id).execute(pool).await.ok();
    sqlx::query("DELETE FROM alert_rules WHERE tenant_id = $1").bind(tenant_id).execute(pool).await.ok();
    sqlx::query("DELETE FROM devices WHERE tenant_id = $1").bind(tenant_id).execute(pool).await.ok();
    sqlx::query("DELETE FROM tenants WHERE id = $1").bind(tenant_id).execute(pool).await.ok();
}

// ===================================================================
// GET /api/alert-rules — returns tenant's rules
// ===================================================================

#[tokio::test]
async fn list_alert_rules_returns_tenant_rules() {
    let pool = common::dev_pool().await;
    let (tid, key) = insert_test_tenant(&pool, "ListRules Tenant").await;

    // Seed two rules
    for metric in &["temperature", "humidity"] {
        sqlx::query(
            "INSERT INTO alert_rules (id, tenant_id, metric, condition_type, threshold_value, severity) \
             VALUES ($1, $2, $3, 'above_threshold', 50.0, 'warning')",
        )
        .bind(Uuid::new_v4()).bind(tid).bind(metric)
        .execute(&pool).await.expect("insert rule");
    }

    let app = build_app(pool.clone());
    let req = Request::builder()
        .method("GET").uri("/api/alert-rules")
        .header("X-API-Key", &key)
        .body(Body::empty()).unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let data = json["data"].as_array().expect("data must be array");
    assert_eq!(data.len(), 2, "should return exactly 2 rules");

    // Verify rule fields are present
    for rule in data {
        assert!(rule["id"].is_string());
        assert!(rule["metric"].is_string());
        assert_eq!(rule["condition_type"], "above_threshold");
    }

    cleanup(&pool, tid).await;
}

// ===================================================================
// GET /api/alert-rules — empty tenant returns empty array
// ===================================================================

#[tokio::test]
async fn list_alert_rules_empty_returns_empty_array() {
    let pool = common::dev_pool().await;
    let (tid, key) = insert_test_tenant(&pool, "EmptyRules Tenant").await;

    let app = build_app(pool.clone());
    let req = Request::builder()
        .method("GET").uri("/api/alert-rules")
        .header("X-API-Key", &key)
        .body(Body::empty()).unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let data = json["data"].as_array().expect("data must be array");
    assert!(data.is_empty(), "empty tenant should return []");

    cleanup(&pool, tid).await;
}

// ===================================================================
// GET /api/alert-rules — no auth returns 401
// ===================================================================

#[tokio::test]
async fn list_alert_rules_no_auth_returns_401() {
    let pool = common::dev_pool().await;
    let app = build_app(pool);

    let req = Request::builder()
        .method("GET").uri("/api/alert-rules")
        .body(Body::empty()).unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

// ===================================================================
// DELETE /api/alert-rules/:id — rule deleted successfully
// ===================================================================

#[tokio::test]
async fn delete_alert_rule_returns_200() {
    let pool = common::dev_pool().await;
    let (tid, key) = insert_test_tenant(&pool, "DeleteRule Tenant").await;

    let rule_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alert_rules (id, tenant_id, metric, condition_type, threshold_value, severity) \
         VALUES ($1, $2, 'temperature', 'above_threshold', 50.0, 'warning')",
    )
    .bind(rule_id).bind(tid)
    .execute(&pool).await.expect("insert rule");

    let app = build_app(pool.clone());
    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/api/alert-rules/{rule_id}"))
        .header("X-API-Key", &key)
        .body(Body::empty()).unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["deleted"], true);

    // Verify rule is gone from DB
    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM alert_rules WHERE id = $1")
        .bind(rule_id).fetch_one(&pool).await.unwrap();
    assert_eq!(count.0, 0, "rule should be deleted from DB");

    cleanup(&pool, tid).await;
}

// ===================================================================
// DELETE /api/alert-rules/:id — existing alerts preserved
// ===================================================================

#[tokio::test]
async fn delete_alert_rule_preserves_existing_alerts() {
    let pool = common::dev_pool().await;
    let (tid, key) = insert_test_tenant(&pool, "DeletePreserve Tenant").await;

    // Create device and rule
    let device_id = Uuid::new_v4();
    sqlx::query("INSERT INTO devices (id, tenant_id, name, device_type) VALUES ($1,$2,'Dev','sensor')")
        .bind(device_id).bind(tid).execute(&pool).await.expect("insert device");

    let rule_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alert_rules (id, tenant_id, device_id, metric, condition_type, threshold_value, severity) \
         VALUES ($1, $2, $3, 'temperature', 'above_threshold', 50.0, 'warning')",
    )
    .bind(rule_id).bind(tid).bind(device_id)
    .execute(&pool).await.expect("insert rule");

    // Create an alert referencing this rule
    let alert_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alerts (id, tenant_id, rule_id, device_id, metric, value, threshold, severity, status) \
         VALUES ($1, $2, $3, $4, 'temperature', 75.0, 50.0, 'warning', 'open')",
    )
    .bind(alert_id).bind(tid).bind(rule_id).bind(device_id)
    .execute(&pool).await.expect("insert alert");

    // Delete the rule
    let app = build_app(pool.clone());
    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/api/alert-rules/{rule_id}"))
        .header("X-API-Key", &key)
        .body(Body::empty()).unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Alert should still exist with rule_id set to NULL
    let row: (Option<Uuid>,) = sqlx::query_as(
        "SELECT rule_id FROM alerts WHERE id = $1",
    )
    .bind(alert_id).fetch_one(&pool).await.expect("alert must still exist");
    assert!(row.0.is_none(), "alert's rule_id should be NULL after rule deletion");

    // Verify alert count unchanged
    let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM alerts WHERE id = $1")
        .bind(alert_id).fetch_one(&pool).await.unwrap();
    assert_eq!(count.0, 1, "alert should still exist");

    cleanup(&pool, tid).await;
}

// ===================================================================
// DELETE /api/alert-rules/:id — wrong tenant returns 404
// ===================================================================

#[tokio::test]
async fn delete_alert_rule_wrong_tenant_returns_404() {
    let pool = common::dev_pool().await;
    let (tid_a, _) = insert_test_tenant(&pool, "DeleteOwner Tenant").await;
    let (tid_b, key_b) = insert_test_tenant(&pool, "DeleteIntruder Tenant").await;

    let rule_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alert_rules (id, tenant_id, metric, condition_type, threshold_value, severity) \
         VALUES ($1, $2, 'temperature', 'above_threshold', 50.0, 'warning')",
    )
    .bind(rule_id).bind(tid_a)
    .execute(&pool).await.expect("insert rule");

    let app = build_app(pool.clone());
    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/api/alert-rules/{rule_id}"))
        .header("X-API-Key", &key_b)
        .body(Body::empty()).unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    cleanup(&pool, tid_a).await;
    cleanup(&pool, tid_b).await;
}

// ===================================================================
// DELETE /api/alert-rules/:id — nonexistent returns 404
// ===================================================================

#[tokio::test]
async fn delete_alert_rule_nonexistent_returns_404() {
    let pool = common::dev_pool().await;
    let (tid, key) = insert_test_tenant(&pool, "DeleteMissing Tenant").await;

    let app = build_app(pool.clone());
    let req = Request::builder()
        .method("DELETE")
        .uri(format!("/api/alert-rules/{}", Uuid::new_v4()))
        .header("X-API-Key", &key)
        .body(Body::empty()).unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    cleanup(&pool, tid).await;
}
