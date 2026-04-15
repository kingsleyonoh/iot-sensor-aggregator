//! Tenant registration tests — POST /api/tenants/register.
//!
//! Tests: successful registration, disabled registration returns 403,
//! response contains unhashed key with iot_sk_ prefix, missing name
//! returns validation error.

mod common;

use std::time::Instant;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use iot_sensor_aggregator::api;
use iot_sensor_aggregator::shared::tenant::TenantResolver;

/// Build the app with registration enabled.
fn build_app_with_registration(pool: PgPool, enabled: bool) -> axum::Router {
    let resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, resolver);
    state.set_start_time(Instant::now());
    state.set_self_registration_enabled(enabled);
    api::router(state, common::test_prom_handle())
}

/// Helper: cleanup tenant by id.
async fn cleanup_tenant(pool: &PgPool, id: &str) {
    let uuid = Uuid::parse_str(id).expect("valid uuid");
    sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(uuid)
        .execute(pool)
        .await
        .expect("cleanup failed");
}

// ===================================================================
// Successful tenant registration returns 201 with id, name, apiKey
// ===================================================================

#[tokio::test]
async fn register_tenant_returns_201_with_api_key() {
    let pool = common::dev_pool().await;
    let app = build_app_with_registration(pool.clone(), true);

    let body = serde_json::json!({ "name": "My Solar Farm" });
    let req = Request::builder()
        .method("POST")
        .uri("/api/tenants/register")
        .header("Content-Type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();

    // Response must include id, name, apiKey
    assert!(json["id"].is_string(), "Response must include 'id'");
    assert_eq!(json["name"], "My Solar Farm");
    assert!(json["apiKey"].is_string(), "Response must include 'apiKey'");

    // API key must start with iot_sk_ prefix
    let api_key = json["apiKey"].as_str().unwrap();
    assert!(
        api_key.starts_with("iot_sk_"),
        "API key should start with 'iot_sk_', got: {api_key}"
    );

    // Cleanup
    let tenant_id = json["id"].as_str().unwrap();
    cleanup_tenant(&pool, tenant_id).await;
}

// ===================================================================
// API key can be used to authenticate after registration
// ===================================================================

#[tokio::test]
async fn registered_tenant_api_key_works_for_auth() {
    let pool = common::dev_pool().await;
    let resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool.clone(), resolver);
    state.set_start_time(Instant::now());
    state.set_self_registration_enabled(true);

    // First, register a new tenant
    let app = api::router(state.clone(), common::test_prom_handle());
    let body = serde_json::json!({ "name": "Auth Check Tenant" });
    let req = Request::builder()
        .method("POST")
        .uri("/api/tenants/register")
        .header("Content-Type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    let api_key = json["apiKey"].as_str().unwrap().to_string();
    let tenant_id = json["id"].as_str().unwrap().to_string();

    // Now use the returned API key to hit a protected endpoint
    // Need to expire cache so resolver picks up the new tenant
    state.tenant_resolver.expire_all();

    let app2 = api::router(state, common::test_prom_handle());
    let req2 = Request::builder()
        .uri("/api/tenants/me")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp2 = app2.oneshot(req2).await.unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);

    let body2 = resp2.into_body().collect().await.unwrap().to_bytes();
    let json2: serde_json::Value = serde_json::from_slice(&body2).unwrap();
    assert_eq!(json2["id"], tenant_id);
    assert_eq!(json2["name"], "Auth Check Tenant");

    // Cleanup
    cleanup_tenant(&pool, &tenant_id).await;
}

// ===================================================================
// Disabled registration returns 403
// ===================================================================

#[tokio::test]
async fn register_returns_403_when_disabled() {
    let pool = common::dev_pool().await;
    let app = build_app_with_registration(pool, false);

    let body = serde_json::json!({ "name": "Should Fail" });
    let req = Request::builder()
        .method("POST")
        .uri("/api/tenants/register")
        .header("Content-Type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["error"]["code"], "REGISTRATION_DISABLED");
}

// ===================================================================
// Missing name returns validation error
// ===================================================================

#[tokio::test]
async fn register_missing_name_returns_400() {
    let pool = common::dev_pool().await;
    let app = build_app_with_registration(pool, true);

    let body = serde_json::json!({});
    let req = Request::builder()
        .method("POST")
        .uri("/api/tenants/register")
        .header("Content-Type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    // Should be 400 or 422 — either is acceptable for validation
    let status = resp.status().as_u16();
    assert!(
        status == 400 || status == 422,
        "Expected 400 or 422 for missing name, got {status}"
    );
}

// ===================================================================
// Empty name returns validation error
// ===================================================================

#[tokio::test]
async fn register_empty_name_returns_400() {
    let pool = common::dev_pool().await;
    let app = build_app_with_registration(pool, true);

    let body = serde_json::json!({ "name": "" });
    let req = Request::builder()
        .method("POST")
        .uri("/api/tenants/register")
        .header("Content-Type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

// ===================================================================
// Registration is a public endpoint — no auth required
// ===================================================================

#[tokio::test]
async fn register_does_not_require_auth() {
    let pool = common::dev_pool().await;
    let app = build_app_with_registration(pool.clone(), true);

    // No X-API-Key header, but POST to register should still work
    let body = serde_json::json!({ "name": "No Auth Needed" });
    let req = Request::builder()
        .method("POST")
        .uri("/api/tenants/register")
        .header("Content-Type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    let tenant_id = json["id"].as_str().unwrap();
    cleanup_tenant(&pool, tenant_id).await;
}
