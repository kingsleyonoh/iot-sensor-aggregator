//! Auth middleware tests — extract X-API-Key header, resolve tenant via
//! TenantResolver, inject tenant_id into request extensions. Return 401
//! UNAUTHORIZED if missing/invalid.
//!
//! Uses Axum's test utilities (tower::ServiceExt::oneshot) with a real
//! dev database to test the full auth flow.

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

/// Helper: cleanup a test tenant.
async fn cleanup_tenant(pool: &PgPool, id: Uuid) {
    sqlx::query("DELETE FROM tenants WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await
        .expect("cleanup failed");
}

/// Build the app router for testing.
fn build_app(state: Arc<AppState>) -> axum::Router {
    api::router(state, common::test_prom_handle())
}

// ===================================================================
// Missing X-API-Key header returns 401
// ===================================================================

#[tokio::test]
async fn missing_api_key_header_returns_401() {
    let pool = common::dev_pool().await;
    let resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, resolver);
    state.set_start_time(Instant::now());

    let app = build_app(state);

    // Hit a protected endpoint without X-API-Key header
    let req = Request::builder()
        .uri("/api/tenants/me")
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["error"]["code"], "UNAUTHORIZED");
}

// ===================================================================
// Invalid X-API-Key returns 401
// ===================================================================

#[tokio::test]
async fn invalid_api_key_returns_401() {
    let pool = common::dev_pool().await;
    let resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, resolver);
    state.set_start_time(Instant::now());

    let app = build_app(state);

    let req = Request::builder()
        .uri("/api/tenants/me")
        .header("X-API-Key", "totally-bogus-key")
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

// ===================================================================
// Valid X-API-Key injects tenant and handler can access it
// ===================================================================

#[tokio::test]
async fn valid_api_key_resolves_tenant_and_injects_into_extensions() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Auth Test Tenant").await;

    let resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool.clone(), resolver);
    state.set_start_time(Instant::now());

    let app = build_app(state);

    // GET /api/tenants/me with a valid API key should return tenant info
    let req = Request::builder()
        .uri("/api/tenants/me")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["id"], tenant_id.to_string());
    assert_eq!(json["name"], "Auth Test Tenant");

    cleanup_tenant(&pool, tenant_id).await;
}

// ===================================================================
// Public routes do NOT require auth (health check)
// ===================================================================

#[tokio::test]
async fn public_health_route_does_not_require_auth() {
    let pool = common::dev_pool().await;
    let resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, resolver);
    state.set_start_time(Instant::now());
    state.set_nats_connected(true);

    let app = build_app(state);

    let req = Request::builder()
        .uri("/api/health")
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}
