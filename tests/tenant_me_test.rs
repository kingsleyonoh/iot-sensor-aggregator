//! Tenant /me endpoint tests — GET /api/tenants/me.
//!
//! Tests: returns correct tenant profile (id, name, is_active, created_at),
//! unauthorized returns 401.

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
fn build_app(pool: PgPool) -> (Arc<AppState>, axum::Router) {
    let resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, resolver);
    state.set_start_time(Instant::now());
    let app = api::router(state.clone(), common::test_prom_handle());
    (state, app)
}

// ===================================================================
// GET /me returns correct tenant profile with all fields
// ===================================================================

#[tokio::test]
async fn me_returns_tenant_profile_with_all_fields() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Profile Test Tenant").await;

    let (_state, app) = build_app(pool.clone());

    let req = Request::builder()
        .uri("/api/tenants/me")
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    // Must contain id, name, is_active, created_at per PRD Section 5.6
    assert_eq!(json["id"], tenant_id.to_string());
    assert_eq!(json["name"], "Profile Test Tenant");
    assert_eq!(json["is_active"], true);
    assert!(
        json["created_at"].is_string(),
        "Response must include 'created_at'"
    );

    cleanup_tenant(&pool, tenant_id).await;
}

// ===================================================================
// GET /me without auth returns 401
// ===================================================================

#[tokio::test]
async fn me_without_auth_returns_401() {
    let pool = common::dev_pool().await;
    let (_state, app) = build_app(pool.clone());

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
