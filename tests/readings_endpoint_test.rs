//! Readings endpoint tests — GET /api/readings.
//!
//! Tests: correct resolution selection per time range, 90-day cap
//! with X-Truncated header, empty range returns [].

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

// ===================================================================
// GET /api/readings — raw resolution for range < 1h
// ===================================================================

#[tokio::test]
async fn readings_raw_resolution_for_short_range() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Readings Raw Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Raw Device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    // Insert a reading within the last 30 minutes
    sqlx::query(
        "INSERT INTO readings (time, tenant_id, device_id, metric, value, unit) \
         VALUES (NOW() - INTERVAL '10 minutes', $1, $2, 'temperature', 22.5, 'celsius')",
    )
    .bind(tenant_id)
    .bind(device_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    // Query with a 30-minute range (< 1h -> raw)
    let now = time::OffsetDateTime::now_utc();
    let from_time = now - time::Duration::minutes(30);
    let to_time = now + time::Duration::minutes(1);
    let from_str = from_time.format(&time::format_description::well_known::Rfc3339).unwrap();
    let to_str = to_time.format(&time::format_description::well_known::Rfc3339).unwrap();

    let uri = format!(
        "/api/readings?device_id={device_id}&from={from_str}&to={to_str}"
    );

    let req = Request::builder()
        .method("GET")
        .uri(&uri)
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["resolution"], "raw");
    assert!(json["readings"].is_array());

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// GET /api/readings — 1m resolution for range 1-24h
// ===================================================================

#[tokio::test]
async fn readings_1m_resolution_for_medium_range() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Readings 1m Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, '1m Device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    // Query with a 6-hour range (1h < range < 24h -> 1m)
    let now = time::OffsetDateTime::now_utc();
    let from_time = now - time::Duration::hours(6);
    let to_time = now;
    let from_str = from_time.format(&time::format_description::well_known::Rfc3339).unwrap();
    let to_str = to_time.format(&time::format_description::well_known::Rfc3339).unwrap();

    let uri = format!(
        "/api/readings?device_id={device_id}&from={from_str}&to={to_str}"
    );

    let req = Request::builder()
        .method("GET")
        .uri(&uri)
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["resolution"], "1m");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// GET /api/readings — 1h resolution for range > 24h
// ===================================================================

#[tokio::test]
async fn readings_1h_resolution_for_long_range() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Readings 1h Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, '1h Device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    // Query with a 3-day range (> 24h -> 1h)
    let now = time::OffsetDateTime::now_utc();
    let from_time = now - time::Duration::days(3);
    let to_time = now;
    let from_str = from_time.format(&time::format_description::well_known::Rfc3339).unwrap();
    let to_str = to_time.format(&time::format_description::well_known::Rfc3339).unwrap();

    let uri = format!(
        "/api/readings?device_id={device_id}&from={from_str}&to={to_str}"
    );

    let req = Request::builder()
        .method("GET")
        .uri(&uri)
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(json["resolution"], "1h");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// GET /api/readings — 90-day cap with X-Truncated header
// ===================================================================

#[tokio::test]
async fn readings_90_day_cap_sets_truncated_header() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Readings Truncate Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Truncate Device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    // Query with a 120-day range (> 90 days -> truncated)
    let now = time::OffsetDateTime::now_utc();
    let from_time = now - time::Duration::days(120);
    let to_time = now;
    let from_str = from_time.format(&time::format_description::well_known::Rfc3339).unwrap();
    let to_str = to_time.format(&time::format_description::well_known::Rfc3339).unwrap();

    let uri = format!(
        "/api/readings?device_id={device_id}&from={from_str}&to={to_str}"
    );

    let req = Request::builder()
        .method("GET")
        .uri(&uri)
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get("X-Truncated").map(|v| v.to_str().unwrap()),
        Some("true"),
        "X-Truncated header must be present when range exceeds 90 days"
    );

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// GET /api/readings — empty range returns []
// ===================================================================

#[tokio::test]
async fn readings_empty_range_returns_empty_array() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Readings Empty Tenant").await;

    let device_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, 'Empty Device', 'sensor')",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(&pool)
    .await
    .unwrap();

    let (_state, app) = build_app(pool.clone());

    // Query a time range with no data
    let uri = format!(
        "/api/readings?device_id={device_id}&from=2000-01-01T00:00:00Z&to=2000-01-01T00:01:00Z"
    );

    let req = Request::builder()
        .method("GET")
        .uri(&uri)
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp_body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&resp_body).unwrap();
    let readings = json["readings"].as_array().expect("readings must be an array");
    assert!(readings.is_empty(), "Expected empty readings array");

    cleanup(&pool, tenant_id).await;
}

// ===================================================================
// GET /api/readings — missing device_id returns 400
// ===================================================================

#[tokio::test]
async fn readings_missing_device_id_returns_400() {
    let pool = common::dev_pool().await;
    let (tenant_id, api_key) = insert_test_tenant(&pool, "Readings NoDevice Tenant").await;

    let (_state, app) = build_app(pool.clone());

    let uri = "/api/readings?from=2024-01-01T00:00:00Z&to=2024-01-02T00:00:00Z";

    let req = Request::builder()
        .method("GET")
        .uri(uri)
        .header("X-API-Key", &api_key)
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    cleanup(&pool, tenant_id).await;
}
