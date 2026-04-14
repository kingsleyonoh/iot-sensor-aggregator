//! Health check endpoint tests — JSON response with status, db, nats,
//! readings_today, uptime_seconds. Returns 503 on degraded.
//!
//! Uses Axum's built-in test utilities (tower::ServiceExt::oneshot).

mod common;

use std::time::Instant;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

use iot_sensor_aggregator::api;
use iot_sensor_aggregator::shared::tenant::TenantResolver;

// ===================================================================
// Healthy response returns 200 with correct JSON shape
// ===================================================================

#[tokio::test]
async fn health_returns_200_with_json_when_healthy() {
    let pool = common::dev_pool().await;
    let tenant_resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, tenant_resolver);
    state.set_start_time(Instant::now());
    state.set_nats_connected(true);

    let app = api::router(state, common::test_prom_handle());

    let req = Request::builder()
        .uri("/api/health")
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    assert_eq!(json["status"], "healthy");
    assert_eq!(json["db"], "connected");
    assert_eq!(json["nats"], "connected");
    assert!(json["readings_today"].is_number());
    assert!(json["uptime_seconds"].is_number());
}

// ===================================================================
// Degraded DB returns 503
// ===================================================================

#[tokio::test]
async fn health_returns_503_when_db_down() {
    dotenvy::dotenv().ok();
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    // Create a pool and close it to simulate DB failure
    let pool = iot_sensor_aggregator::db::pool::connect(&url, Some(1)).await;
    let tenant_resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool.clone(), tenant_resolver);
    state.set_start_time(Instant::now());
    state.set_nats_connected(true);

    // Close the pool to simulate DB being down
    pool.close().await;

    let app = api::router(state, common::test_prom_handle());

    let req = Request::builder()
        .uri("/api/health")
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    assert_eq!(json["status"], "degraded");
    assert_eq!(json["db"], "disconnected");
}

// ===================================================================
// Degraded NATS returns 503
// ===================================================================

#[tokio::test]
async fn health_returns_503_when_nats_down() {
    let pool = common::dev_pool().await;
    let tenant_resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, tenant_resolver);
    state.set_start_time(Instant::now());
    state.set_nats_connected(false);

    let app = api::router(state, common::test_prom_handle());

    let req = Request::builder()
        .uri("/api/health")
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    assert_eq!(json["status"], "degraded");
    assert_eq!(json["nats"], "disconnected");
}

// ===================================================================
// Uptime increases over time
// ===================================================================

#[tokio::test]
async fn health_uptime_reflects_start_time() {
    let pool = common::dev_pool().await;
    let tenant_resolver = TenantResolver::new(pool.clone());
    let state = common::test_app_state(pool, tenant_resolver);
    // Set start time 5 seconds ago
    state.set_start_time(Instant::now() - std::time::Duration::from_secs(5));
    state.set_nats_connected(true);

    let app = api::router(state, common::test_prom_handle());

    let req = Request::builder()
        .uri("/api/health")
        .body(Body::empty())
        .unwrap();

    let resp = app.oneshot(req).await.unwrap();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    let uptime = json["uptime_seconds"].as_u64().unwrap();
    assert!(
        uptime >= 4,
        "Uptime should be at least 4 seconds, got {uptime}"
    );
}
