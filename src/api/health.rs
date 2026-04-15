//! Health check endpoint — GET /api/health
//!
//! Returns JSON with status, db, nats, readings_today, uptime_seconds.
//! HTTP 200 when healthy, HTTP 503 when any component is degraded.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::Serialize;

use crate::db::pool;
use crate::state::AppState;

/// Health check response body (PRD Section 5.4).
#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub db: &'static str,
    pub nats: &'static str,
    pub readings_today: i64,
    pub uptime_seconds: u64,
}

/// GET /api/health — returns JSON health status.
///
/// Checks database connectivity and NATS status. Returns 503
/// if any component is degraded.
pub async fn health_handler(
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let db_healthy = pool::is_healthy(&state.pool).await;
    let nats_connected = state.is_nats_connected();

    let readings_today = if db_healthy {
        count_readings_today(&state.pool).await.unwrap_or(0)
    } else {
        0
    };

    let uptime_seconds = state.uptime_seconds();

    let is_healthy = db_healthy && nats_connected;

    let response = HealthResponse {
        status: if is_healthy { "healthy" } else { "degraded" },
        db: if db_healthy { "connected" } else { "disconnected" },
        nats: if nats_connected {
            "connected"
        } else {
            "disconnected"
        },
        readings_today,
        uptime_seconds,
    };

    let status_code = if is_healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    (status_code, Json(response))
}

/// Count readings inserted today (since midnight UTC).
async fn count_readings_today(pool: &sqlx::PgPool) -> Result<i64, sqlx::Error> {
    let row: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM readings \
         WHERE time >= date_trunc('day', NOW())",
    )
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}
