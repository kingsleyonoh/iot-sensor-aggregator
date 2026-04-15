//! Prometheus metrics endpoint -- GET /metrics
//!
//! Returns metrics in Prometheus text exposition format.
//! Public endpoint (no authentication required).
//!
//! SECURITY NOTE: /metrics is intentionally public. In production it
//! sits behind Traefik which can restrict access by IP or path.
//! For a portfolio project this is acceptable. To lock it down,
//! move the route into the protected router group.

use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::extract::State;
use metrics_exporter_prometheus::PrometheusHandle;

/// GET /metrics -- render Prometheus text format.
pub async fn metrics_handler(
    State(handle): State<PrometheusHandle>,
) -> impl IntoResponse {
    let body = handle.render();
    (
        StatusCode::OK,
        [("Content-Type", "text/plain; version=0.0.4; charset=utf-8")],
        body,
    )
}
