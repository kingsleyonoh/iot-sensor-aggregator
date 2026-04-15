pub mod aggregates;
pub mod alert_rules;
pub mod alerts;
pub mod devices;
pub mod health;
pub mod metrics;
pub mod middleware;
pub mod pagination;
pub mod rate_limit;
pub mod readings;
pub mod tenants;
pub mod validation;

use std::sync::Arc;

use axum::Router;
use axum::http::{Method, header};
use axum::routing::{get, post, put};
use metrics_exporter_prometheus::PrometheusHandle;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::limit::RequestBodyLimitLayer;

use crate::state::AppState;

/// Build the application router with all routes and middleware.
///
/// Route structure:
/// - Public: `/api/health`, `POST /api/tenants/register`
/// - Protected (API key auth): `GET /api/tenants/me`, and all
///   other `/api/*` routes added in future phases.
///
/// Auth is handled via the `AuthenticatedTenant` extractor on each
/// protected handler — no global middleware layer needed.
/// State is injected via `Router::with_state(Arc<AppState>)`.
pub fn router(state: Arc<AppState>, prom_handle: PrometheusHandle) -> Router {
    // Metrics route — separate state (PrometheusHandle, not AppState)
    let metrics_route = Router::new()
        .route("/metrics", get(metrics::metrics_handler))
        .with_state(prom_handle);

    // Public routes — no authentication required
    let public_routes = Router::new()
        .route("/api/health", get(health::health_handler))
        .route("/api/tenants/register", post(tenants::register_handler));

    // Protected routes — AuthenticatedTenant extractor enforces auth
    let protected_routes = Router::new()
        .route("/api/tenants/me", get(tenants::me_handler))
        .route("/api/devices", get(devices::list_handler).post(devices::create_handler))
        .route(
            "/api/devices/{id}",
            get(devices::get_handler)
                .put(devices::update_handler)
                .delete(devices::delete_handler),
        )
        .route("/api/readings", get(readings::list_handler))
        .route("/api/aggregates", get(aggregates::list_handler))
        .route("/api/alerts", get(alerts::list_handler))
        .route(
            "/api/alerts/{id}/acknowledge",
            put(alerts::acknowledge_handler),
        )
        .route(
            "/api/alerts/{id}/resolve",
            put(alerts::resolve_handler),
        )
        .route(
            "/api/alert-rules",
            get(alert_rules::list_handler).post(alert_rules::create_handler),
        )
        .route(
            "/api/alert-rules/{id}",
            put(alert_rules::update_handler)
                .delete(alert_rules::delete_handler),
        );

    // CORS: restrictive defaults (backend API, no browser clients)
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(Vec::<header::HeaderValue>::new()))
        .allow_methods([Method::GET, Method::POST, Method::PUT, Method::DELETE])
        .allow_headers([
            header::CONTENT_TYPE,
            header::HeaderName::from_static("x-api-key"),
        ]);

    // Request body size limit: 1 MB
    let body_limit = RequestBodyLimitLayer::new(1_048_576);

    public_routes
        .merge(protected_routes)
        .with_state(state)
        .merge(metrics_route)
        .layer(cors)
        .layer(body_limit)
}
