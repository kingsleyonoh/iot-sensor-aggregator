pub mod health;
pub mod validation;

use std::sync::Arc;

use axum::Router;
use axum::routing::get;

use crate::state::AppState;

/// Build the application router with all routes and middleware.
///
/// Route structure:
/// - Public: `/api/health`, `/metrics`
/// - Protected (API key auth): all other `/api/*` routes
///
/// Protected routes get the auth middleware applied via `.layer()`.
/// State is injected via `Router::with_state(Arc<AppState>)`.
pub fn router(state: Arc<AppState>) -> Router {
    // Public routes -- no authentication required
    let public_routes = Router::new()
        .route("/api/health", get(health::health_handler));

    // Protected routes will be added here in Phase 2:
    // let protected_routes = Router::new()
    //     .route("/api/devices", get(list_devices).post(create_device))
    //     .route("/api/readings", get(list_readings))
    //     .route("/api/aggregates", get(list_aggregates))
    //     .route("/api/alerts", get(list_alerts))
    //     .route("/api/alert-rules", get(list_rules).post(create_rule))
    //     .route("/api/tenants/me", get(tenant_me))
    //     .layer(auth_middleware);

    public_routes.with_state(state)
}
