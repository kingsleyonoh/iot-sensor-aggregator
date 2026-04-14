use std::net::SocketAddr;
use std::sync::Arc;

use tracing::info;

use iot_sensor_aggregator::api;
use iot_sensor_aggregator::db::pool;
use iot_sensor_aggregator::shared::tenant::TenantResolver;
use iot_sensor_aggregator::state::AppState;

mod logging;

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    logging::init();

    let host = std::env::var("HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port: u16 = std::env::var("PORT")
        .unwrap_or_else(|_| "3000".to_string())
        .parse()
        .expect("PORT must be a valid u16");

    let database_url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set");

    // Initialize database pool
    let db_pool = pool::connect(&database_url, None).await;

    // Initialize shared utilities
    let tenant_resolver = TenantResolver::new(db_pool.clone());

    // Build shared application state
    let app_state = Arc::new(AppState::new(db_pool, tenant_resolver));

    // Build the router with all routes and middleware
    let app = api::router(app_state);

    let addr: SocketAddr = format!("{host}:{port}")
        .parse()
        .expect("Invalid HOST:PORT combination");

    info!("Starting server on {addr}");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("Failed to bind TCP listener");

    axum::serve(listener, app)
        .await
        .expect("Server failed");
}
