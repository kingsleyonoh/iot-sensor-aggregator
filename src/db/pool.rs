use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tracing::info;

/// Default maximum connections for the database pool.
const DEFAULT_MAX_CONNECTIONS: u32 = 20;
/// Maximum time to wait for a connection from the pool.
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);
/// Idle connection lifetime before being closed.
const IDLE_TIMEOUT: Duration = Duration::from_secs(300);
/// Maximum total lifetime of a pooled connection.
const MAX_LIFETIME: Duration = Duration::from_secs(1800);

/// Create a PostgreSQL connection pool from `DATABASE_URL`.
///
/// Configures the pool with `max_connections` (default 20, minimum 1),
/// bounded acquire/idle/lifetime timeouts, and runs a health check query
/// to verify connectivity at startup.
///
/// # Panics
///
/// Panics if `DATABASE_URL` is not set or if the initial connection fails.
/// This is intentional: the service cannot operate without a database.
pub async fn connect(database_url: &str, max_connections: Option<u32>) -> PgPool {
    let max_conn = max_connections.unwrap_or(DEFAULT_MAX_CONNECTIONS).max(1);
    let min_conn = 1.min(max_conn);

    info!(max_connections = max_conn, "Connecting to TimescaleDB");

    let pool = PgPoolOptions::new()
        .max_connections(max_conn)
        .min_connections(min_conn)
        .acquire_timeout(ACQUIRE_TIMEOUT)
        .idle_timeout(IDLE_TIMEOUT)
        .max_lifetime(MAX_LIFETIME)
        .connect(database_url)
        .await
        .expect("Failed to connect to TimescaleDB");

    // Verify the connection is alive
    health_check(&pool).await;

    info!("TimescaleDB connection pool established");
    pool
}

/// Run a lightweight health check query against the pool.
///
/// Used at startup and by the `/api/health` endpoint.
pub async fn health_check(pool: &PgPool) {
    sqlx::query("SELECT 1")
        .execute(pool)
        .await
        .expect("Database health check failed");
}

/// Run a non-panicking health check. Returns `true` if the database
/// is reachable, `false` otherwise. Used by the health endpoint
/// to report degraded status rather than crashing.
pub async fn is_healthy(pool: &PgPool) -> bool {
    sqlx::query("SELECT 1").execute(pool).await.is_ok()
}
