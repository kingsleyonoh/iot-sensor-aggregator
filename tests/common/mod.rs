use std::sync::OnceLock;

use sqlx::PgPool;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;

/// Shared database pool created from testcontainers.
/// Uses `OnceLock` to ensure the container and pool are created only once
/// across all integration tests in a test binary.
#[allow(dead_code)]
static TEST_POOL: OnceLock<PgPool> = OnceLock::new();

/// Container holder to keep the testcontainer alive for the duration of
/// the test suite. Dropping this would stop the container.
#[allow(dead_code)]
static TEST_CONTAINER: OnceLock<
    testcontainers::ContainerAsync<Postgres>,
> = OnceLock::new();

/// Returns a shared `PgPool` connected to a TimescaleDB testcontainer.
///
/// The first call starts the container and creates the pool. Subsequent
/// calls return the same pool. This avoids spinning up one container per
/// test, which is slow and resource-intensive.
#[allow(dead_code)]
pub async fn test_pool() -> &'static PgPool {
    if let Some(pool) = TEST_POOL.get() {
        return pool;
    }

    let container = Postgres::default()
        .with_db_name("iot_test")
        .with_user("postgres")
        .with_password("testpass")
        .start()
        .await
        .expect("Failed to start Postgres testcontainer");

    let host_port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("Failed to get mapped port");

    let url = format!(
        "postgresql://postgres:testpass@localhost:{host_port}/iot_test"
    );

    let pool = PgPool::connect(&url)
        .await
        .expect("Failed to connect to testcontainer Postgres");

    // Store the container so it stays alive
    let _ = TEST_CONTAINER.set(container);
    let _ = TEST_POOL.set(pool);

    TEST_POOL.get().expect("Pool was just set")
}

/// Lightweight helper that connects to the local dev TimescaleDB
/// instance using the `DATABASE_URL` environment variable.
/// Useful for smoke tests that don't need testcontainers.
pub async fn dev_pool() -> PgPool {
    dotenvy::dotenv().ok();

    let url = std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set for dev_pool()");

    PgPool::connect(&url)
        .await
        .expect("Failed to connect to dev TimescaleDB")
}
