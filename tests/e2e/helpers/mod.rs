use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::time::sleep;

use iot_sensor_aggregator::api;
use iot_sensor_aggregator::shared::notifications::NotificationEmitter;
use iot_sensor_aggregator::shared::tenant::TenantResolver;
use iot_sensor_aggregator::shared::workflows::WorkflowTrigger;
use iot_sensor_aggregator::state::AppState;

/// Server handle returned by `start_server`. Dropping this handle does
/// NOT stop the server -- call `stop()` explicitly or use `abort()` on
/// the stored `JoinHandle`.
pub struct TestServer {
    #[allow(dead_code)]
    pub addr: SocketAddr,
    pub base_url: String,
    handle: tokio::task::JoinHandle<()>,
}

impl TestServer {
    /// Start the real application server on a random available port.
    /// Returns a `TestServer` with the bound address and a base URL.
    pub async fn start() -> Self {
        dotenvy::dotenv().ok();
        let url = std::env::var("DATABASE_URL")
            .expect("DATABASE_URL must be set for E2E tests");

        let pool = iot_sensor_aggregator::db::pool::connect(&url, Some(5)).await;
        let tenant_resolver = TenantResolver::new(pool.clone());
        let emitter = NotificationEmitter::new(false, String::new(), String::new());
        let trigger = WorkflowTrigger::new(false, String::new(), String::new(), None);
        let state = Arc::new(AppState::new(pool, tenant_resolver, emitter, trigger));
        state.set_start_time(Instant::now());
        // Mark NATS as connected for E2E (no real NATS in this test)
        state.set_nats_connected(true);

        // Bind to port 0 to get a random available port
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("Failed to bind test listener");

        let addr = listener.local_addr().expect("Failed to get local address");

        let base_url = format!("http://{addr}");

        let prom_handle = metrics_exporter_prometheus::PrometheusBuilder::new()
            .build_recorder()
            .handle();
        let app = api::router(state, prom_handle);

        let handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("Test server failed");
        });

        // Brief pause to let the server bind
        sleep(Duration::from_millis(50)).await;

        Self {
            addr,
            base_url,
            handle,
        }
    }

    /// Stop the server by aborting its task.
    pub fn stop(self) {
        self.handle.abort();
    }
}
