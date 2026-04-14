use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::time::sleep;

/// Server handle returned by `start_server`. Dropping this handle does
/// NOT stop the server — call `stop()` explicitly or use `abort()` on
/// the stored `JoinHandle`.
pub struct TestServer {
    #[allow(dead_code)]
    pub addr: SocketAddr,
    pub base_url: String,
    handle: tokio::task::JoinHandle<()>,
}

impl TestServer {
    /// Start the application server on a random available port.
    /// Returns a `TestServer` with the bound address and a base URL.
    pub async fn start() -> Self {
        // Bind to port 0 to get a random available port
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("Failed to bind test listener");

        let addr = listener
            .local_addr()
            .expect("Failed to get local address");

        let base_url = format!("http://{addr}");

        // Build a minimal Axum app for E2E testing.
        // This will be expanded as endpoints are implemented.
        let app = axum::Router::new().route(
            "/api/health",
            axum::routing::get(|| async { "OK" }),
        );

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
