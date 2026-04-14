/// E2E test suite. Runs a real HTTP server and makes requests against it.
/// Run with: `cargo test --test e2e_test`
///
/// The TestServer uses the real Axum router with a real DB connection.
mod e2e;

use e2e::helpers::TestServer;

#[tokio::test]
async fn e2e_health_endpoint_returns_json() {
    let server = TestServer::start().await;

    let resp = reqwest::get(format!("{}/api/health", server.base_url))
        .await
        .expect("Health request should succeed");

    assert_eq!(resp.status(), 200);

    let json: serde_json::Value = resp.json().await.expect("Should parse JSON");
    assert_eq!(json["status"], "healthy");
    assert_eq!(json["db"], "connected");
    assert_eq!(json["nats"], "connected");
    assert!(json["readings_today"].is_number());
    assert!(json["uptime_seconds"].is_number());

    server.stop();
}
