/// E2E test suite. Runs a real HTTP server and makes requests against it.
/// Run with: `cargo test --test e2e_test`
///
/// Tests will be added here as API endpoints are implemented.
mod e2e;

use e2e::helpers::TestServer;

#[tokio::test]
async fn e2e_health_endpoint() {
    let server = TestServer::start().await;

    let resp = reqwest::get(format!("{}/api/health", server.base_url))
        .await
        .expect("Health request should succeed");

    assert_eq!(resp.status(), 200);

    let body = resp.text().await.expect("Should read body");
    assert_eq!(body, "OK");

    server.stop();
}
