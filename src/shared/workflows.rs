//! WorkflowTrigger -- fire-and-forget HTTP client for the
//! Workflow Automation Engine.
//!
//! Sends critical alert payloads via `POST /webhooks/{path}` with
//! HMAC-SHA256 signature in `X-Hub-Signature-256` header.
//! Each trigger spawns a bounded Tokio task so the caller is never blocked.

use std::sync::Arc;
use std::time::Duration;

use hmac::{Hmac, Mac};
use serde::Serialize;
use sha2::Sha256;
use tokio::sync::Semaphore;
use tracing::{info, warn};

type HmacSha256 = Hmac<Sha256>;

/// Connect timeout for outbound Workflow Engine requests.
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Total request timeout for outbound Workflow Engine requests.
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum concurrent in-flight Workflow Engine requests.
const MAX_CONCURRENT_REQUESTS: usize = 64;

/// Flat payload sent to the Workflow Engine webhook.
///
/// All fields are top-level (no nesting) for Jinja2 access
/// in workflow templates.
#[derive(Debug, Clone, Serialize)]
pub struct WorkflowPayload {
    pub alert_id: String,
    pub device_id: String,
    pub device_name: String,
    pub metric: String,
    pub value: f64,
    pub threshold: f64,
    pub severity: String,
    pub rule_condition: String,
    pub timestamp: String,
    pub iot_api_url: String,
}

/// Fire-and-forget HTTP client for the Workflow Automation Engine.
///
/// Sends HMAC-signed webhook payloads for critical alert escalation.
/// When disabled or missing required configuration (`base_url`,
/// `webhook_path`, valid http/https scheme), all calls are fail-closed no-ops.
#[derive(Clone)]
pub struct WorkflowTrigger {
    client: Option<reqwest::Client>,
    base_url: String,
    webhook_path: String,
    webhook_secret: Option<String>,
    enabled: bool,
    concurrency_limit: Arc<Semaphore>,
}

/// Validate that an outbound integration URL uses http:// or https://.
fn is_valid_http_url(url: &str) -> bool {
    let trimmed = url.trim();
    if let Some(rest) = trimmed.strip_prefix("http://") {
        !rest.is_empty() && !rest.starts_with('/')
    } else if let Some(rest) = trimmed.strip_prefix("https://") {
        !rest.is_empty() && !rest.starts_with('/')
    } else {
        false
    }
}

/// Build a hardened reqwest client with explicit timeouts and no redirects (SSRF guard).
fn build_http_client() -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .timeout(HTTP_REQUEST_TIMEOUT)
        .build()
}

impl WorkflowTrigger {
    /// Create a new WorkflowTrigger.
    ///
    /// - `enabled`: feature flag (`WORKFLOW_ENGINE_ENABLED`)
    /// - `base_url`: e.g. `http://localhost:8000`
    /// - `webhook_path`: path segment for the webhook endpoint
    /// - `webhook_secret`: HMAC secret; if empty/None, signature is omitted
    ///
    /// Fails closed (disables trigger) if `enabled` is true but `base_url`
    /// is invalid/empty, `webhook_path` is empty, or the HTTP client cannot
    /// be built.
    pub fn new(
        enabled: bool,
        base_url: String,
        webhook_path: String,
        webhook_secret: Option<String>,
    ) -> Self {
        let base_url = base_url.trim().trim_end_matches('/').to_string();
        let webhook_path = webhook_path.trim().trim_start_matches('/').to_string();
        // Treat empty/whitespace-only string as None
        let secret = webhook_secret
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        if !enabled {
            return Self {
                client: None,
                base_url,
                webhook_path,
                webhook_secret: secret,
                enabled: false,
                concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
            };
        }

        if !is_valid_http_url(&base_url) || webhook_path.is_empty() {
            warn!("Workflow Engine enabled with missing/invalid URL or webhook path; failing closed");
            return Self {
                client: None,
                base_url,
                webhook_path,
                webhook_secret: secret,
                enabled: false,
                concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
            };
        }

        let client = match build_http_client() {
            Ok(c) => Some(c),
            Err(e) => {
                warn!(error = %e.without_url(), "Failed to build Workflow Engine HTTP client; failing closed");
                return Self {
                    client: None,
                    base_url,
                    webhook_path,
                    webhook_secret: secret,
                    enabled: false,
                    concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
                };
            }
        };

        Self {
            client,
            base_url,
            webhook_path,
            webhook_secret: secret,
            enabled: true,
            concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
        }
    }

    /// Returns whether the trigger is enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Build the full webhook URL.
    pub fn build_url(&self) -> String {
        format!("{}/webhooks/{}", self.base_url, self.webhook_path)
    }

    /// Compute HMAC-SHA256 signature for a payload body.
    ///
    /// Returns `Some("sha256=<hex>")` if a secret is configured,
    /// `None` otherwise.
    pub fn compute_signature(
        secret: &Option<String>,
        body: &[u8],
    ) -> Option<String> {
        let secret_str = secret.as_deref()?;
        let mut mac = HmacSha256::new_from_slice(secret_str.as_bytes())
            .expect("HMAC accepts any key length");
        mac.update(body);
        let result = mac.finalize();
        let hex = hex_encode(result.into_bytes().as_slice());
        Some(format!("sha256={hex}"))
    }

    /// Trigger the workflow webhook with the given payload.
    ///
    /// If disabled or at max concurrent in-flight requests, returns immediately.
    /// Otherwise spawns a Tokio task that POSTs the payload with HMAC signature
    /// (if secret is configured), explicit timeouts, and redirects disabled.
    pub fn trigger(&self, payload: WorkflowPayload) {
        if !self.enabled {
            return;
        }
        let Some(client) = self.client.clone() else {
            return;
        };

        let Ok(permit) = self.concurrency_limit.clone().try_acquire_owned() else {
            warn!(alert_id = %payload.alert_id, "Workflow Engine concurrency limit reached, dropping webhook");
            return;
        };

        let url = self.build_url();
        let secret = self.webhook_secret.clone();

        tokio::spawn(async move {
            let _permit = permit;
            let body = match serde_json::to_vec(&payload) {
                Ok(b) => b,
                Err(e) => {
                    warn!(error = %e, "Failed to serialize workflow payload");
                    return;
                }
            };

            let signature = Self::compute_signature(&secret, &body);

            let mut request = client
                .post(&url)
                .header("Content-Type", "application/json")
                .body(body);

            if let Some(sig) = signature {
                request = request.header("X-Hub-Signature-256", sig);
            }

            match request.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        info!(
                            alert_id = %payload.alert_id,
                            "Workflow Engine webhook sent"
                        );
                    } else {
                        warn!(
                            alert_id = %payload.alert_id,
                            status = %status,
                            "Workflow Engine returned non-success"
                        );
                    }
                }
                Err(e) => {
                    warn!(
                        alert_id = %payload.alert_id,
                        error = %e.without_url(),
                        "Failed to send webhook to Workflow Engine"
                    );
                }
            }
        });
    }
}

/// Encode bytes as lowercase hex string.
fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
