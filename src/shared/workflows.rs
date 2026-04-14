//! WorkflowTrigger -- fire-and-forget HTTP client for the
//! Workflow Automation Engine.
//!
//! Sends critical alert payloads via `POST /webhooks/{path}` with
//! HMAC-SHA256 signature in `X-Hub-Signature-256` header.
//! Each trigger spawns a Tokio task so the caller is never blocked.

use hmac::{Hmac, Mac};
use serde::Serialize;
use sha2::Sha256;
use tracing::{info, warn};

type HmacSha256 = Hmac<Sha256>;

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
/// When disabled, all calls are no-ops.
#[derive(Clone)]
pub struct WorkflowTrigger {
    client: reqwest::Client,
    base_url: String,
    webhook_path: String,
    webhook_secret: Option<String>,
    enabled: bool,
}

impl WorkflowTrigger {
    /// Create a new WorkflowTrigger.
    ///
    /// - `enabled`: feature flag (`WORKFLOW_ENGINE_ENABLED`)
    /// - `base_url`: e.g. `http://localhost:8000`
    /// - `webhook_path`: path segment for the webhook endpoint
    /// - `webhook_secret`: HMAC secret; if empty/None, signature is
    ///   omitted
    pub fn new(
        enabled: bool,
        base_url: String,
        webhook_path: String,
        webhook_secret: Option<String>,
    ) -> Self {
        // Treat empty string as None
        let secret = webhook_secret.filter(|s| !s.is_empty());
        Self {
            client: reqwest::Client::new(),
            base_url,
            webhook_path,
            webhook_secret: secret,
            enabled,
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
    /// If disabled, returns immediately. Otherwise spawns a Tokio
    /// task that POSTs the payload with HMAC signature (if secret
    /// is configured). The caller is never blocked.
    pub fn trigger(&self, payload: WorkflowPayload) {
        if !self.enabled {
            return;
        }

        let url = self.build_url();
        let client = self.client.clone();
        let secret = self.webhook_secret.clone();

        tokio::spawn(async move {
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
                        error = %e,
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
