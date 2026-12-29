//! NotificationEmitter -- fire-and-forget HTTP client for the
//! Event-Driven Notification Hub.
//!
//! Sends alert events via `POST /api/events` with `X-API-Key` auth.
//! Each emission spawns a bounded Tokio task so the caller is never blocked.
//! Errors are logged (without URLs/secrets) and never propagated to the caller.

use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::sync::Semaphore;
use tracing::{info, warn};
use uuid::Uuid;

/// Connect timeout for outbound Notification Hub requests.
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Total request timeout for outbound Notification Hub requests.
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum concurrent in-flight Notification Hub requests.
const MAX_CONCURRENT_REQUESTS: usize = 64;

/// Payload sent to the Notification Hub's `POST /api/events`.
#[derive(Debug, Clone, Serialize)]
pub struct NotificationPayload {
    pub device_name: String,
    pub device_id: String,
    pub metric: String,
    pub value: f64,
    pub threshold: f64,
    pub severity: String,
    pub rule_condition: String,
    pub timestamp: String,
}

/// Top-level event envelope for the Notification Hub.
#[derive(Debug, Clone, Serialize)]
pub struct NotificationEvent {
    pub event_type: String,
    pub event_id: String,
    pub payload: NotificationPayload,
}

/// Fire-and-forget HTTP client for the Notification Hub.
///
/// Sends structured alert events. When disabled or missing required
/// configuration (`base_url`, `api_key`, valid http/https scheme),
/// all calls are fail-closed no-ops.
#[derive(Clone)]
pub struct NotificationEmitter {
    client: Option<reqwest::Client>,
    base_url: String,
    api_key: String,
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

impl NotificationEmitter {
    /// Create a new NotificationEmitter.
    ///
    /// - `enabled`: feature flag (`NOTIFICATION_HUB_ENABLED`)
    /// - `base_url`: e.g. `http://localhost:3001`
    /// - `api_key`: value for `X-API-Key` header
    ///
    /// Fails closed (disables emitter) if `enabled` is true but `base_url`
    /// is invalid/empty, `api_key` is empty, or the HTTP client cannot be built.
    pub fn new(enabled: bool, base_url: String, api_key: String) -> Self {
        let base_url = base_url.trim().trim_end_matches('/').to_string();
        let api_key = api_key.trim().to_string();

        if !enabled {
            return Self {
                client: None,
                base_url,
                api_key,
                enabled: false,
                concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
            };
        }

        if !is_valid_http_url(&base_url) || api_key.is_empty() {
            warn!("Notification Hub enabled with missing/invalid URL or API key; failing closed");
            return Self {
                client: None,
                base_url,
                api_key,
                enabled: false,
                concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
            };
        }

        let client = match build_http_client() {
            Ok(c) => Some(c),
            Err(e) => {
                warn!(error = %e.without_url(), "Failed to build Notification Hub HTTP client; failing closed");
                return Self {
                    client: None,
                    base_url,
                    api_key,
                    enabled: false,
                    concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
                };
            }
        };

        Self {
            client,
            base_url,
            api_key,
            enabled: true,
            concurrency_limit: Arc::new(Semaphore::new(MAX_CONCURRENT_REQUESTS)),
        }
    }

    /// Returns whether the emitter is enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Build the event envelope with a unique `event_id`.
    pub fn build_event(
        event_type: &str,
        payload: NotificationPayload,
    ) -> NotificationEvent {
        let event_id = format!("{}-{}", event_type, Uuid::new_v4());
        NotificationEvent {
            event_type: event_type.to_string(),
            event_id,
            payload,
        }
    }

    /// Emit an alert event to the Notification Hub.
    ///
    /// If disabled or at max concurrent in-flight requests, returns immediately.
    /// Otherwise spawns a Tokio task that POSTs the event with explicit timeouts
    /// and redirects disabled.
    pub fn emit(&self, event_type: &str, payload: NotificationPayload) {
        if !self.enabled {
            return;
        }
        let Some(client) = self.client.clone() else {
            return;
        };

        let Ok(permit) = self.concurrency_limit.clone().try_acquire_owned() else {
            warn!("Notification Hub concurrency limit reached, dropping event");
            metrics::counter!("iot_notification_hub_calls_total",
                "status" => "dropped"
            )
            .increment(1);
            return;
        };

        let event = Self::build_event(event_type, payload);
        let url = format!("{}/api/events", self.base_url);
        let api_key = self.api_key.clone();

        tokio::spawn(async move {
            let _permit = permit;
            let result = client
                .post(&url)
                .header("X-API-Key", &api_key)
                .json(&event)
                .send()
                .await;

            match result {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        info!(
                            event_id = %event.event_id,
                            "Notification Hub event sent"
                        );
                    } else {
                        warn!(
                            event_id = %event.event_id,
                            status = %status,
                            "Notification Hub returned non-success"
                        );
                    }
                    metrics::counter!("iot_notification_hub_calls_total",
                        "status" => if status.is_success() {
                            "success"
                        } else {
                            "error"
                        }
                    )
                    .increment(1);
                }
                Err(e) => {
                    warn!(
                        event_id = %event.event_id,
                        error = %e.without_url(),
                        "Failed to send event to Notification Hub"
                    );
                    metrics::counter!("iot_notification_hub_calls_total",
                        "status" => "error"
                    )
                    .increment(1);
                }
            }
        });
    }
}
