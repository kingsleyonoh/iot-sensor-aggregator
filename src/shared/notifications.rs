//! NotificationEmitter -- fire-and-forget HTTP client for the
//! Event-Driven Notification Hub.
//!
//! Sends alert events via `POST /api/events` with `X-API-Key` auth.
//! Each emission spawns a Tokio task so the caller is never blocked.
//! Errors are logged but never propagated to the caller.

use serde::Serialize;
use tracing::{info, warn};
use uuid::Uuid;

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
/// Sends structured alert events. When disabled, all calls are no-ops.
/// Spawns a Tokio task for each emission so the caller never blocks.
#[derive(Clone)]
pub struct NotificationEmitter {
    client: reqwest::Client,
    base_url: String,
    api_key: String,
    enabled: bool,
}

impl NotificationEmitter {
    /// Create a new NotificationEmitter.
    ///
    /// - `enabled`: feature flag (`NOTIFICATION_HUB_ENABLED`)
    /// - `base_url`: e.g. `http://localhost:3001`
    /// - `api_key`: value for `X-API-Key` header
    pub fn new(enabled: bool, base_url: String, api_key: String) -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url,
            api_key,
            enabled,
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
    /// If disabled, returns immediately. Otherwise spawns a Tokio task
    /// that POSTs the event. The caller is never blocked, and errors
    /// are logged at `warn` level.
    pub fn emit(&self, event_type: &str, payload: NotificationPayload) {
        if !self.enabled {
            return;
        }

        let event = Self::build_event(event_type, payload);
        let url = format!("{}/api/events", self.base_url);
        let client = self.client.clone();
        let api_key = self.api_key.clone();

        tokio::spawn(async move {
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
                        error = %e,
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
