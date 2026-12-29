//! NATS consumer -- message deserialization and validation.
//!
//! Subscribes to `sensors.>` NATS subject, deserializes JSON sensor
//! messages, resolves tenant via TenantResolver, validates readings,
//! auto-registers unknown devices, and pushes into BatchBuffer.
//! After each successful flush, passes the batch to the anomaly
//! detector for rule evaluation.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use serde::Deserialize;
use sqlx::PgPool;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tracing::{info, warn};
use uuid::Uuid;

use crate::anomaly::evaluator::evaluate_batch;
use crate::consumer::batch::{BatchBuffer, ValidatedReading};
use crate::consumer::devices::{DeviceRegistrationCache, ensure_device_belongs_to_tenant};
use crate::shared::notifications::NotificationEmitter;
use crate::shared::tenant::TenantResolver;
use crate::shared::workflows::WorkflowTrigger;

/// Maximum accepted NATS message payload size (64 KiB) to guard against oversized JSON DoS.
pub const MAX_MESSAGE_BYTES: usize = 64 * 1024;
/// NATS connection timeout.
const NATS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// NATS request/flush timeout.
const NATS_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Raw sensor message received from NATS.
///
/// Deserialized from JSON published to `sensors.>` subjects.
/// The `timestamp` field is optional -- if missing, the server
/// receive time (UTC) is used.
#[derive(Debug, Deserialize)]
pub struct SensorMessage {
    pub device_id: Uuid,
    pub metric: String,
    pub value: f64,
    pub unit: String,
    pub timestamp: Option<String>,
    pub tenant_api_key: String,
}

/// Validate that a sensor reading has finite value and safe non-empty
/// metric/unit fields.
///
/// Returns `Ok(())` if valid, `Err(reason)` if invalid.
pub fn validate_reading(value: f64, metric: &str, unit: &str) -> Result<(), String> {
    if !value.is_finite() {
        return Err(format!("value must be finite, got {value}"));
    }
    if metric.trim().is_empty() {
        return Err("metric must not be empty".to_string());
    }
    if metric.len() > 128 {
        return Err(format!("metric exceeds max length 128 (got {})", metric.len()));
    }
    if metric
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || c == '*' || c == '>')
    {
        return Err("metric contains invalid characters".to_string());
    }
    if unit.trim().is_empty() {
        return Err("unit must not be empty".to_string());
    }
    if unit.len() > 64 {
        return Err(format!("unit exceeds max length 64 (got {})", unit.len()));
    }
    if unit.chars().any(|c| c.is_control()) {
        return Err("unit contains control characters".to_string());
    }
    Ok(())
}

/// Build hardened NATS connection options with explicit connect and request timeouts.
pub fn connect_options(nats_token: Option<&str>) -> async_nats::ConnectOptions {
    let mut opts = async_nats::ConnectOptions::new()
        .connection_timeout(NATS_CONNECT_TIMEOUT)
        .request_timeout(Some(NATS_REQUEST_TIMEOUT));
    if let Some(token) = nats_token.filter(|t| !t.is_empty()) {
        opts = opts.token(token.to_string());
    }
    opts
}

/// Parse a SensorMessage into a ValidatedReading.
///
/// Uses the provided timestamp if present and parseable as RFC 3339,
/// otherwise falls back to the server receive time (UTC).
pub fn parse_sensor_message(
    msg: &SensorMessage,
    tenant_id: Uuid,
) -> Result<ValidatedReading, String> {
    let time = match &msg.timestamp {
        Some(ts) => OffsetDateTime::parse(ts, &Rfc3339)
            .map_err(|e| format!("invalid timestamp '{ts}': {e}"))?,
        None => OffsetDateTime::now_utc(),
    };

    Ok(ValidatedReading {
        time,
        tenant_id,
        device_id: msg.device_id,
        metric: msg.metric.clone(),
        value: msg.value,
        unit: msg.unit.clone(),
        quality: "good".to_string(),
    })
}

/// Run the NATS consumer loop.
///
/// Subscribes to the given subject pattern, deserializes messages,
/// resolves tenants, validates readings, auto-registers unknown
/// devices, and pushes into the batch buffer. After each successful
/// flush, passes the batch to the anomaly detector. Invalid messages
/// are logged at `warn` and dropped.
#[allow(clippy::too_many_arguments)]
pub async fn run_consumer(
    nats_url: &str,
    subject: &str,
    nats_token: Option<&str>,
    tenant_resolver: Arc<TenantResolver>,
    batch_buffer: Arc<BatchBuffer>,
    pool: PgPool,
    notification_emitter: NotificationEmitter,
    workflow_trigger: WorkflowTrigger,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_consumer_with_status(
        nats_url,
        subject,
        nats_token,
        tenant_resolver,
        batch_buffer,
        pool,
        notification_emitter,
        workflow_trigger,
        |_| {},
    )
    .await
}

/// Wait until the shutdown watch channel observes `true`.
async fn wait_for_shutdown(shutdown: &mut tokio::sync::watch::Receiver<bool>) {
    while !*shutdown.borrow_and_update() {
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
            return;
        }
    }
}

/// Verify that `device_id` belongs to `tenant_id`, auto-registering unknown
/// devices. Fails closed on ownership mismatch or DB error so unverified
/// readings are never buffered.
pub async fn check_device_tenant_ownership(
    pool: &PgPool,
    device_id: Uuid,
    tenant_id: Uuid,
    device_cache: Option<&DeviceRegistrationCache>,
) -> bool {
    match ensure_device_belongs_to_tenant(pool, device_id, tenant_id, device_cache).await {
        Ok(true) => true,
        Ok(false) => {
            warn!(
                device_id = %device_id,
                tenant_id = %tenant_id,
                "Device belongs to a different tenant, dropping message"
            );
            metrics::counter!("iot_nats_messages_invalid_total").increment(1);
            false
        }
        Err(e) => {
            warn!(
                device_id = %device_id,
                tenant_id = %tenant_id,
                error = %e,
                "Failed to verify device tenant ownership, dropping message"
            );
            metrics::counter!("iot_nats_messages_invalid_total").increment(1);
            false
        }
    }
}

/// Run the NATS consumer loop, invoking `on_connected` only after a real
/// connection and subscription have been established.
#[allow(clippy::too_many_arguments)]
pub async fn run_consumer_with_status<F>(
    nats_url: &str,
    subject: &str,
    nats_token: Option<&str>,
    tenant_resolver: Arc<TenantResolver>,
    batch_buffer: Arc<BatchBuffer>,
    pool: PgPool,
    notification_emitter: NotificationEmitter,
    workflow_trigger: WorkflowTrigger,
    on_connected: F,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    F: Fn(bool) + Send + Sync,
{
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    run_consumer_with_shutdown(
        nats_url,
        subject,
        nats_token,
        tenant_resolver,
        batch_buffer,
        pool,
        notification_emitter,
        workflow_trigger,
        shutdown_rx,
        on_connected,
    )
    .await
}

/// Run the NATS consumer loop with cooperative shutdown support, invoking
/// `on_connected` only after a real connection and subscription succeed.
#[allow(clippy::too_many_arguments)]
pub async fn run_consumer_with_shutdown<F>(
    nats_url: &str,
    subject: &str,
    nats_token: Option<&str>,
    tenant_resolver: Arc<TenantResolver>,
    batch_buffer: Arc<BatchBuffer>,
    pool: PgPool,
    notification_emitter: NotificationEmitter,
    workflow_trigger: WorkflowTrigger,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    on_connected: F,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    F: Fn(bool) + Send + Sync,
{
    let client = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => {
            on_connected(false);
            return Ok(());
        }
        res = connect_options(nats_token).connect(nats_url) => res?,
    };
    let mut subscriber = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => {
            on_connected(false);
            return Ok(());
        }
        res = client.subscribe(subject.to_string()) => res?,
    };
    let device_cache = DeviceRegistrationCache::new();

    on_connected(true);
    info!(subject, "NATS consumer subscribed");

    loop {
        let msg = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown) => {
                info!("NATS consumer received shutdown signal, stopping");
                break;
            }
            next_msg = subscriber.next() => match next_msg {
                Some(msg) => msg,
                None => break,
            },
        };
        if msg.payload.len() > MAX_MESSAGE_BYTES {
            warn!(
                size = msg.payload.len(),
                max = MAX_MESSAGE_BYTES,
                "Oversized NATS message, dropping"
            );
            metrics::counter!("iot_nats_messages_invalid_total").increment(1);
            continue;
        }

        let sensor_msg: SensorMessage = match serde_json::from_slice(&msg.payload) {
            Ok(m) => m,
            Err(e) => {
                warn!(
                    error = %e,
                    "Malformed NATS message, dropping"
                );
                metrics::counter!("iot_nats_messages_invalid_total")
                    .increment(1);
                continue;
            }
        };

        // Validate reading fields
        if let Err(reason) =
            validate_reading(sensor_msg.value, &sensor_msg.metric, &sensor_msg.unit)
        {
            warn!(
                device_id = %sensor_msg.device_id,
                reason,
                "Invalid reading, dropping"
            );
            continue;
        }

        // Resolve tenant
        let tenant = match tenant_resolver.resolve(&sensor_msg.tenant_api_key).await {
            Some(t) => t,
            None => {
                warn!(
                    device_id = %sensor_msg.device_id,
                    "Invalid tenant API key, dropping message"
                );
                continue;
            }
        };

        // Auto-register device if unknown and verify tenant ownership (fail closed)
        if !check_device_tenant_ownership(
            &pool,
            sensor_msg.device_id,
            tenant.id,
            Some(&device_cache),
        )
        .await
        {
            continue;
        }

        // Parse message into validated reading
        let reading = match parse_sensor_message(&sensor_msg, tenant.id) {
            Ok(r) => r,
            Err(reason) => {
                warn!(reason, "Failed to parse sensor message");
                continue;
            }
        };

        // Increment NATS messages received counter
        metrics::counter!("iot_nats_messages_received_total").increment(1);

        // Push into batch buffer; evaluate anomalies after flush
        match batch_buffer.push(reading).await {
            Ok(Some(flushed)) => {
                run_anomaly_evaluation(
                    &pool,
                    &client,
                    &flushed,
                    &notification_emitter,
                    &workflow_trigger,
                )
                .await;
            }
            Ok(None) => {} // buffered, not flushed yet
            Err(e) => {
                warn!(error = %e, "Failed to push reading to batch buffer");
            }
        }
    }

    on_connected(false);
    Ok(())
}

/// Run anomaly evaluation on a flushed batch. Errors are logged
/// but do not propagate — anomaly detection failures must not
/// block the ingestion pipeline.
async fn run_anomaly_evaluation(
    pool: &PgPool,
    nats_client: &async_nats::Client,
    readings: &[ValidatedReading],
    notification_emitter: &NotificationEmitter,
    workflow_trigger: &WorkflowTrigger,
) {
    match evaluate_batch(
        pool,
        nats_client,
        readings,
        notification_emitter,
        workflow_trigger,
    )
    .await
    {
        Ok(alert_ids) => {
            if !alert_ids.is_empty() {
                info!(
                    count = alert_ids.len(),
                    "Anomaly evaluation created alerts"
                );
            }
        }
        Err(e) => {
            warn!(
                error = %e,
                "Anomaly evaluation failed, continuing"
            );
        }
    }
}
