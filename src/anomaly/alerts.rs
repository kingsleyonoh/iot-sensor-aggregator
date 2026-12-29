//! Alert persistence and NATS event publishing.
//!
//! Inserts fired alerts into the `alerts` table with status 'open'
//! and publishes alert events to NATS for downstream consumers.

use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

/// Input data for persisting an alert to the database.
pub struct PersistAlertInput<'a> {
    pub tenant_id: Uuid,
    pub rule_id: Uuid,
    pub device_id: Uuid,
    pub metric: &'a str,
    pub value: f64,
    pub threshold: f64,
    pub baseline_mean: Option<f64>,
    pub baseline_stddev: Option<f64>,
    pub severity: &'a str,
}

/// Input data for publishing an alert event to NATS.
pub struct PublishAlertInput<'a> {
    pub tenant_id: Uuid,
    pub device_id: Uuid,
    pub metric: &'a str,
    pub alert_id: Uuid,
    pub value: f64,
    pub threshold: f64,
    pub severity: &'a str,
}

/// Payload published to NATS when an alert fires.
#[derive(Debug, Serialize)]
pub struct AlertEvent {
    pub alert_id: String,
    pub tenant_id: String,
    pub device_id: String,
    pub metric: String,
    pub value: f64,
    pub threshold: f64,
    pub severity: String,
}

/// Insert a new alert into the `alerts` table with status 'open'.
///
/// Returns the generated alert UUID.
pub async fn persist_alert(
    pool: &PgPool,
    input: &PersistAlertInput<'_>,
) -> Result<Uuid, sqlx::Error> {
    let row: (Uuid,) = sqlx::query_as(
        "INSERT INTO alerts \
         (tenant_id, rule_id, device_id, metric, value, threshold, \
          baseline_mean, baseline_stddev, severity, status) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'open') \
         RETURNING id",
    )
    .bind(input.tenant_id)
    .bind(input.rule_id)
    .bind(input.device_id)
    .bind(input.metric)
    .bind(input.value)
    .bind(input.threshold)
    .bind(input.baseline_mean)
    .bind(input.baseline_stddev)
    .bind(input.severity)
    .fetch_one(pool)
    .await?;

    Ok(row.0)
}

/// Sanitize a single NATS subject token to prevent subject separator or wildcard injection.
pub fn sanitize_subject_token(token: &str) -> String {
    let sanitized: String = token
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() || sanitized.chars().all(|c| c == '_') {
        "unknown".to_string()
    } else {
        sanitized
    }
}

/// Publish an alert event to NATS.
///
/// Subject format: `alerts.{tenant_id}.{device_id}.{metric}`
/// Payload: JSON-serialized `AlertEvent`.
pub async fn publish_alert_event(
    nats_client: &async_nats::Client,
    input: &PublishAlertInput<'_>,
) -> Result<(), async_nats::PublishError> {
    let safe_metric = sanitize_subject_token(input.metric);
    let subject = format!(
        "alerts.{}.{}.{}",
        input.tenant_id, input.device_id, safe_metric,
    );

    let event = AlertEvent {
        alert_id: input.alert_id.to_string(),
        tenant_id: input.tenant_id.to_string(),
        device_id: input.device_id.to_string(),
        metric: input.metric.to_string(),
        value: input.value,
        threshold: input.threshold,
        severity: input.severity.to_string(),
    };

    let payload = serde_json::to_vec(&event)
        .expect("AlertEvent serialization should never fail");

    nats_client.publish(subject, payload.into()).await?;

    Ok(())
}
