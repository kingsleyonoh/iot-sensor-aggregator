//! Batch evaluator -- orchestrates anomaly detection for a batch
//! of readings after they are flushed to the database.
//!
//! Extracts unique (tenant_id, device_id, metric) tuples, fetches
//! matching rules, evaluates each rule, checks cooldown, persists
//! alerts, and publishes NATS events.

use std::collections::HashSet;

use sqlx::PgPool;
use tracing::{info, warn};
use uuid::Uuid;

use crate::anomaly::alerts::{
    PersistAlertInput, PublishAlertInput, persist_alert,
    publish_alert_event,
};
use crate::anomaly::cooldown::check_cooldown;
use crate::anomaly::detector::{
    DeviationResult, ThresholdResult, evaluate_deviation,
    evaluate_threshold,
};
use crate::anomaly::rules::fetch_matching_rules;
use crate::consumer::batch::ValidatedReading;
use crate::shared::notifications::{NotificationEmitter, NotificationPayload};
use crate::shared::workflows::{WorkflowTrigger, WorkflowPayload};

/// A unique reading key for deduplication within a batch.
#[derive(Hash, Eq, PartialEq)]
struct ReadingKey {
    tenant_id: Uuid,
    device_id: Uuid,
    metric: String,
}

/// Evaluate a batch of readings for anomaly detection.
///
/// For each unique (tenant_id, device_id, metric) tuple in the batch:
/// 1. Fetch matching alert rules
/// 2. Evaluate each rule (threshold or deviation)
/// 3. Check cooldown before firing
/// 4. Persist alert and publish NATS event
///
/// Returns the IDs of all alerts created.
pub async fn evaluate_batch(
    pool: &PgPool,
    nats_client: &async_nats::Client,
    readings: &[ValidatedReading],
    notification_emitter: &NotificationEmitter,
    workflow_trigger: &WorkflowTrigger,
) -> Result<Vec<Uuid>, Box<dyn std::error::Error + Send + Sync>> {
    if readings.is_empty() {
        return Ok(Vec::new());
    }

    // Collect unique (tenant, device, metric) tuples with latest value
    let mut seen = HashSet::new();
    let mut unique_readings: Vec<&ValidatedReading> = Vec::new();

    for reading in readings.iter().rev() {
        let key = ReadingKey {
            tenant_id: reading.tenant_id,
            device_id: reading.device_id,
            metric: reading.metric.clone(),
        };
        if seen.insert(key) {
            unique_readings.push(reading);
        }
    }

    let mut alert_ids = Vec::new();

    for reading in &unique_readings {
        let rules = fetch_matching_rules(
            pool,
            reading.tenant_id,
            reading.device_id,
            &reading.metric,
        )
        .await?;

        for rule in &rules {
            let fired = evaluate_rule_for_reading(
                pool, rule, reading,
            )
            .await?;

            if let Some(fire_info) = fired {
                // Check cooldown
                let cooldown_mins =
                    rule.cooldown_minutes.unwrap_or(15);
                let device_id_for_rule =
                    rule.device_id.unwrap_or(reading.device_id);

                if cooldown_mins > 0 {
                    let in_cooldown = check_cooldown(
                        pool,
                        rule.id,
                        device_id_for_rule,
                        cooldown_mins,
                    )
                    .await?;

                    if in_cooldown {
                        info!(
                            rule_id = %rule.id,
                            device_id = %reading.device_id,
                            "Alert suppressed by cooldown"
                        );
                        continue;
                    }
                }

                // Persist alert
                let persist_input = PersistAlertInput {
                    tenant_id: reading.tenant_id,
                    rule_id: rule.id,
                    device_id: reading.device_id,
                    metric: &reading.metric,
                    value: reading.value,
                    threshold: rule.threshold_value,
                    baseline_mean: fire_info.baseline_mean,
                    baseline_stddev: fire_info.baseline_stddev,
                    severity: &rule.severity,
                };
                let alert_id =
                    persist_alert(pool, &persist_input).await?;

                // Publish to NATS (fire-and-forget on error)
                let publish_input = PublishAlertInput {
                    tenant_id: reading.tenant_id,
                    device_id: reading.device_id,
                    metric: &reading.metric,
                    alert_id,
                    value: reading.value,
                    threshold: rule.threshold_value,
                    severity: &rule.severity,
                };
                if let Err(e) =
                    publish_alert_event(nats_client, &publish_input)
                        .await
                {
                    warn!(
                        alert_id = %alert_id,
                        error = %e,
                        "Failed to publish alert event to NATS"
                    );
                }

                // Emit to Notification Hub (fire-and-forget)
                let timestamp =
                    time::OffsetDateTime::now_utc()
                        .format(&time::format_description::well_known::Rfc3339)
                        .unwrap_or_default();

                let event_type = match rule.severity.as_str() {
                    "critical" => "sensor.alert.critical",
                    _ => "sensor.alert.warning",
                };

                notification_emitter.emit(
                    event_type,
                    NotificationPayload {
                        device_name: reading.device_id.to_string(),
                        device_id: reading.device_id.to_string(),
                        metric: reading.metric.clone(),
                        value: reading.value,
                        threshold: rule.threshold_value,
                        severity: rule.severity.clone(),
                        rule_condition: rule.condition_type.clone(),
                        timestamp: timestamp.clone(),
                    },
                );

                // Trigger Workflow Engine for critical alerts
                if rule.severity == "critical" {
                    workflow_trigger.trigger(WorkflowPayload {
                        alert_id: alert_id.to_string(),
                        device_id: reading.device_id.to_string(),
                        device_name: reading.device_id.to_string(),
                        metric: reading.metric.clone(),
                        value: reading.value,
                        threshold: rule.threshold_value,
                        severity: rule.severity.clone(),
                        rule_condition: rule.condition_type.clone(),
                        timestamp,
                        iot_api_url: String::new(),
                    });
                }

                // Increment alert metrics counter
                metrics::counter!(
                    "iot_alerts_fired_total",
                    "severity" => rule.severity.clone()
                )
                .increment(1);

                info!(
                    alert_id = %alert_id,
                    rule_id = %rule.id,
                    device_id = %reading.device_id,
                    metric = %reading.metric,
                    "Alert fired"
                );

                alert_ids.push(alert_id);
            }
        }
    }

    Ok(alert_ids)
}

/// Info returned when a rule evaluation fires.
struct FireInfo {
    baseline_mean: Option<f64>,
    baseline_stddev: Option<f64>,
}

/// Evaluate a single rule against a reading.
///
/// Returns `Some(FireInfo)` if the rule fires, `None` otherwise.
async fn evaluate_rule_for_reading(
    pool: &PgPool,
    rule: &crate::anomaly::rules::AlertRule,
    reading: &ValidatedReading,
) -> Result<Option<FireInfo>, Box<dyn std::error::Error + Send + Sync>> {
    match rule.condition_type.as_str() {
        "above_threshold" | "below_threshold" => {
            let result = evaluate_threshold(
                &rule.condition_type,
                reading.value,
                rule.threshold_value,
            );
            match result {
                ThresholdResult::Fired => Ok(Some(FireInfo {
                    baseline_mean: None,
                    baseline_stddev: None,
                })),
                ThresholdResult::Ok => Ok(None),
            }
        }
        "deviation_from_mean" => {
            let window = rule.window_minutes.unwrap_or(60);
            let result = evaluate_deviation(
                pool,
                reading.tenant_id,
                reading.device_id,
                &reading.metric,
                reading.value,
                rule.threshold_value,
                window,
            )
            .await?;
            match result {
                DeviationResult::Fired { mean, stddev } => {
                    Ok(Some(FireInfo {
                        baseline_mean: Some(mean),
                        baseline_stddev: Some(stddev),
                    }))
                }
                DeviationResult::Ok | DeviationResult::Skipped => {
                    Ok(None)
                }
            }
        }
        other => {
            warn!(
                condition_type = other,
                "Unknown condition type, skipping rule"
            );
            Ok(None)
        }
    }
}
