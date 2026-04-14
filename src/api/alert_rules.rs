//! Alert rule CRUD endpoints — POST, PUT /api/alert-rules.
//!
//! - POST /api/alert-rules — create a new alert rule
//! - PUT /api/alert-rules/:id — update an existing rule

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::api::middleware::AuthenticatedTenant;
use crate::api::validation::{
    ConditionType, Severity, collect_error, fail_if_errors,
    require_finite, require_non_empty,
};
use crate::shared::errors::AppError;
use crate::state::AppState;

// ── Response types ──────────────────────────────────────────────

/// Alert rule row from the database.
#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct AlertRuleRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub device_id: Option<Uuid>,
    pub metric: String,
    pub condition_type: String,
    pub threshold_value: f64,
    pub window_minutes: Option<i32>,
    pub cooldown_minutes: Option<i32>,
    pub severity: String,
    pub enabled: Option<bool>,
    pub created_at: Option<OffsetDateTime>,
}

impl AlertRuleRow {
    fn to_json(&self) -> serde_json::Value {
        let fmt = &time::format_description::well_known::Rfc3339;
        serde_json::json!({
            "id": self.id.to_string(),
            "tenant_id": self.tenant_id.to_string(),
            "device_id": self.device_id.map(|d| d.to_string()),
            "metric": self.metric,
            "condition_type": self.condition_type,
            "threshold_value": self.threshold_value,
            "window_minutes": self.window_minutes,
            "cooldown_minutes": self.cooldown_minutes,
            "severity": self.severity,
            "enabled": self.enabled.unwrap_or(true),
            "created_at": self.created_at.map(|t| t.format(fmt).unwrap_or_default()),
        })
    }
}

// ── Request types ───────────────────────────────────────────────

/// Request body for POST /api/alert-rules.
#[derive(Debug, Deserialize)]
pub struct CreateAlertRuleRequest {
    pub metric: Option<String>,
    pub condition_type: Option<String>,
    pub threshold_value: Option<f64>,
    pub device_id: Option<Uuid>,
    pub window_minutes: Option<i32>,
    pub cooldown_minutes: Option<i32>,
    pub severity: Option<String>,
}

/// Request body for PUT /api/alert-rules/:id.
#[derive(Debug, Deserialize)]
pub struct UpdateAlertRuleRequest {
    pub metric: Option<String>,
    pub condition_type: Option<String>,
    pub threshold_value: Option<f64>,
    pub device_id: Option<Uuid>,
    pub window_minutes: Option<i32>,
    pub cooldown_minutes: Option<i32>,
    pub severity: Option<String>,
    pub enabled: Option<bool>,
}

// ── Handlers ────────────────────────────────────────────────────

/// POST /api/alert-rules — create a new alert rule.
pub async fn create_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Json(body): Json<CreateAlertRuleRequest>,
) -> Result<impl IntoResponse, AppError> {
    let metric_raw = body.metric.unwrap_or_default();
    let condition_type_raw = body.condition_type.unwrap_or_default();

    let mut errors = Vec::new();
    collect_error(&mut errors, require_non_empty("metric", &metric_raw));
    collect_error(
        &mut errors,
        require_non_empty("condition_type", &condition_type_raw),
    );

    // Validate condition_type enum value
    if !condition_type_raw.is_empty() {
        let ct_result: Result<ConditionType, _> =
            serde_json::from_value(serde_json::json!(condition_type_raw));
        if ct_result.is_err() {
            errors.push(format!(
                "condition_type: must be one of above_threshold, below_threshold, \
                 deviation_from_mean; got '{condition_type_raw}'"
            ));
        }
    }

    // threshold_value is required
    let threshold_value = match body.threshold_value {
        Some(v) => {
            collect_error(&mut errors, require_finite("threshold_value", v));
            v
        }
        None => {
            errors.push("threshold_value: required field is missing".to_string());
            0.0
        }
    };

    // Validate severity if provided
    if let Some(ref sev) = body.severity {
        let sev_result: Result<Severity, _> =
            serde_json::from_value(serde_json::json!(sev));
        if sev_result.is_err() {
            errors.push(format!(
                "severity: must be one of info, warning, critical; got '{sev}'"
            ));
        }
    }

    fail_if_errors(errors)?;

    let metric = metric_raw.trim().to_string();
    let condition_type = condition_type_raw.trim().to_string();
    let severity = body
        .severity
        .unwrap_or_else(|| "warning".to_string());
    let rule_id = Uuid::new_v4();

    let row = sqlx::query_as::<_, AlertRuleRow>(
        "INSERT INTO alert_rules \
         (id, tenant_id, device_id, metric, condition_type, threshold_value, \
          window_minutes, cooldown_minutes, severity) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) \
         RETURNING id, tenant_id, device_id, metric, condition_type, \
         threshold_value, window_minutes, cooldown_minutes, severity, \
         enabled, created_at",
    )
    .bind(rule_id)
    .bind(tenant.id)
    .bind(body.device_id)
    .bind(&metric)
    .bind(&condition_type)
    .bind(threshold_value)
    .bind(body.window_minutes)
    .bind(body.cooldown_minutes)
    .bind(&severity)
    .fetch_one(&state.pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "Failed to create alert rule");
        AppError::InternalError("Failed to create alert rule".to_string())
    })?;

    Ok((StatusCode::CREATED, Json(row.to_json())))
}

/// PUT /api/alert-rules/:id — update an existing alert rule.
pub async fn update_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Path(rule_id): Path<Uuid>,
    Json(body): Json<UpdateAlertRuleRequest>,
) -> Result<impl IntoResponse, AppError> {
    // Verify rule exists and belongs to this tenant
    let existing = sqlx::query_as::<_, AlertRuleRow>(
        "SELECT id, tenant_id, device_id, metric, condition_type, \
         threshold_value, window_minutes, cooldown_minutes, severity, \
         enabled, created_at \
         FROM alert_rules WHERE id = $1 AND tenant_id = $2",
    )
    .bind(rule_id)
    .bind(tenant.id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::RuleNotFound(rule_id.to_string()))?;

    // Validate condition_type if provided
    let mut errors = Vec::new();
    if let Some(ref ct) = body.condition_type {
        let ct_result: Result<ConditionType, _> =
            serde_json::from_value(serde_json::json!(ct));
        if ct_result.is_err() {
            errors.push(format!(
                "condition_type: must be one of above_threshold, below_threshold, \
                 deviation_from_mean; got '{ct}'"
            ));
        }
    }

    if let Some(ref sev) = body.severity {
        let sev_result: Result<Severity, _> =
            serde_json::from_value(serde_json::json!(sev));
        if sev_result.is_err() {
            errors.push(format!(
                "severity: must be one of info, warning, critical; got '{sev}'"
            ));
        }
    }

    if let Some(tv) = body.threshold_value {
        collect_error(&mut errors, require_finite("threshold_value", tv));
    }

    fail_if_errors(errors)?;

    // COALESCE optional fields
    let metric = body.metric.unwrap_or(existing.metric);
    let condition_type = body
        .condition_type
        .unwrap_or(existing.condition_type);
    let threshold_value = body
        .threshold_value
        .unwrap_or(existing.threshold_value);
    let device_id = body.device_id.or(existing.device_id);
    let window_minutes = body
        .window_minutes
        .or(existing.window_minutes);
    let cooldown_minutes = body
        .cooldown_minutes
        .or(existing.cooldown_minutes);
    let severity = body.severity.unwrap_or(existing.severity);
    let enabled = body
        .enabled
        .unwrap_or(existing.enabled.unwrap_or(true));

    let updated = sqlx::query_as::<_, AlertRuleRow>(
        "UPDATE alert_rules \
         SET metric = $1, condition_type = $2, threshold_value = $3, \
             device_id = $4, window_minutes = $5, cooldown_minutes = $6, \
             severity = $7, enabled = $8 \
         WHERE id = $9 AND tenant_id = $10 \
         RETURNING id, tenant_id, device_id, metric, condition_type, \
         threshold_value, window_minutes, cooldown_minutes, severity, \
         enabled, created_at",
    )
    .bind(&metric)
    .bind(&condition_type)
    .bind(threshold_value)
    .bind(device_id)
    .bind(window_minutes)
    .bind(cooldown_minutes)
    .bind(&severity)
    .bind(enabled)
    .bind(rule_id)
    .bind(tenant.id)
    .fetch_one(&state.pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "Failed to update alert rule");
        AppError::InternalError("Failed to update alert rule".to_string())
    })?;

    Ok(Json(updated.to_json()))
}
