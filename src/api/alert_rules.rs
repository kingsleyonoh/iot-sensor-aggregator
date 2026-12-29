//! Alert rule CRUD endpoints — GET, POST, PUT, DELETE /api/alert-rules.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::api::middleware::AuthenticatedTenant;
use crate::api::pagination::{Cursor, PaginatedResponse};
use crate::api::validation::{
    ConditionType, Severity, collect_error, fail_if_errors,
    require_finite, require_max_length, require_non_empty,
};
use crate::shared::errors::AppError;
use crate::state::AppState;

// ── Row / request types ─────────────────────────────────────────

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

#[derive(Debug, Deserialize)]
pub struct AlertRuleListParams {
    pub cursor: Option<String>,
    pub page_size: Option<usize>,
}

/// Shared SQL columns for SELECT queries on alert_rules.
const RULE_COLS: &str = "id, tenant_id, device_id, metric, condition_type, \
    threshold_value, window_minutes, cooldown_minutes, severity, enabled, created_at";

// ── Validation helpers ──────────────────────────────────────────

fn validate_condition_type(errors: &mut Vec<String>, ct: &str) {
    let r: Result<ConditionType, _> = serde_json::from_value(serde_json::json!(ct));
    if r.is_err() {
        errors.push(format!(
            "condition_type: must be one of above_threshold, below_threshold, \
             deviation_from_mean; got '{ct}'"
        ));
    }
}

fn validate_severity(errors: &mut Vec<String>, sev: &str) {
    let r: Result<Severity, _> = serde_json::from_value(serde_json::json!(sev));
    if r.is_err() {
        errors.push(format!(
            "severity: must be one of info, warning, critical; got '{sev}'"
        ));
    }
}

// ── GET /api/alert-rules ────────────────────────────────────────

pub async fn list_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Query(params): Query<AlertRuleListParams>,
) -> Result<impl IntoResponse, AppError> {
    let page_size = params.page_size.unwrap_or(100).clamp(1, 1000);
    let cursor = params.cursor.as_deref().map(Cursor::decode).transpose()?;
    let limit = (page_size + 1) as i64;

    let rows = if let Some(ref c) = cursor {
        sqlx::query_as::<_, AlertRuleRow>(&format!(
            "SELECT {RULE_COLS} FROM alert_rules WHERE tenant_id = $1 \
             AND (created_at, id) < ($2, $3) \
             ORDER BY created_at DESC, id DESC LIMIT $4"
        ))
        .bind(tenant.id).bind(c.time).bind(c.id).bind(limit)
        .fetch_all(&state.pool).await?
    } else {
        sqlx::query_as::<_, AlertRuleRow>(&format!(
            "SELECT {RULE_COLS} FROM alert_rules WHERE tenant_id = $1 \
             ORDER BY created_at DESC, id DESC LIMIT $2"
        ))
        .bind(tenant.id).bind(limit)
        .fetch_all(&state.pool).await?
    };

    let has_next = rows.len() > page_size;
    let items: Vec<_> = rows.iter().take(page_size).collect();
    let next_cursor = if has_next {
        items.last().and_then(|r| {
            r.created_at.map(|t| Cursor { time: t, id: r.id }.encode())
        })
    } else {
        None
    };
    let data: Vec<serde_json::Value> = items.iter().map(|r| r.to_json()).collect();
    Ok(Json(PaginatedResponse { data, cursor: next_cursor }))
}

// ── POST /api/alert-rules ───────────────────────────────────────

pub async fn create_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Json(body): Json<CreateAlertRuleRequest>,
) -> Result<impl IntoResponse, AppError> {
    let metric_raw = body.metric.unwrap_or_default();
    let ct_raw = body.condition_type.unwrap_or_default();
    let mut errors = Vec::new();

    collect_error(&mut errors, require_non_empty("metric", &metric_raw));
    collect_error(&mut errors, require_max_length("metric", &metric_raw, 128));
    collect_error(&mut errors, require_non_empty("condition_type", &ct_raw));
    if !ct_raw.is_empty() { validate_condition_type(&mut errors, &ct_raw); }
    if let Some(ref sev) = body.severity { validate_severity(&mut errors, sev); }

    let threshold_value = match body.threshold_value {
        Some(v) => { collect_error(&mut errors, require_finite("threshold_value", v)); v }
        None => { errors.push("threshold_value: required field is missing".into()); 0.0 }
    };
    fail_if_errors(errors)?;

    let rule_id = Uuid::new_v4();
    let severity = body.severity.unwrap_or_else(|| "warning".into());
    let row = sqlx::query_as::<_, AlertRuleRow>(&format!(
        "INSERT INTO alert_rules \
         (id, tenant_id, device_id, metric, condition_type, threshold_value, \
          window_minutes, cooldown_minutes, severity) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING {RULE_COLS}"
    ))
    .bind(rule_id).bind(tenant.id).bind(body.device_id)
    .bind(metric_raw.trim()).bind(ct_raw.trim()).bind(threshold_value)
    .bind(body.window_minutes).bind(body.cooldown_minutes).bind(&severity)
    .fetch_one(&state.pool).await
    .map_err(|e| {
        tracing::error!(error = %e, "Failed to create alert rule");
        AppError::InternalError("Failed to create alert rule".into())
    })?;

    Ok((StatusCode::CREATED, Json(row.to_json())))
}

// ── PUT /api/alert-rules/:id ────────────────────────────────────

pub async fn update_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Path(rule_id): Path<Uuid>,
    Json(body): Json<UpdateAlertRuleRequest>,
) -> Result<impl IntoResponse, AppError> {
    let existing = sqlx::query_as::<_, AlertRuleRow>(&format!(
        "SELECT {RULE_COLS} FROM alert_rules WHERE id = $1 AND tenant_id = $2"
    ))
    .bind(rule_id).bind(tenant.id)
    .fetch_optional(&state.pool).await?
    .ok_or_else(|| AppError::RuleNotFound(rule_id.to_string()))?;

    let mut errors = Vec::new();
    if let Some(ref m) = body.metric {
        collect_error(&mut errors, require_non_empty("metric", m));
        collect_error(&mut errors, require_max_length("metric", m, 128));
    }
    if let Some(ref ct) = body.condition_type { validate_condition_type(&mut errors, ct); }
    if let Some(ref sev) = body.severity { validate_severity(&mut errors, sev); }
    if let Some(tv) = body.threshold_value { collect_error(&mut errors, require_finite("threshold_value", tv)); }
    fail_if_errors(errors)?;

    let metric = body.metric.unwrap_or(existing.metric);
    let condition_type = body.condition_type.unwrap_or(existing.condition_type);
    let threshold_value = body.threshold_value.unwrap_or(existing.threshold_value);
    let device_id = body.device_id.or(existing.device_id);
    let window_minutes = body.window_minutes.or(existing.window_minutes);
    let cooldown_minutes = body.cooldown_minutes.or(existing.cooldown_minutes);
    let severity = body.severity.unwrap_or(existing.severity);
    let enabled = body.enabled.unwrap_or(existing.enabled.unwrap_or(true));

    let updated = sqlx::query_as::<_, AlertRuleRow>(&format!(
        "UPDATE alert_rules \
         SET metric=$1, condition_type=$2, threshold_value=$3, device_id=$4, \
             window_minutes=$5, cooldown_minutes=$6, severity=$7, enabled=$8 \
         WHERE id=$9 AND tenant_id=$10 RETURNING {RULE_COLS}"
    ))
    .bind(&metric).bind(&condition_type).bind(threshold_value)
    .bind(device_id).bind(window_minutes).bind(cooldown_minutes)
    .bind(&severity).bind(enabled).bind(rule_id).bind(tenant.id)
    .fetch_one(&state.pool).await
    .map_err(|e| {
        tracing::error!(error = %e, "Failed to update alert rule");
        AppError::InternalError("Failed to update alert rule".into())
    })?;

    Ok(Json(updated.to_json()))
}

// ── DELETE /api/alert-rules/:id ─────────────────────────────────

/// Hard delete a rule. Existing alerts are preserved (rule_id SET NULL
/// via FK constraint ON DELETE SET NULL).
pub async fn delete_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Path(rule_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    let result = sqlx::query(
        "DELETE FROM alert_rules WHERE id = $1 AND tenant_id = $2",
    )
    .bind(rule_id).bind(tenant.id)
    .execute(&state.pool).await
    .map_err(|e| {
        tracing::error!(error = %e, "Failed to delete alert rule");
        AppError::InternalError("Failed to delete alert rule".into())
    })?;

    if result.rows_affected() == 0 {
        return Err(AppError::RuleNotFound(rule_id.to_string()));
    }
    Ok(Json(serde_json::json!({ "deleted": true })))
}
