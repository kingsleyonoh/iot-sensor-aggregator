//! Alert history + acknowledge/resolve endpoints.
//!
//! - GET /api/alerts — list alerts with filters and cursor pagination
//! - PUT /api/alerts/:id/acknowledge — transition open -> acknowledged
//! - PUT /api/alerts/:id/resolve — transition open|acknowledged -> resolved

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::response::IntoResponse;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::api::middleware::AuthenticatedTenant;
use crate::api::pagination::{Cursor, PaginatedResponse};
use crate::shared::errors::AppError;
use crate::state::AppState;

// ── Response types ──────────────────────────────────────────────

/// Alert row returned from the database.
#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct AlertRow {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub rule_id: Option<Uuid>,
    pub device_id: Uuid,
    pub metric: String,
    pub value: f64,
    pub threshold: f64,
    pub baseline_mean: Option<f64>,
    pub baseline_stddev: Option<f64>,
    pub severity: String,
    pub status: String,
    pub acknowledged_at: Option<OffsetDateTime>,
    pub resolved_at: Option<OffsetDateTime>,
    pub created_at: Option<OffsetDateTime>,
}

impl AlertRow {
    fn to_json(&self) -> serde_json::Value {
        let fmt = &time::format_description::well_known::Rfc3339;
        serde_json::json!({
            "id": self.id.to_string(),
            "tenant_id": self.tenant_id.to_string(),
            "rule_id": self.rule_id.map(|r| r.to_string()),
            "device_id": self.device_id.to_string(),
            "metric": self.metric,
            "value": self.value,
            "threshold": self.threshold,
            "baseline_mean": self.baseline_mean,
            "baseline_stddev": self.baseline_stddev,
            "severity": self.severity,
            "status": self.status,
            "acknowledged_at": self.acknowledged_at.map(|t| t.format(fmt).unwrap_or_default()),
            "resolved_at": self.resolved_at.map(|t| t.format(fmt).unwrap_or_default()),
            "created_at": self.created_at.map(|t| t.format(fmt).unwrap_or_default()),
        })
    }
}

// ── Query params ────────────────────────────────────────────────

/// Filters for GET /api/alerts.
#[derive(Debug, Deserialize)]
pub struct AlertListParams {
    pub device_id: Option<Uuid>,
    pub metric: Option<String>,
    pub status: Option<String>,
    pub severity: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub cursor: Option<String>,
    pub page_size: Option<usize>,
}

/// Parse an RFC 3339 timestamp string.
fn parse_timestamp(s: &str) -> Result<OffsetDateTime, AppError> {
    OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).map_err(|e| {
        AppError::ValidationError {
            message: format!("Invalid timestamp: {e}"),
            details: vec![format!("timestamp: '{s}' is not valid RFC 3339")],
        }
    })
}

// ── Handlers ────────────────────────────────────────────────────

/// GET /api/alerts — list alerts with optional filters and cursor pagination.
pub async fn list_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Query(params): Query<AlertListParams>,
) -> Result<impl IntoResponse, AppError> {
    let page_size = params.page_size.unwrap_or(100).clamp(1, 1000);
    let cursor = match &params.cursor {
        Some(c) => Some(Cursor::decode(c)?),
        None => None,
    };
    let limit = (page_size + 1) as i64;

    let from = params
        .from
        .as_deref()
        .map(parse_timestamp)
        .transpose()?;
    let to = params
        .to
        .as_deref()
        .map(parse_timestamp)
        .transpose()?;

    let rows = fetch_alerts(
        &state,
        tenant.id,
        params.device_id,
        params.metric.as_deref(),
        params.status.as_deref(),
        params.severity.as_deref(),
        from,
        to,
        cursor.as_ref(),
        limit,
    )
    .await?;

    let has_next = rows.len() > page_size;
    let items: Vec<_> = rows.iter().take(page_size).collect();

    let next_cursor = if has_next {
        items.last().and_then(|a| {
            a.created_at
                .map(|t| Cursor { time: t, id: a.id }.encode())
        })
    } else {
        None
    };

    let data: Vec<serde_json::Value> = items.iter().map(|a| a.to_json()).collect();

    Ok(Json(PaginatedResponse {
        data,
        cursor: next_cursor,
    }))
}

/// Build and execute the filtered alert query.
#[allow(clippy::too_many_arguments)]
async fn fetch_alerts(
    state: &AppState,
    tenant_id: Uuid,
    device_id: Option<Uuid>,
    metric: Option<&str>,
    status: Option<&str>,
    severity: Option<&str>,
    from: Option<OffsetDateTime>,
    to: Option<OffsetDateTime>,
    cursor: Option<&Cursor>,
    limit: i64,
) -> Result<Vec<AlertRow>, AppError> {
    // Dynamic query built with positional params.
    // We always filter by tenant_id; optional filters are appended.
    let mut sql = String::from(
        "SELECT id, tenant_id, rule_id, device_id, metric, value, threshold, \
         baseline_mean, baseline_stddev, severity, status, \
         acknowledged_at, resolved_at, created_at \
         FROM alerts WHERE tenant_id = $1",
    );
    let mut param_idx = 1u32;

    // We'll collect bind values and apply them via sqlx::query_as.
    // Since the param types differ, we build the SQL dynamically and
    // use a single query_as call with all possible bindings.
    //
    // Strategy: build param slots, always bind in order.
    // Params always present: $1 = tenant_id
    // Optional: device_id, metric, status, severity, from, to, cursor_time, cursor_id

    if device_id.is_some() {
        param_idx += 1;
        sql.push_str(&format!(" AND device_id = ${param_idx}"));
    }
    if metric.is_some() {
        param_idx += 1;
        sql.push_str(&format!(" AND metric = ${param_idx}"));
    }
    if status.is_some() {
        param_idx += 1;
        sql.push_str(&format!(" AND status = ${param_idx}"));
    }
    if severity.is_some() {
        param_idx += 1;
        sql.push_str(&format!(" AND severity = ${param_idx}"));
    }
    if from.is_some() {
        param_idx += 1;
        sql.push_str(&format!(" AND created_at >= ${param_idx}"));
    }
    if to.is_some() {
        param_idx += 1;
        sql.push_str(&format!(" AND created_at <= ${param_idx}"));
    }
    if cursor.is_some() {
        let t_idx = param_idx + 1;
        let id_idx = param_idx + 2;
        sql.push_str(&format!(
            " AND (created_at, id) < (${t_idx}, ${id_idx})"
        ));
        param_idx += 2;
    }

    param_idx += 1;
    sql.push_str(&format!(
        " ORDER BY created_at DESC, id DESC LIMIT ${param_idx}"
    ));

    // Build the query and bind params in the same order as the SQL
    let mut query = sqlx::query_as::<_, AlertRow>(&sql).bind(tenant_id);

    if let Some(did) = device_id {
        query = query.bind(did);
    }
    if let Some(m) = metric {
        query = query.bind(m.to_string());
    }
    if let Some(s) = status {
        query = query.bind(s.to_string());
    }
    if let Some(sev) = severity {
        query = query.bind(sev.to_string());
    }
    if let Some(f) = from {
        query = query.bind(f);
    }
    if let Some(t) = to {
        query = query.bind(t);
    }
    if let Some(c) = cursor {
        query = query.bind(c.time);
        query = query.bind(c.id);
    }
    query = query.bind(limit);

    let rows = query.fetch_all(&state.pool).await?;
    Ok(rows)
}

/// PUT /api/alerts/:id/acknowledge — set status to 'acknowledged'.
pub async fn acknowledge_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Path(alert_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    // Atomic conditional update to avoid TOCTOU race with concurrent resolve
    let updated = sqlx::query_as::<_, AlertRow>(
        "UPDATE alerts SET status = 'acknowledged', acknowledged_at = NOW() \
         WHERE id = $1 AND tenant_id = $2 AND status != 'resolved' \
         RETURNING id, tenant_id, rule_id, device_id, metric, value, threshold, \
         baseline_mean, baseline_stddev, severity, status, \
         acknowledged_at, resolved_at, created_at",
    )
    .bind(alert_id)
    .bind(tenant.id)
    .fetch_optional(&state.pool)
    .await?;

    match updated {
        Some(row) => Ok(Json(row.to_json())),
        None => {
            let exists: Option<(String,)> = sqlx::query_as(
                "SELECT status FROM alerts WHERE id = $1 AND tenant_id = $2",
            )
            .bind(alert_id)
            .bind(tenant.id)
            .fetch_optional(&state.pool)
            .await?;

            match exists {
                Some(_) => Err(AppError::AlertAlreadyResolved(alert_id.to_string())),
                None => Err(AppError::AlertNotFound(alert_id.to_string())),
            }
        }
    }
}

/// PUT /api/alerts/:id/resolve — set status to 'resolved'.
pub async fn resolve_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Path(alert_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    // Atomic conditional update to avoid TOCTOU race with concurrent resolve
    let updated = sqlx::query_as::<_, AlertRow>(
        "UPDATE alerts SET status = 'resolved', resolved_at = NOW() \
         WHERE id = $1 AND tenant_id = $2 AND status != 'resolved' \
         RETURNING id, tenant_id, rule_id, device_id, metric, value, threshold, \
         baseline_mean, baseline_stddev, severity, status, \
         acknowledged_at, resolved_at, created_at",
    )
    .bind(alert_id)
    .bind(tenant.id)
    .fetch_optional(&state.pool)
    .await?;

    match updated {
        Some(row) => Ok(Json(row.to_json())),
        None => {
            let exists: Option<(String,)> = sqlx::query_as(
                "SELECT status FROM alerts WHERE id = $1 AND tenant_id = $2",
            )
            .bind(alert_id)
            .bind(tenant.id)
            .fetch_optional(&state.pool)
            .await?;

            match exists {
                Some(_) => Err(AppError::AlertAlreadyResolved(alert_id.to_string())),
                None => Err(AppError::AlertNotFound(alert_id.to_string())),
            }
        }
    }
}
