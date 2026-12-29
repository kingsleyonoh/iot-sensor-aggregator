//! Aggregates query endpoint — GET /api/aggregates.
//!
//! Explicit aggregate queries against readings_1m or readings_1h.
//! Client specifies bucket size (1m or 1h).

use std::sync::Arc;

use axum::Json;
use axum::extract::{Query, State};
use axum::response::IntoResponse;
use serde::Deserialize;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::api::middleware::AuthenticatedTenant;
use crate::shared::errors::AppError;
use crate::state::AppState;

/// Query parameters for GET /api/aggregates.
#[derive(Debug, Deserialize)]
pub struct AggregatesParams {
    pub device_id: Option<Uuid>,
    pub metric: Option<String>,
    pub bucket: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub page_size: Option<i64>,
}

/// An aggregate row from readings_1m or readings_1h.
#[derive(Debug, sqlx::FromRow, serde::Serialize)]
struct AggregateRow {
    bucket: OffsetDateTime,
    tenant_id: Uuid,
    device_id: Uuid,
    metric: String,
    avg_value: Option<f64>,
    min_value: Option<f64>,
    max_value: Option<f64>,
    sample_count: Option<i64>,
}

/// Parse an ISO 8601 timestamp string into OffsetDateTime.
fn parse_timestamp(s: &str) -> Result<OffsetDateTime, AppError> {
    OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).map_err(|e| {
        AppError::ValidationError {
            message: format!("Invalid timestamp: {e}"),
            details: vec![format!("timestamp: '{s}' is not valid RFC 3339")],
        }
    })
}

/// Resolve bucket param to table name. Only "1m" and "1h" are valid.
fn resolve_table(bucket: &str) -> Result<&'static str, AppError> {
    match bucket {
        "1m" => Ok("readings_1m"),
        "1h" => Ok("readings_1h"),
        _ => Err(AppError::ValidationError {
            message: format!("Invalid bucket size: '{bucket}'"),
            details: vec![
                "bucket: must be '1m' or '1h'".to_string(),
            ],
        }),
    }
}

/// GET /api/aggregates — query aggregate data.
pub async fn list_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Query(params): Query<AggregatesParams>,
) -> Result<impl IntoResponse, AppError> {
    // Validate required params
    let device_id = params.device_id.ok_or_else(|| AppError::ValidationError {
        message: "'device_id' is required".to_string(),
        details: vec!["device_id: required query parameter".to_string()],
    })?;

    let bucket = params.bucket.as_deref().ok_or_else(|| AppError::ValidationError {
        message: "'bucket' is required".to_string(),
        details: vec!["bucket: required query parameter (1m or 1h)".to_string()],
    })?;

    let table = resolve_table(bucket)?;

    let now = OffsetDateTime::now_utc();

    let from = params
        .from
        .as_deref()
        .map(parse_timestamp)
        .transpose()?
        .unwrap_or(now - time::Duration::hours(24));

    let to = params
        .to
        .as_deref()
        .map(parse_timestamp)
        .transpose()?
        .unwrap_or(now);

    let limit = params.page_size.unwrap_or(1000).clamp(1, 10000);

    let rows = if let Some(ref m) = params.metric {
        let sql = format!(
            "SELECT bucket, tenant_id, device_id, metric, avg_value, \
             min_value, max_value, sample_count \
             FROM {table} \
             WHERE tenant_id = $1 AND device_id = $2 AND metric = $5 \
               AND bucket >= $3 AND bucket <= $4 \
             ORDER BY bucket DESC \
             LIMIT $6"
        );
        sqlx::query_as::<_, AggregateRow>(&sql)
            .bind(tenant.id)
            .bind(device_id)
            .bind(from)
            .bind(to)
            .bind(m)
            .bind(limit)
            .fetch_all(&state.pool)
            .await?
    } else {
        let sql = format!(
            "SELECT bucket, tenant_id, device_id, metric, avg_value, \
             min_value, max_value, sample_count \
             FROM {table} \
             WHERE tenant_id = $1 AND device_id = $2 \
               AND bucket >= $3 AND bucket <= $4 \
             ORDER BY bucket DESC \
             LIMIT $5"
        );
        sqlx::query_as::<_, AggregateRow>(&sql)
            .bind(tenant.id)
            .bind(device_id)
            .bind(from)
            .bind(to)
            .bind(limit)
            .fetch_all(&state.pool)
            .await?
    };

    let data: Vec<serde_json::Value> = rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "bucket": r.bucket.format(&time::format_description::well_known::Rfc3339)
                    .unwrap_or_default(),
                "device_id": r.device_id.to_string(),
                "metric": r.metric,
                "avg_value": r.avg_value,
                "min_value": r.min_value,
                "max_value": r.max_value,
                "sample_count": r.sample_count,
            })
        })
        .collect();

    Ok(Json(serde_json::json!({
        "data": data,
        "bucket_size": bucket,
    })))
}
