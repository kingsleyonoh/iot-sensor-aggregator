//! Readings query endpoint — GET /api/readings.
//!
//! Auto-resolution: range < 1h -> raw, 1-24h -> readings_1m, > 24h -> readings_1h.
//! Scoped by tenant_id. Cap at 90 days with X-Truncated header.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use serde::Deserialize;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::api::middleware::AuthenticatedTenant;
use crate::shared::errors::AppError;
use crate::state::AppState;

/// Maximum query range in days before truncation.
const MAX_RANGE_DAYS: i64 = 90;

/// One hour in seconds, used for resolution thresholds.
const ONE_HOUR_SECS: i64 = 3600;
/// Twenty-four hours in seconds.
const TWENTY_FOUR_HOURS_SECS: i64 = 86400;

/// Query parameters for GET /api/readings.
#[derive(Debug, Deserialize)]
pub struct ReadingsParams {
    pub device_id: Option<Uuid>,
    pub metric: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub page_size: Option<i64>,
}

/// Internal filter passed to query functions to avoid too many args.
struct QueryFilter {
    tenant_id: Uuid,
    device_id: Uuid,
    metric: Option<String>,
    from: OffsetDateTime,
    to: OffsetDateTime,
    limit: i64,
}

/// A single raw reading row.
#[derive(Debug, sqlx::FromRow, serde::Serialize)]
struct RawReading {
    #[sqlx(rename = "time")]
    time: OffsetDateTime,
    tenant_id: Uuid,
    device_id: Uuid,
    metric: String,
    value: f64,
    unit: String,
    quality: Option<String>,
}

/// An aggregate reading row from readings_1m or readings_1h.
#[derive(Debug, sqlx::FromRow, serde::Serialize)]
struct AggregateReading {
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

/// Determine which resolution to use based on the time range.
fn select_resolution(range_secs: i64) -> &'static str {
    if range_secs < ONE_HOUR_SECS {
        "raw"
    } else if range_secs < TWENTY_FOUR_HOURS_SECS {
        "1m"
    } else {
        "1h"
    }
}

/// GET /api/readings — query readings with auto-resolution.
pub async fn list_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Query(params): Query<ReadingsParams>,
) -> Result<impl IntoResponse, AppError> {
    let device_id = params.device_id.ok_or_else(|| AppError::ValidationError {
        message: "'device_id' is required".to_string(),
        details: vec!["device_id: required query parameter".to_string()],
    })?;

    let now = OffsetDateTime::now_utc();
    let from = params.from.as_deref().map(parse_timestamp).transpose()?
        .unwrap_or(now - time::Duration::hours(1));
    let to = params.to.as_deref().map(parse_timestamp).transpose()?
        .unwrap_or(now);

    // Check 90-day cap
    let max_from = to - time::Duration::days(MAX_RANGE_DAYS);
    let (effective_from, truncated) = if from < max_from {
        (max_from, true)
    } else {
        (from, false)
    };

    let range_secs = (to - effective_from).whole_seconds();
    let resolution = select_resolution(range_secs);

    let filter = QueryFilter {
        tenant_id: tenant.id,
        device_id,
        metric: params.metric,
        from: effective_from,
        to,
        limit: params.page_size.unwrap_or(1000).clamp(1, 10000),
    };

    let mut headers = HeaderMap::new();
    if truncated {
        headers.insert("X-Truncated", "true".parse().expect("valid header"));
    }

    let readings_json = match resolution {
        "raw" => query_raw(&state, &filter).await?,
        "1m" => query_aggregate(&state, "readings_1m", &filter).await?,
        "1h" => query_aggregate(&state, "readings_1h", &filter).await?,
        _ => unreachable!(),
    };

    let body = serde_json::json!({
        "readings": readings_json,
        "resolution": resolution,
    });

    Ok((StatusCode::OK, headers, Json(body)))
}

/// Query raw readings table.
async fn query_raw(
    state: &AppState,
    f: &QueryFilter,
) -> Result<Vec<serde_json::Value>, AppError> {
    let rows = if let Some(ref m) = f.metric {
        sqlx::query_as::<_, RawReading>(
            "SELECT time, tenant_id, device_id, metric, value, unit, quality \
             FROM readings \
             WHERE tenant_id = $1 AND device_id = $2 AND metric = $5 \
               AND time >= $3 AND time <= $4 \
             ORDER BY time DESC LIMIT $6",
        )
        .bind(f.tenant_id)
        .bind(f.device_id)
        .bind(f.from)
        .bind(f.to)
        .bind(m)
        .bind(f.limit)
        .fetch_all(&state.pool)
        .await?
    } else {
        sqlx::query_as::<_, RawReading>(
            "SELECT time, tenant_id, device_id, metric, value, unit, quality \
             FROM readings \
             WHERE tenant_id = $1 AND device_id = $2 \
               AND time >= $3 AND time <= $4 \
             ORDER BY time DESC LIMIT $5",
        )
        .bind(f.tenant_id)
        .bind(f.device_id)
        .bind(f.from)
        .bind(f.to)
        .bind(f.limit)
        .fetch_all(&state.pool)
        .await?
    };

    Ok(rows.iter().map(format_raw_reading).collect())
}

/// Query an aggregate table (readings_1m or readings_1h).
async fn query_aggregate(
    state: &AppState,
    table: &str,
    f: &QueryFilter,
) -> Result<Vec<serde_json::Value>, AppError> {
    let rows = if let Some(ref m) = f.metric {
        let sql = format!(
            "SELECT bucket, tenant_id, device_id, metric, avg_value, \
             min_value, max_value, sample_count \
             FROM {table} \
             WHERE tenant_id = $1 AND device_id = $2 AND metric = $5 \
               AND bucket >= $3 AND bucket <= $4 \
             ORDER BY bucket DESC LIMIT $6"
        );
        sqlx::query_as::<_, AggregateReading>(&sql)
            .bind(f.tenant_id)
            .bind(f.device_id)
            .bind(f.from)
            .bind(f.to)
            .bind(m)
            .bind(f.limit)
            .fetch_all(&state.pool)
            .await?
    } else {
        let sql = format!(
            "SELECT bucket, tenant_id, device_id, metric, avg_value, \
             min_value, max_value, sample_count \
             FROM {table} \
             WHERE tenant_id = $1 AND device_id = $2 \
               AND bucket >= $3 AND bucket <= $4 \
             ORDER BY bucket DESC LIMIT $5"
        );
        sqlx::query_as::<_, AggregateReading>(&sql)
            .bind(f.tenant_id)
            .bind(f.device_id)
            .bind(f.from)
            .bind(f.to)
            .bind(f.limit)
            .fetch_all(&state.pool)
            .await?
    };

    Ok(rows.iter().map(format_aggregate_reading).collect())
}

/// Format a raw reading into JSON.
fn format_raw_reading(r: &RawReading) -> serde_json::Value {
    serde_json::json!({
        "time": r.time.format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_default(),
        "device_id": r.device_id.to_string(),
        "metric": r.metric,
        "value": r.value,
        "unit": r.unit,
        "quality": r.quality,
    })
}

/// Format an aggregate reading into JSON.
fn format_aggregate_reading(r: &AggregateReading) -> serde_json::Value {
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
}
