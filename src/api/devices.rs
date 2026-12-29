//! Device CRUD endpoints — GET, POST, PUT /api/devices.
//!
//! All endpoints are protected via `AuthenticatedTenant` extractor.
//! Every query is tenant-scoped.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::api::middleware::AuthenticatedTenant;
use crate::api::pagination::{Cursor, PaginatedResponse, PaginationParams};
use crate::api::validation::{collect_error, fail_if_errors, require_max_length, require_non_empty};
use crate::shared::errors::AppError;
use crate::state::AppState;

// ── Response types ──────────────────────────────────────────────

/// Device representation in API responses.
#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct DeviceResponse {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: String,
    pub device_type: String,
    pub location: Option<String>,
    pub metadata: Option<serde_json::Value>,
    pub enabled: Option<bool>,
    #[sqlx(rename = "created_at")]
    pub created_at: Option<time::OffsetDateTime>,
}

/// Custom serialization: format id/tenant_id as strings, created_at as RFC3339.
impl DeviceResponse {
    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "id": self.id.to_string(),
            "tenant_id": self.tenant_id.to_string(),
            "name": self.name,
            "device_type": self.device_type,
            "location": self.location,
            "metadata": self.metadata.clone().unwrap_or(serde_json::json!({})),
            "enabled": self.enabled.unwrap_or(true),
            "created_at": self.created_at.map(|t|
                t.format(&time::format_description::well_known::Rfc3339)
                    .unwrap_or_default()
            ),
        })
    }
}

/// Latest reading per metric for GET /api/devices/:id.
#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct LatestReading {
    pub metric: String,
    pub value: f64,
    pub unit: String,
    #[sqlx(rename = "time")]
    pub time: time::OffsetDateTime,
}

/// Request body for POST /api/devices.
#[derive(Debug, Deserialize)]
pub struct CreateDeviceRequest {
    pub name: Option<String>,
    pub device_type: Option<String>,
    pub location: Option<String>,
    pub metadata: Option<serde_json::Value>,
}

/// Request body for PUT /api/devices/:id.
#[derive(Debug, Deserialize)]
pub struct UpdateDeviceRequest {
    pub name: Option<String>,
    pub device_type: Option<String>,
    pub location: Option<String>,
    pub metadata: Option<serde_json::Value>,
    pub enabled: Option<bool>,
    // tenant_id is intentionally ignored if provided
    pub tenant_id: Option<String>,
}

// ── Handlers ────────────────────────────────────────────────────

/// POST /api/devices — create a new device for the authenticated tenant.
pub async fn create_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Json(body): Json<CreateDeviceRequest>,
) -> Result<impl IntoResponse, AppError> {
    // Validate required fields
    let name_raw = body.name.unwrap_or_default();
    let device_type_raw = body.device_type.unwrap_or_default();

    let mut errors = Vec::new();
    collect_error(&mut errors, require_non_empty("name", &name_raw));
    collect_error(&mut errors, require_max_length("name", &name_raw, 255));
    collect_error(
        &mut errors,
        require_non_empty("device_type", &device_type_raw),
    );
    collect_error(&mut errors, require_max_length("device_type", &device_type_raw, 128));
    if let Some(ref loc) = body.location {
        collect_error(&mut errors, require_max_length("location", loc, 512));
    }
    fail_if_errors(errors)?;

    let name = name_raw.trim().to_string();
    let device_type = device_type_raw.trim().to_string();
    let device_id = Uuid::new_v4();

    let row = sqlx::query_as::<_, DeviceResponse>(
        "INSERT INTO devices (id, tenant_id, name, device_type, location, metadata) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         RETURNING id, tenant_id, name, device_type, location, metadata, enabled, created_at",
    )
    .bind(device_id)
    .bind(tenant.id)
    .bind(&name)
    .bind(&device_type)
    .bind(&body.location)
    .bind(&body.metadata)
    .fetch_one(&state.pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "Failed to create device");
        AppError::InternalError("Failed to create device".to_string())
    })?;

    Ok((StatusCode::CREATED, Json(row.to_json())))
}

/// GET /api/devices — list devices for the authenticated tenant.
pub async fn list_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Query(params): Query<PaginationParams>,
) -> Result<impl IntoResponse, AppError> {
    let page_size = params.effective_page_size();
    let cursor = params.decode_cursor()?;

    // Fetch page_size + 1 to detect if there's a next page
    let limit = (page_size + 1) as i64;

    let rows = if let Some(c) = cursor {
        sqlx::query_as::<_, DeviceResponse>(
            "SELECT id, tenant_id, name, device_type, location, metadata, enabled, created_at \
             FROM devices \
             WHERE tenant_id = $1 AND enabled = true \
               AND (created_at, id) < ($2, $3) \
             ORDER BY created_at DESC, id DESC \
             LIMIT $4",
        )
        .bind(tenant.id)
        .bind(c.time)
        .bind(c.id)
        .bind(limit)
        .fetch_all(&state.pool)
        .await?
    } else {
        sqlx::query_as::<_, DeviceResponse>(
            "SELECT id, tenant_id, name, device_type, location, metadata, enabled, created_at \
             FROM devices \
             WHERE tenant_id = $1 AND enabled = true \
             ORDER BY created_at DESC, id DESC \
             LIMIT $2",
        )
        .bind(tenant.id)
        .bind(limit)
        .fetch_all(&state.pool)
        .await?
    };

    let has_next = rows.len() > page_size;
    let items: Vec<_> = rows.iter().take(page_size).collect();

    let next_cursor = if has_next {
        items.last().and_then(|d| {
            d.created_at.map(|t| Cursor { time: t, id: d.id }.encode())
        })
    } else {
        None
    };

    let data: Vec<serde_json::Value> = items.iter().map(|d| d.to_json()).collect();

    Ok(Json(PaginatedResponse {
        data,
        cursor: next_cursor,
    }))
}

/// GET /api/devices/:id — single device with latest readings.
pub async fn get_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Path(device_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    let device = sqlx::query_as::<_, DeviceResponse>(
        "SELECT id, tenant_id, name, device_type, location, metadata, enabled, created_at \
         FROM devices \
         WHERE id = $1 AND tenant_id = $2",
    )
    .bind(device_id)
    .bind(tenant.id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::DeviceNotFound(device_id.to_string()))?;

    // DISTINCT ON subquery for latest reading per metric
    let readings = sqlx::query_as::<_, LatestReading>(
        "SELECT DISTINCT ON (metric) metric, value, unit, time \
         FROM readings \
         WHERE device_id = $1 AND tenant_id = $2 \
         ORDER BY metric, time DESC",
    )
    .bind(device_id)
    .bind(tenant.id)
    .fetch_all(&state.pool)
    .await?;

    let readings_json: Vec<serde_json::Value> = readings
        .iter()
        .map(|r| {
            serde_json::json!({
                "metric": r.metric,
                "value": r.value,
                "unit": r.unit,
                "time": r.time.format(&time::format_description::well_known::Rfc3339)
                    .unwrap_or_default(),
            })
        })
        .collect();

    Ok(Json(serde_json::json!({
        "device": device.to_json(),
        "latest_readings": readings_json,
    })))
}

/// PUT /api/devices/:id — update device fields.
///
/// Cannot change tenant_id. If `tenant_id` is in the body, it is ignored.
pub async fn update_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Path(device_id): Path<Uuid>,
    Json(body): Json<UpdateDeviceRequest>,
) -> Result<impl IntoResponse, AppError> {
    // Verify device exists and belongs to this tenant
    let existing = sqlx::query_as::<_, DeviceResponse>(
        "SELECT id, tenant_id, name, device_type, location, metadata, enabled, created_at \
         FROM devices \
         WHERE id = $1 AND tenant_id = $2",
    )
    .bind(device_id)
    .bind(tenant.id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| AppError::DeviceNotFound(device_id.to_string()))?;

    // Validate provided fields
    let mut errors = Vec::new();
    if let Some(ref n) = body.name {
        collect_error(&mut errors, require_non_empty("name", n));
        collect_error(&mut errors, require_max_length("name", n, 255));
    }
    if let Some(ref dt) = body.device_type {
        collect_error(&mut errors, require_non_empty("device_type", dt));
        collect_error(&mut errors, require_max_length("device_type", dt, 128));
    }
    if let Some(ref loc) = body.location {
        collect_error(&mut errors, require_max_length("location", loc, 512));
    }
    fail_if_errors(errors)?;

    // Build update with COALESCE for optional fields
    let name = body.name.unwrap_or(existing.name.clone());
    let device_type = body.device_type.unwrap_or(existing.device_type.clone());
    let location = body.location.or(existing.location.clone());
    let metadata = body
        .metadata
        .or(existing.metadata.clone());
    let enabled = body.enabled.unwrap_or(existing.enabled.unwrap_or(true));

    let updated = sqlx::query_as::<_, DeviceResponse>(
        "UPDATE devices \
         SET name = $1, device_type = $2, location = $3, metadata = $4, enabled = $5 \
         WHERE id = $6 AND tenant_id = $7 \
         RETURNING id, tenant_id, name, device_type, location, metadata, enabled, created_at",
    )
    .bind(&name)
    .bind(&device_type)
    .bind(&location)
    .bind(&metadata)
    .bind(enabled)
    .bind(device_id)
    .bind(tenant.id)
    .fetch_one(&state.pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "Failed to update device");
        AppError::InternalError("Failed to update device".to_string())
    })?;

    Ok(Json(updated.to_json()))
}

/// DELETE /api/devices/:id — soft-disable a device.
///
/// Sets `enabled = false` on the device. Does NOT delete readings.
/// Returns `{ "disabled": true }` on success.
/// Returns 404 if the device does not exist or belongs to another tenant.
pub async fn delete_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
    Path(device_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    // Verify device exists and belongs to this tenant
    let result = sqlx::query(
        "UPDATE devices SET enabled = false \
         WHERE id = $1 AND tenant_id = $2 \
         RETURNING id",
    )
    .bind(device_id)
    .bind(tenant.id)
    .fetch_optional(&state.pool)
    .await?;

    if result.is_none() {
        return Err(AppError::DeviceNotFound(device_id.to_string()));
    }

    Ok(Json(serde_json::json!({ "disabled": true })))
}
