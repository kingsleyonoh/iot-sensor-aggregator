//! Tenant endpoints — POST /api/tenants/register and GET /api/tenants/me.
//!
//! Registration is public (no auth) and guarded by SELF_REGISTRATION_ENABLED.
//! GET /me is protected and returns the authenticated tenant's info.

use std::sync::Arc;

use argon2::password_hash::{SaltString, rand_core::OsRng};
use argon2::{Argon2, PasswordHasher};
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use rand::RngExt;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::api::middleware::AuthenticatedTenant;
use crate::api::validation::{require_max_length, require_non_empty};
use crate::shared::errors::AppError;
use crate::state::AppState;

/// Request body for tenant registration.
#[derive(Debug, Deserialize)]
pub struct RegisterRequest {
    pub name: Option<String>,
}

/// Response body for successful registration (PRD Section 5.6).
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisterResponse {
    pub id: String,
    pub name: String,
    pub api_key: String,
}

/// Response body for GET /api/tenants/me (PRD Section 5.6).
#[derive(Debug, Serialize)]
pub struct TenantMeResponse {
    pub id: String,
    pub name: String,
    pub is_active: bool,
    pub created_at: String,
}

/// POST /api/tenants/register — public endpoint, creates a new tenant.
///
/// Guarded by `SELF_REGISTRATION_ENABLED`. Generates a random API key
/// with `iot_sk_` prefix, hashes with argon2, stores in DB, and returns
/// the unhashed key (shown only once).
pub async fn register_handler(
    State(state): State<Arc<AppState>>,
    Json(body): Json<RegisterRequest>,
) -> Result<impl IntoResponse, AppError> {
    // Check if self-registration is enabled
    if !state.is_self_registration_enabled() {
        return Err(AppError::RegistrationDisabled);
    }

    // Stricter rate limit for public registration: 10/min globally
    if !state.rate_limiter.check("__registration__", 10) {
        return Err(AppError::RateLimited);
    }

    // Validate name
    let name = body.name.unwrap_or_default();
    require_non_empty("name", &name)?;
    require_max_length("name", &name, 255)?;
    let name = name.trim().to_string();

    // Generate random API key with iot_sk_ prefix
    let raw_key = generate_api_key();

    // Hash the key with argon2 off the async worker pool
    let key_hash = hash_api_key_async(raw_key.clone()).await?;

    // Extract prefix for fast lookup (first 8 chars after "iot_sk_")
    let key_prefix = extract_api_key_prefix(&raw_key);

    // Insert into database
    let tenant_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tenants (id, name, api_key_hash, api_key_prefix, is_active) \
         VALUES ($1, $2, $3, $4, true)",
    )
    .bind(tenant_id)
    .bind(&name)
    .bind(&key_hash)
    .bind(&key_prefix)
    .execute(&state.pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "Failed to insert tenant");
        AppError::InternalError("Failed to create tenant".to_string())
    })?;

    let response = RegisterResponse {
        id: tenant_id.to_string(),
        name,
        api_key: raw_key,
    };

    Ok((StatusCode::CREATED, Json(response)))
}

/// Row type for the /me query.
#[derive(Debug, sqlx::FromRow)]
struct TenantMeRow {
    is_active: Option<bool>,
    #[sqlx(rename = "created_at")]
    created_at: Option<time::OffsetDateTime>,
}

/// GET /api/tenants/me — returns the authenticated tenant's info.
///
/// Queries the database for `is_active` and `created_at` fields that
/// are not available on the cached `Tenant` struct.
pub async fn me_handler(
    State(state): State<Arc<AppState>>,
    AuthenticatedTenant(tenant): AuthenticatedTenant,
) -> Result<impl IntoResponse, AppError> {
    let row = sqlx::query_as::<_, TenantMeRow>(
        "SELECT is_active, created_at FROM tenants WHERE id = $1",
    )
    .bind(tenant.id)
    .fetch_optional(&state.pool)
    .await
    .map_err(|e| {
        tracing::error!(error = %e, "Failed to query tenant profile");
        AppError::InternalError("Failed to load tenant profile".to_string())
    })?
    .ok_or(AppError::TenantNotFound)?;

    let created_at = row
        .created_at
        .map(|t| {
            t.format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_default()
        })
        .unwrap_or_default();

    Ok(Json(TenantMeResponse {
        id: tenant.id.to_string(),
        name: tenant.name,
        is_active: row.is_active.unwrap_or(true),
        created_at,
    }))
}

/// Generate a random API key with `iot_sk_` prefix.
///
/// Format: `iot_sk_` + 32 random hex characters.
fn generate_api_key() -> String {
    let mut rng = rand::rng();
    let random_bytes: [u8; 16] = rng.random();
    let hex: String = random_bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("iot_sk_{hex}")
}

/// Extract the prefix from an API key for fast DB lookup.
///
/// For keys with `iot_sk_` prefix, returns the first 8 chars after
/// the prefix. For other keys, returns the first 8 chars.
fn extract_api_key_prefix(api_key: &str) -> String {
    if let Some(rest) = api_key.strip_prefix("iot_sk_") {
        rest.chars().take(8).collect()
    } else {
        api_key.chars().take(8).collect()
    }
}

/// Hash an API key with argon2 on Tokio's blocking thread pool.
async fn hash_api_key_async(raw_key: String) -> Result<String, AppError> {
    tokio::task::spawn_blocking(move || hash_api_key(&raw_key))
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "API key hashing task panicked or cancelled");
            AppError::InternalError("Failed to hash API key".to_string())
        })?
}

/// Hash an API key with argon2.
fn hash_api_key(raw_key: &str) -> Result<String, AppError> {
    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::default();
    let hash = argon2
        .hash_password(raw_key.as_bytes(), &salt)
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to hash API key");
            AppError::InternalError("Failed to hash API key".to_string())
        })?
        .to_string();
    Ok(hash)
}
