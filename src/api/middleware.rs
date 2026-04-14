//! API key authentication middleware.
//!
//! Extracts the `X-API-Key` header, resolves the tenant via
//! TenantResolver, and injects the `Tenant` into request extensions.
//! Returns 401 UNAUTHORIZED if the header is missing or invalid.

use std::sync::Arc;

use axum::extract::FromRequestParts;
use axum::http::request::Parts;

use crate::shared::errors::AppError;
use crate::shared::tenant::Tenant;
use crate::state::AppState;

/// Extractor that authenticates the request via X-API-Key header.
///
/// On success, the resolved `Tenant` is available to the handler.
/// On failure, returns 401 UNAUTHORIZED with a JSON error body.
///
/// Usage in a handler:
/// ```ignore
/// async fn my_handler(tenant: AuthenticatedTenant) -> impl IntoResponse {
///     let tenant_id = tenant.0.id;
///     // ...
/// }
/// ```
pub struct AuthenticatedTenant(pub Tenant);

impl FromRequestParts<Arc<AppState>> for AuthenticatedTenant {
    type Rejection = AppError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        // Read X-API-Key header
        let api_key = parts
            .headers
            .get("X-API-Key")
            .and_then(|v| v.to_str().ok())
            .ok_or(AppError::Unauthorized)?;

        if api_key.is_empty() {
            return Err(AppError::Unauthorized);
        }

        // Resolve tenant via TenantResolver
        let tenant = state
            .tenant_resolver
            .resolve(api_key)
            .await
            .ok_or(AppError::Unauthorized)?;

        if !tenant.is_active {
            return Err(AppError::Unauthorized);
        }

        // Check rate limit: 100 requests/min per API key
        if !state.rate_limiter.check(api_key, 100) {
            return Err(AppError::RateLimited);
        }

        Ok(AuthenticatedTenant(tenant))
    }
}
