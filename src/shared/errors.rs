use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;

/// Consistent JSON error response structure.
///
/// All API errors return this format:
/// ```json
/// {
///   "error": {
///     "code": "DEVICE_NOT_FOUND",
///     "message": "No device found with id '...' for this tenant",
///     "details": []
///   }
/// }
/// ```
#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub error: ErrorDetail,
}

#[derive(Debug, Serialize)]
pub struct ErrorDetail {
    pub code: &'static str,
    pub message: String,
    pub details: Vec<String>,
}

/// Application error enum. Each variant maps to an HTTP status code
/// and a machine-readable error code from the PRD (Section 8b).
#[derive(Debug)]
pub enum AppError {
    /// 400 — Input fails validation (missing fields, bad types, etc.)
    ValidationError { message: String, details: Vec<String> },
    /// 404 — Device not found for the authenticated tenant
    DeviceNotFound(String),
    /// 404 — Alert not found for the authenticated tenant
    AlertNotFound(String),
    /// 404 — Alert rule not found for the authenticated tenant
    RuleNotFound(String),
    /// 409 — Attempted to acknowledge/resolve an already-resolved alert
    AlertAlreadyResolved(String),
    /// 404 — Tenant not found during resolution
    TenantNotFound,
    /// 403 — Self-registration is disabled
    RegistrationDisabled,
    /// 401 — Missing or invalid API key
    Unauthorized,
    /// 429 — Rate limit exceeded
    RateLimited,
    /// 500 — Unexpected internal error
    InternalError(String),
}

impl AppError {
    /// Machine-readable error code string.
    pub fn code(&self) -> &'static str {
        match self {
            Self::ValidationError { .. } => "VALIDATION_ERROR",
            Self::DeviceNotFound(_) => "DEVICE_NOT_FOUND",
            Self::AlertNotFound(_) => "ALERT_NOT_FOUND",
            Self::RuleNotFound(_) => "RULE_NOT_FOUND",
            Self::AlertAlreadyResolved(_) => "ALERT_ALREADY_RESOLVED",
            Self::TenantNotFound => "TENANT_NOT_FOUND",
            Self::RegistrationDisabled => "REGISTRATION_DISABLED",
            Self::Unauthorized => "UNAUTHORIZED",
            Self::RateLimited => "RATE_LIMITED",
            Self::InternalError(_) => "INTERNAL_ERROR",
        }
    }

    /// HTTP status code for this error variant.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::ValidationError { .. } => StatusCode::BAD_REQUEST,
            Self::DeviceNotFound(_) => StatusCode::NOT_FOUND,
            Self::AlertNotFound(_) => StatusCode::NOT_FOUND,
            Self::RuleNotFound(_) => StatusCode::NOT_FOUND,
            Self::AlertAlreadyResolved(_) => StatusCode::CONFLICT,
            Self::TenantNotFound => StatusCode::NOT_FOUND,
            Self::RegistrationDisabled => StatusCode::FORBIDDEN,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::RateLimited => StatusCode::TOO_MANY_REQUESTS,
            Self::InternalError(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Human-readable error message.
    fn message(&self) -> String {
        match self {
            Self::ValidationError { message, .. } => message.clone(),
            Self::DeviceNotFound(id) => {
                format!("No device found with id '{id}' for this tenant")
            }
            Self::AlertNotFound(id) => {
                format!("No alert found with id '{id}' for this tenant")
            }
            Self::RuleNotFound(id) => {
                format!("No alert rule found with id '{id}' for this tenant")
            }
            Self::AlertAlreadyResolved(id) => {
                format!("Alert '{id}' is already resolved")
            }
            Self::TenantNotFound => {
                "Tenant not found or inactive".to_string()
            }
            Self::RegistrationDisabled => {
                "Self-registration is currently disabled".to_string()
            }
            Self::Unauthorized => {
                "Missing or invalid API key".to_string()
            }
            Self::RateLimited => {
                "Rate limit exceeded. Try again later.".to_string()
            }
            Self::InternalError(msg) => {
                format!("Internal server error: {msg}")
            }
        }
    }

    /// Details array (only populated for validation errors).
    fn details(&self) -> Vec<String> {
        match self {
            Self::ValidationError { details, .. } => details.clone(),
            _ => Vec::new(),
        }
    }

    /// Build the JSON error body.
    fn to_body(&self) -> ErrorBody {
        ErrorBody {
            error: ErrorDetail {
                code: self.code(),
                message: self.message(),
                details: self.details(),
            },
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status = self.status();
        let body = self.to_body();

        let json = axum::Json(body);
        (status, json).into_response()
    }
}

impl std::fmt::Display for AppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code(), self.message())
    }
}

impl std::error::Error for AppError {}

/// Convert sqlx errors into AppError::InternalError.
/// Logs the full error server-side before returning a generic message.
impl From<sqlx::Error> for AppError {
    fn from(err: sqlx::Error) -> Self {
        tracing::error!(error = %err, "Database error");
        Self::InternalError("database operation failed".to_string())
    }
}
