use serde::{Deserialize, Serialize};

use crate::shared::errors::AppError;

/// Alert rule condition types (PRD Section 4.4).
///
/// Deserialized from JSON via serde. Invalid values produce a
/// deserialization error which the handler converts to
/// `AppError::ValidationError`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConditionType {
    AboveThreshold,
    BelowThreshold,
    DeviationFromMean,
}

impl ConditionType {
    /// Database-compatible string representation.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AboveThreshold => "above_threshold",
            Self::BelowThreshold => "below_threshold",
            Self::DeviationFromMean => "deviation_from_mean",
        }
    }
}

impl std::fmt::Display for ConditionType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Alert severity levels (PRD Section 4.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Info,
    Warning,
    Critical,
}

impl Severity {
    /// Database-compatible string representation.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Warning => "warning",
            Self::Critical => "critical",
        }
    }
}

impl std::fmt::Display for Severity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Alert status values (PRD Section 4.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertStatus {
    Open,
    Acknowledged,
    Resolved,
}

impl AlertStatus {
    /// Database-compatible string representation.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Acknowledged => "acknowledged",
            Self::Resolved => "resolved",
        }
    }
}

impl std::fmt::Display for AlertStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reading quality values (PRD Section 4.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Quality {
    Good,
    Suspect,
    Bad,
}

impl Quality {
    /// Database-compatible string representation.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Good => "good",
            Self::Suspect => "suspect",
            Self::Bad => "bad",
        }
    }
}

impl std::fmt::Display for Quality {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Validate that a string is not empty after trimming.
/// Returns `Err(AppError::ValidationError)` with the field name if empty.
pub fn require_non_empty(field: &str, value: &str) -> Result<(), AppError> {
    if value.trim().is_empty() {
        return Err(AppError::ValidationError {
            message: format!("'{field}' must not be empty"),
            details: vec![format!("{field}: required field is empty")],
        });
    }
    Ok(())
}

/// Validate that a string does not exceed a maximum length.
/// Returns `Err(AppError::ValidationError)` with the field name if too long.
pub fn require_max_length(field: &str, value: &str, max_len: usize) -> Result<(), AppError> {
    if value.len() > max_len {
        return Err(AppError::ValidationError {
            message: format!("'{field}' exceeds maximum length of {max_len}"),
            details: vec![format!(
                "{field}: length {} exceeds maximum {max_len}",
                value.len()
            )],
        });
    }
    Ok(())
}

/// Validate that a floating-point value is finite (not NaN or Infinity).
pub fn require_finite(field: &str, value: f64) -> Result<(), AppError> {
    if !value.is_finite() {
        return Err(AppError::ValidationError {
            message: format!("'{field}' must be a finite number"),
            details: vec![format!("{field}: NaN and Infinity are not allowed")],
        });
    }
    Ok(())
}

/// Validate that an integer value is positive (> 0).
pub fn require_positive(field: &str, value: i32) -> Result<(), AppError> {
    if value <= 0 {
        return Err(AppError::ValidationError {
            message: format!("'{field}' must be a positive integer"),
            details: vec![format!("{field}: must be > 0, got {value}")],
        });
    }
    Ok(())
}

/// Collect multiple validation errors into a single `AppError`.
///
/// Usage:
/// ```ignore
/// let mut errors = Vec::new();
/// collect_error(&mut errors, require_non_empty("name", &input.name));
/// collect_error(&mut errors, require_finite("threshold", input.threshold));
/// fail_if_errors(errors)?;
/// ```
pub fn collect_error(errors: &mut Vec<String>, result: Result<(), AppError>) {
    if let Err(AppError::ValidationError { details, .. }) = result {
        errors.extend(details);
    }
}

/// If the error list is non-empty, return a `ValidationError` with all details.
pub fn fail_if_errors(errors: Vec<String>) -> Result<(), AppError> {
    if errors.is_empty() {
        return Ok(());
    }
    Err(AppError::ValidationError {
        message: "Validation failed".to_string(),
        details: errors,
    })
}
