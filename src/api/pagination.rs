//! Cursor-based pagination for time-series queries.
//!
//! Encodes a composite `(time, id)` cursor as an opaque base64 string.
//! Default page size: 100, max: 1000, min: 1.

use base64::Engine;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::shared::errors::AppError;

/// A cursor representing a position in a time-series result set.
///
/// Composed of `(time, id)` to guarantee a unique ordering even when
/// multiple readings share the same timestamp.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cursor {
    /// Serialized as ISO 8601 via serde.
    #[serde(with = "time::serde::rfc3339")]
    pub time: OffsetDateTime,
    pub id: Uuid,
}

impl Cursor {
    /// Encode the cursor as an opaque base64 string.
    pub fn encode(&self) -> String {
        let json = serde_json::to_string(self).expect("Cursor serialization cannot fail");
        base64::engine::general_purpose::STANDARD.encode(json)
    }

    /// Decode an opaque base64 cursor string back into a Cursor.
    ///
    /// Returns `AppError::ValidationError` if the string is not valid
    /// base64 or does not contain a valid cursor JSON payload.
    pub fn decode(s: &str) -> Result<Self, AppError> {
        if s.is_empty() {
            return Err(AppError::ValidationError {
                message: "Cursor must not be empty".to_string(),
                details: vec!["cursor: empty string".to_string()],
            });
        }

        let bytes = base64::engine::general_purpose::STANDARD
            .decode(s)
            .map_err(|e| AppError::ValidationError {
                message: format!("Invalid cursor encoding: {e}"),
                details: vec!["cursor: not valid base64".to_string()],
            })?;

        serde_json::from_slice::<Cursor>(&bytes).map_err(|e| AppError::ValidationError {
            message: format!("Invalid cursor format: {e}"),
            details: vec!["cursor: not a valid cursor payload".to_string()],
        })
    }
}

/// Query parameters for paginated endpoints.
///
/// Extracted from `?cursor=<base64>&page_size=<n>` via Axum's `Query`.
#[derive(Debug, Clone, Deserialize)]
pub struct PaginationParams {
    pub cursor: Option<String>,
    pub page_size: Option<usize>,
}

impl PaginationParams {
    /// Return the effective page size, clamped to [1, 1000] with default 100.
    pub fn effective_page_size(&self) -> usize {
        self.page_size.unwrap_or(100).clamp(1, 1000)
    }

    /// Decode the cursor if present.
    pub fn decode_cursor(&self) -> Result<Option<Cursor>, AppError> {
        match &self.cursor {
            Some(c) => Ok(Some(Cursor::decode(c)?)),
            None => Ok(None),
        }
    }
}

/// Paginated response wrapper.
///
/// Returns `data` plus an optional `cursor` for the next page.
/// If `cursor` is `None`, there are no more results.
#[derive(Debug, Serialize)]
pub struct PaginatedResponse<T: Serialize> {
    pub data: Vec<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}
