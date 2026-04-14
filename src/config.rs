//! Typed configuration loader for the IoT Sensor Data Aggregator.
//!
//! Reads all environment variables from PRD Section 14, applies defaults
//! where defined, and validates required fields and numeric/boolean formats.
//! Call `AppConfig::from_env()` after `dotenvy::dotenv().ok()` in `main`.

use std::fmt;
use std::num::ParseIntError;

/// All application configuration, loaded from environment variables.
///
/// Required fields: `database_url`, `nats_url`.
/// All other fields have defaults matching the PRD Section 14 spec.
#[derive(Debug, Clone)]
pub struct AppConfig {
    // ── Server ──
    pub host: String,
    pub port: u16,
    pub rust_log: String,
    pub rust_log_format: String,

    // ── Auth ──
    pub self_registration_enabled: bool,

    // ── NATS ──
    pub nats_url: String,
    pub nats_subject: String,
    pub nats_token: Option<String>,

    // ── Database ──
    pub database_url: String,
    pub database_max_connections: u32,

    // ── Consumer ──
    pub batch_size: usize,
    pub batch_flush_ms: u64,

    // ── Anomaly Detection ──
    pub alert_cooldown_minutes: u32,
    pub deviation_min_samples: u32,

    // ── Data Retention ──
    pub raw_retention_days: u32,

    // ── Ecosystem: Notification Hub ──
    pub notification_hub_enabled: bool,
    pub notification_hub_url: String,
    pub notification_hub_api_key: Option<String>,

    // ── Ecosystem: Workflow Engine ──
    pub workflow_engine_enabled: bool,
    pub workflow_engine_url: String,
    pub workflow_engine_api_key: Option<String>,
    pub workflow_engine_webhook_path: Option<String>,
    pub workflow_engine_webhook_secret: Option<String>,
}

/// Configuration loading error.
#[derive(Debug)]
pub struct ConfigError {
    pub message: String,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Config error: {}", self.message)
    }
}

impl std::error::Error for ConfigError {}

impl From<ParseIntError> for ConfigError {
    fn from(err: ParseIntError) -> Self {
        Self {
            message: err.to_string(),
        }
    }
}

/// Read an env var, returning `Err` with the var name if missing.
fn require_env(name: &str) -> Result<String, ConfigError> {
    let val = std::env::var(name).map_err(|_| ConfigError {
        message: format!("{name} is required but not set"),
    })?;
    if val.is_empty() {
        return Err(ConfigError {
            message: format!("{name} is required but empty"),
        });
    }
    Ok(val)
}

/// Read an env var with a fallback default.
fn env_or(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

/// Read an optional env var. Returns `None` if unset or empty.
fn env_opt(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// Parse a u16 env var with a default, including the var name in errors.
fn parse_u16(name: &str, default: u16) -> Result<u16, ConfigError> {
    let raw = env_or(name, &default.to_string());
    raw.parse::<u16>().map_err(|e| ConfigError {
        message: format!("{name}: {e}"),
    })
}

/// Parse a u32 env var with a default, including the var name in errors.
fn parse_u32(name: &str, default: u32) -> Result<u32, ConfigError> {
    let raw = env_or(name, &default.to_string());
    raw.parse::<u32>().map_err(|e| ConfigError {
        message: format!("{name}: {e}"),
    })
}

/// Parse a u64 env var with a default, including the var name in errors.
fn parse_u64(name: &str, default: u64) -> Result<u64, ConfigError> {
    let raw = env_or(name, &default.to_string());
    raw.parse::<u64>().map_err(|e| ConfigError {
        message: format!("{name}: {e}"),
    })
}

/// Parse a usize env var with a default, including the var name in errors.
fn parse_usize(name: &str, default: usize) -> Result<usize, ConfigError> {
    let raw = env_or(name, &default.to_string());
    raw.parse::<usize>().map_err(|e| ConfigError {
        message: format!("{name}: {e}"),
    })
}

/// Parse a boolean env var with a default.
/// Accepts only "true" or "false" (case-insensitive).
fn parse_bool(name: &str, default: bool) -> Result<bool, ConfigError> {
    let raw = env_or(name, if default { "true" } else { "false" });
    match raw.to_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(ConfigError {
            message: format!(
                "{name}: expected 'true' or 'false', got '{raw}'"
            ),
        }),
    }
}

impl AppConfig {
    /// Load configuration from environment variables.
    ///
    /// Call `dotenvy::dotenv().ok()` before this to load `.env` files.
    /// Returns `Err(ConfigError)` if required fields are missing or
    /// values fail to parse.
    pub fn from_env() -> Result<Self, ConfigError> {
        Ok(Self {
            // Server
            host: env_or("HOST", "0.0.0.0"),
            port: parse_u16("PORT", 3000)?,
            rust_log: env_or("RUST_LOG", "info"),
            rust_log_format: env_or("RUST_LOG_FORMAT", "pretty"),

            // Auth
            self_registration_enabled: parse_bool(
                "SELF_REGISTRATION_ENABLED",
                true,
            )?,

            // NATS
            nats_url: require_env("NATS_URL")?,
            nats_subject: env_or("NATS_SUBJECT", "sensors.>"),
            nats_token: env_opt("NATS_TOKEN"),

            // Database
            database_url: require_env("DATABASE_URL")?,
            database_max_connections: parse_u32(
                "DATABASE_MAX_CONNECTIONS",
                20,
            )?,

            // Consumer
            batch_size: parse_usize("BATCH_SIZE", 100)?,
            batch_flush_ms: parse_u64("BATCH_FLUSH_MS", 500)?,

            // Anomaly detection
            alert_cooldown_minutes: parse_u32(
                "ALERT_COOLDOWN_MINUTES",
                15,
            )?,
            deviation_min_samples: parse_u32(
                "DEVIATION_MIN_SAMPLES",
                5,
            )?,

            // Data retention
            raw_retention_days: parse_u32("RAW_RETENTION_DAYS", 30)?,

            // Notification Hub
            notification_hub_enabled: parse_bool(
                "NOTIFICATION_HUB_ENABLED",
                false,
            )?,
            notification_hub_url: env_or(
                "NOTIFICATION_HUB_URL",
                "http://localhost:3001",
            ),
            notification_hub_api_key: env_opt("NOTIFICATION_HUB_API_KEY"),

            // Workflow Engine
            workflow_engine_enabled: parse_bool(
                "WORKFLOW_ENGINE_ENABLED",
                false,
            )?,
            workflow_engine_url: env_or(
                "WORKFLOW_ENGINE_URL",
                "http://localhost:8000",
            ),
            workflow_engine_api_key: env_opt("WORKFLOW_ENGINE_API_KEY"),
            workflow_engine_webhook_path: env_opt(
                "WORKFLOW_ENGINE_WEBHOOK_PATH",
            ),
            workflow_engine_webhook_secret: env_opt(
                "WORKFLOW_ENGINE_WEBHOOK_SECRET",
            ),
        })
    }
}
