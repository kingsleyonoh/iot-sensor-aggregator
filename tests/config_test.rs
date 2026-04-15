//! Tests for `AppConfig` — verifies the typed config loader correctly
//! reads environment variables, applies defaults, and rejects invalid input.
//!
//! These tests mutate process-wide env vars, so they serialize themselves
//! via a static `Mutex` to prevent data races across threads.

use std::sync::Mutex;

use iot_sensor_aggregator::config::AppConfig;

/// Global lock — every config test acquires this before touching env vars.
/// This ensures no two config tests run concurrently even under default
/// multi-threaded cargo test execution.
static ENV_LOCK: Mutex<()> = Mutex::new(());

// ── Helpers ───────────────────────────────────────────────────────

fn required_env_vars() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "DATABASE_URL",
            "postgresql://postgres:devpass@localhost:5442/iot",
        ),
        ("NATS_URL", "nats://localhost:4222"),
    ]
}

fn clear_all_config_vars() {
    let vars = [
        "HOST",
        "PORT",
        "RUST_LOG",
        "RUST_LOG_FORMAT",
        "SELF_REGISTRATION_ENABLED",
        "NATS_URL",
        "NATS_SUBJECT",
        "NATS_TOKEN",
        "DATABASE_URL",
        "DATABASE_MAX_CONNECTIONS",
        "BATCH_SIZE",
        "BATCH_FLUSH_MS",
        "ALERT_COOLDOWN_MINUTES",
        "DEVIATION_MIN_SAMPLES",
        "RAW_RETENTION_DAYS",
        "NOTIFICATION_HUB_ENABLED",
        "NOTIFICATION_HUB_URL",
        "NOTIFICATION_HUB_API_KEY",
        "WORKFLOW_ENGINE_ENABLED",
        "WORKFLOW_ENGINE_URL",
        "WORKFLOW_ENGINE_API_KEY",
        "WORKFLOW_ENGINE_WEBHOOK_PATH",
        "WORKFLOW_ENGINE_WEBHOOK_SECRET",
    ];
    for var in vars {
        // SAFETY: serialized by ENV_LOCK — only one test touches env at a time
        unsafe {
            std::env::remove_var(var);
        }
    }
}

fn set_env_vars(vars: &[(&str, &str)]) {
    for (key, value) in vars {
        // SAFETY: serialized by ENV_LOCK
        unsafe {
            std::env::set_var(key, value);
        }
    }
}

fn set_var(key: &str, value: &str) {
    // SAFETY: serialized by ENV_LOCK
    unsafe {
        std::env::set_var(key, value);
    }
}

// ── Required field tests ──────────────────────────────────────────

#[test]
fn missing_database_url_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_var("NATS_URL", "nats://localhost:4222");

    let result = AppConfig::from_env();
    assert!(result.is_err(), "Should fail when DATABASE_URL is missing");
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("DATABASE_URL"),
        "Error should mention DATABASE_URL, got: {err_msg}"
    );
}

#[test]
fn missing_nats_url_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_var("DATABASE_URL", "postgresql://localhost/iot");

    let result = AppConfig::from_env();
    assert!(result.is_err(), "Should fail when NATS_URL is missing");
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("NATS_URL"),
        "Error should mention NATS_URL, got: {err_msg}"
    );
}

#[test]
fn empty_database_url_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_var("DATABASE_URL", "");
    set_var("NATS_URL", "nats://localhost:4222");

    let result = AppConfig::from_env();
    assert!(result.is_err(), "Should fail when DATABASE_URL is empty");
}

#[test]
fn empty_nats_url_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_var("DATABASE_URL", "postgresql://localhost/iot");
    set_var("NATS_URL", "");

    let result = AppConfig::from_env();
    assert!(result.is_err(), "Should fail when NATS_URL is empty");
}

// ── Default value tests ───────────────────────────────────────────

#[test]
fn defaults_applied_when_only_required_set() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());

    let config = AppConfig::from_env().expect("Should succeed with only required vars");

    assert_eq!(config.host, "0.0.0.0");
    assert_eq!(config.port, 3000);
    assert_eq!(config.rust_log, "info");
    assert_eq!(config.rust_log_format, "pretty");
    assert!(config.self_registration_enabled);
    assert_eq!(config.nats_subject, "sensors.>");
    assert_eq!(config.nats_token, None);
    assert_eq!(config.database_max_connections, 20);
    assert_eq!(config.batch_size, 100);
    assert_eq!(config.batch_flush_ms, 500);
    assert_eq!(config.alert_cooldown_minutes, 15);
    assert_eq!(config.deviation_min_samples, 5);
    assert_eq!(config.raw_retention_days, 30);
    assert!(!config.notification_hub_enabled);
    assert_eq!(config.notification_hub_url, "http://localhost:3001");
    assert_eq!(config.notification_hub_api_key, None);
    assert!(!config.workflow_engine_enabled);
    assert_eq!(config.workflow_engine_url, "http://localhost:8000");
    assert_eq!(config.workflow_engine_api_key, None);
    assert_eq!(config.workflow_engine_webhook_path, None);
    assert_eq!(config.workflow_engine_webhook_secret, None);
}

// ── Numeric parsing tests ─────────────────────────────────────────

#[test]
fn bad_port_format_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("PORT", "not-a-number");

    let result = AppConfig::from_env();
    assert!(result.is_err(), "Should fail when PORT is not a number");
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("PORT"),
        "Error should mention PORT, got: {err_msg}"
    );
}

#[test]
fn bad_batch_size_format_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("BATCH_SIZE", "abc");

    let result = AppConfig::from_env();
    assert!(
        result.is_err(),
        "Should fail when BATCH_SIZE is not a number"
    );
    let err_msg = result.unwrap_err().to_string();
    assert!(
        err_msg.contains("BATCH_SIZE"),
        "Error should mention BATCH_SIZE, got: {err_msg}"
    );
}

#[test]
fn bad_batch_flush_ms_format_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("BATCH_FLUSH_MS", "xyz");

    let result = AppConfig::from_env();
    assert!(result.is_err());
}

#[test]
fn bad_database_max_connections_format_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("DATABASE_MAX_CONNECTIONS", "many");

    let result = AppConfig::from_env();
    assert!(result.is_err());
}

#[test]
fn bad_alert_cooldown_minutes_format_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("ALERT_COOLDOWN_MINUTES", "fifteen");

    let result = AppConfig::from_env();
    assert!(result.is_err());
}

#[test]
fn bad_deviation_min_samples_format_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("DEVIATION_MIN_SAMPLES", "five");

    let result = AppConfig::from_env();
    assert!(result.is_err());
}

#[test]
fn bad_raw_retention_days_format_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("RAW_RETENTION_DAYS", "thirty");

    let result = AppConfig::from_env();
    assert!(result.is_err());
}

// ── Boolean parsing tests ─────────────────────────────────────────

#[test]
fn self_registration_enabled_parses_false() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("SELF_REGISTRATION_ENABLED", "false");

    let config = AppConfig::from_env().expect("Should succeed");
    assert!(!config.self_registration_enabled);
}

#[test]
fn self_registration_enabled_parses_true() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("SELF_REGISTRATION_ENABLED", "true");

    let config = AppConfig::from_env().expect("Should succeed");
    assert!(config.self_registration_enabled);
}

#[test]
fn notification_hub_enabled_parses_true() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("NOTIFICATION_HUB_ENABLED", "true");

    let config = AppConfig::from_env().expect("Should succeed");
    assert!(config.notification_hub_enabled);
}

#[test]
fn workflow_engine_enabled_parses_true() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("WORKFLOW_ENGINE_ENABLED", "true");

    let config = AppConfig::from_env().expect("Should succeed");
    assert!(config.workflow_engine_enabled);
}

#[test]
fn bad_boolean_format_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("SELF_REGISTRATION_ENABLED", "yes-please");

    let result = AppConfig::from_env();
    assert!(
        result.is_err(),
        "Should fail when boolean is not true/false"
    );
}

// ── Custom override tests ─────────────────────────────────────────

#[test]
fn custom_values_override_defaults() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("HOST", "127.0.0.1");
    set_var("PORT", "8080");
    set_var("RUST_LOG", "debug");
    set_var("RUST_LOG_FORMAT", "json");
    set_var("BATCH_SIZE", "250");
    set_var("BATCH_FLUSH_MS", "1000");
    set_var("DATABASE_MAX_CONNECTIONS", "50");
    set_var("ALERT_COOLDOWN_MINUTES", "30");
    set_var("DEVIATION_MIN_SAMPLES", "10");
    set_var("RAW_RETENTION_DAYS", "90");

    let config = AppConfig::from_env().expect("Should succeed");
    assert_eq!(config.host, "127.0.0.1");
    assert_eq!(config.port, 8080);
    assert_eq!(config.rust_log, "debug");
    assert_eq!(config.rust_log_format, "json");
    assert_eq!(config.batch_size, 250);
    assert_eq!(config.batch_flush_ms, 1000);
    assert_eq!(config.database_max_connections, 50);
    assert_eq!(config.alert_cooldown_minutes, 30);
    assert_eq!(config.deviation_min_samples, 10);
    assert_eq!(config.raw_retention_days, 90);
}

// ── Optional string field tests ───────────────────────────────────

#[test]
fn nats_token_set_to_value() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("NATS_TOKEN", "my-secret-token");

    let config = AppConfig::from_env().expect("Should succeed");
    assert_eq!(config.nats_token, Some("my-secret-token".to_string()));
}

#[test]
fn nats_token_empty_string_is_none() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("NATS_TOKEN", "");

    let config = AppConfig::from_env().expect("Should succeed");
    assert_eq!(config.nats_token, None);
}

#[test]
fn notification_hub_api_key_set_to_value() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("NOTIFICATION_HUB_API_KEY", "hub-key-123");

    let config = AppConfig::from_env().expect("Should succeed");
    assert_eq!(
        config.notification_hub_api_key,
        Some("hub-key-123".to_string())
    );
}

#[test]
fn workflow_engine_optional_fields() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("WORKFLOW_ENGINE_API_KEY", "we-key");
    set_var("WORKFLOW_ENGINE_WEBHOOK_PATH", "/hooks/alerts");
    set_var("WORKFLOW_ENGINE_WEBHOOK_SECRET", "s3cret");

    let config = AppConfig::from_env().expect("Should succeed");
    assert_eq!(config.workflow_engine_api_key, Some("we-key".to_string()));
    assert_eq!(
        config.workflow_engine_webhook_path,
        Some("/hooks/alerts".to_string())
    );
    assert_eq!(
        config.workflow_engine_webhook_secret,
        Some("s3cret".to_string())
    );
}

// ── Port boundary tests ───────────────────────────────────────────

#[test]
fn port_zero_is_valid() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("PORT", "0");

    let config = AppConfig::from_env().expect("Should succeed");
    assert_eq!(config.port, 0);
}

#[test]
fn port_65535_is_valid() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("PORT", "65535");

    let config = AppConfig::from_env().expect("Should succeed");
    assert_eq!(config.port, 65535);
}

#[test]
fn port_out_of_range_fails() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_all_config_vars();
    set_env_vars(&required_env_vars());
    set_var("PORT", "70000");

    let result = AppConfig::from_env();
    assert!(
        result.is_err(),
        "Port 70000 exceeds u16 max and should fail"
    );
}
