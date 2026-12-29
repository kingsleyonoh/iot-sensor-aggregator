//! NATS consumer tests — message deserialization, missing timestamp fallback,
//! malformed JSON handling, tenant resolution, reading validation.
//!
//! These are unit-style tests that don't require a real NATS connection.
//! They test the parsing and validation logic directly.

use uuid::Uuid;

use iot_sensor_aggregator::consumer::nats::{
    SensorMessage, check_device_tenant_ownership, parse_sensor_message, validate_reading,
};

// ═══════════════════════════════════════════════════════════════════
// Message Deserialization
// ═══════════════════════════════════════════════════════════════════

#[test]
fn deserialize_valid_message_with_all_fields() {
    let json = serde_json::json!({
        "device_id": "550e8400-e29b-41d4-a716-446655440000",
        "metric": "temperature",
        "value": 22.5,
        "unit": "celsius",
        "timestamp": "2026-04-14T10:30:00Z",
        "tenant_api_key": "test-api-key-123"
    });

    let result: Result<SensorMessage, _> = serde_json::from_value(json);
    assert!(result.is_ok(), "Expected valid deserialization");
    let msg = result.unwrap();
    assert_eq!(msg.metric, "temperature");
    assert_eq!(msg.value, 22.5);
    assert_eq!(msg.unit, "celsius");
    assert!(msg.timestamp.is_some());
    assert_eq!(msg.tenant_api_key, "test-api-key-123");
}

#[test]
fn deserialize_message_without_timestamp() {
    let json = serde_json::json!({
        "device_id": "550e8400-e29b-41d4-a716-446655440000",
        "metric": "humidity",
        "value": 65.0,
        "unit": "percent",
        "tenant_api_key": "test-api-key-456"
    });

    let result: Result<SensorMessage, _> = serde_json::from_value(json);
    assert!(
        result.is_ok(),
        "Expected valid deserialization without timestamp"
    );
    let msg = result.unwrap();
    assert!(msg.timestamp.is_none());
}

#[test]
fn deserialize_malformed_json_returns_error() {
    let json = serde_json::json!({
        "device_id": "not-a-uuid",
        "metric": "temperature",
        "value": "not-a-number",
        "unit": "celsius",
        "tenant_api_key": "key"
    });

    let result: Result<SensorMessage, _> = serde_json::from_value(json);
    assert!(result.is_err(), "Expected error for malformed value field");
}

#[test]
fn deserialize_missing_required_field_returns_error() {
    // Missing 'metric' field
    let json = serde_json::json!({
        "device_id": "550e8400-e29b-41d4-a716-446655440000",
        "value": 22.5,
        "unit": "celsius",
        "tenant_api_key": "key"
    });

    let result: Result<SensorMessage, _> = serde_json::from_value(json);
    assert!(result.is_err(), "Expected error for missing metric field");
}

// ═══════════════════════════════════════════════════════════════════
// Timestamp Fallback
// ═══════════════════════════════════════════════════════════════════

#[test]
fn parse_message_uses_provided_timestamp() {
    let msg = SensorMessage {
        device_id: Uuid::new_v4(),
        metric: "temperature".to_string(),
        value: 22.5,
        unit: "celsius".to_string(),
        timestamp: Some("2026-04-14T10:30:00Z".to_string()),
        tenant_api_key: "key".to_string(),
    };

    let tenant_id = Uuid::new_v4();
    let result = parse_sensor_message(&msg, tenant_id);
    assert!(result.is_ok());
    let reading = result.unwrap();
    // The parsed timestamp should match the provided one
    // 2026-04-14T10:30:00Z in unix time
    let expected = time::OffsetDateTime::parse(
        "2026-04-14T10:30:00Z",
        &time::format_description::well_known::Rfc3339,
    )
    .unwrap();
    assert_eq!(reading.time.unix_timestamp(), expected.unix_timestamp());
}

#[test]
fn parse_message_uses_server_time_when_timestamp_missing() {
    let msg = SensorMessage {
        device_id: Uuid::new_v4(),
        metric: "temperature".to_string(),
        value: 22.5,
        unit: "celsius".to_string(),
        timestamp: None,
        tenant_api_key: "key".to_string(),
    };

    let tenant_id = Uuid::new_v4();
    let result = parse_sensor_message(&msg, tenant_id);
    assert!(result.is_ok());
    let reading = result.unwrap();
    // Server time should be recent (within last 5 seconds)
    let now = time::OffsetDateTime::now_utc();
    let diff = (now - reading.time).whole_seconds().unsigned_abs();
    assert!(diff < 5, "Server time should be close to now, diff={diff}s");
}

// ═══════════════════════════════════════════════════════════════════
// Reading Validation
// ═══════════════════════════════════════════════════════════════════

#[test]
fn validate_rejects_nan_value() {
    let result = validate_reading(f64::NAN, "temperature", "celsius");
    assert!(result.is_err(), "NaN value should be rejected");
}

#[test]
fn validate_rejects_positive_infinity() {
    let result = validate_reading(f64::INFINITY, "temperature", "celsius");
    assert!(result.is_err(), "Positive infinity should be rejected");
}

#[test]
fn validate_rejects_negative_infinity() {
    let result = validate_reading(f64::NEG_INFINITY, "temperature", "celsius");
    assert!(result.is_err(), "Negative infinity should be rejected");
}

#[test]
fn validate_rejects_empty_metric() {
    let result = validate_reading(22.5, "", "celsius");
    assert!(result.is_err(), "Empty metric should be rejected");
}

#[test]
fn validate_rejects_whitespace_only_metric() {
    let result = validate_reading(22.5, "   ", "celsius");
    assert!(result.is_err(), "Whitespace-only metric should be rejected");
}

#[test]
fn validate_rejects_empty_unit() {
    let result = validate_reading(22.5, "temperature", "");
    assert!(result.is_err(), "Empty unit should be rejected");
}

#[test]
fn validate_accepts_valid_reading() {
    let result = validate_reading(22.5, "temperature", "celsius");
    assert!(result.is_ok(), "Valid reading should pass");
}

#[test]
fn validate_accepts_zero_value() {
    let result = validate_reading(0.0, "temperature", "celsius");
    assert!(result.is_ok(), "Zero is a valid finite value");
}

#[test]
fn validate_accepts_negative_value() {
    let result = validate_reading(-40.0, "temperature", "celsius");
    assert!(result.is_ok(), "Negative values are valid");
}

// ═══════════════════════════════════════════════════════════════════
// Fail-Closed Tenant Ownership Verification
// ═══════════════════════════════════════════════════════════════════

#[tokio::test]
async fn check_device_tenant_ownership_fails_closed_on_db_error() {
    let lazy_pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(250))
        .connect_lazy("postgresql://invalid:invalid@127.0.0.1:1/none")
        .expect("lazy pool");

    let device_id = Uuid::new_v4();
    let tenant_id = Uuid::new_v4();

    assert!(
        !check_device_tenant_ownership(&lazy_pool, device_id, tenant_id, None).await,
        "DB error during tenant ownership check must fail closed"
    );
}
