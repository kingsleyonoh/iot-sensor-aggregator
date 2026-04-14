//! Tests for API input validation patterns — domain enum deserialization
//! and validation helper functions.

use iot_sensor_aggregator::api::validation::{
    AlertStatus, ConditionType, Quality, Severity,
    collect_error, fail_if_errors, require_finite, require_non_empty,
    require_positive,
};

// ── ConditionType deserialization ──

#[test]
fn condition_type_deserializes_above_threshold() {
    let ct: ConditionType =
        serde_json::from_str(r#""above_threshold""#).unwrap();
    assert_eq!(ct, ConditionType::AboveThreshold);
    assert_eq!(ct.as_str(), "above_threshold");
}

#[test]
fn condition_type_deserializes_below_threshold() {
    let ct: ConditionType =
        serde_json::from_str(r#""below_threshold""#).unwrap();
    assert_eq!(ct, ConditionType::BelowThreshold);
    assert_eq!(ct.as_str(), "below_threshold");
}

#[test]
fn condition_type_deserializes_deviation_from_mean() {
    let ct: ConditionType =
        serde_json::from_str(r#""deviation_from_mean""#).unwrap();
    assert_eq!(ct, ConditionType::DeviationFromMean);
    assert_eq!(ct.as_str(), "deviation_from_mean");
}

#[test]
fn condition_type_rejects_invalid_value() {
    let result: Result<ConditionType, _> =
        serde_json::from_str(r#""invalid_type""#);
    assert!(result.is_err());
}

#[test]
fn condition_type_serializes_to_snake_case() {
    let json = serde_json::to_string(&ConditionType::DeviationFromMean).unwrap();
    assert_eq!(json, r#""deviation_from_mean""#);
}

// ── Severity deserialization ──

#[test]
fn severity_deserializes_all_variants() {
    let info: Severity = serde_json::from_str(r#""info""#).unwrap();
    assert_eq!(info, Severity::Info);
    assert_eq!(info.as_str(), "info");

    let warning: Severity = serde_json::from_str(r#""warning""#).unwrap();
    assert_eq!(warning, Severity::Warning);
    assert_eq!(warning.as_str(), "warning");

    let critical: Severity = serde_json::from_str(r#""critical""#).unwrap();
    assert_eq!(critical, Severity::Critical);
    assert_eq!(critical.as_str(), "critical");
}

#[test]
fn severity_rejects_invalid_value() {
    let result: Result<Severity, _> = serde_json::from_str(r#""emergency""#);
    assert!(result.is_err());
}

// ── AlertStatus deserialization ──

#[test]
fn alert_status_deserializes_all_variants() {
    let open: AlertStatus = serde_json::from_str(r#""open""#).unwrap();
    assert_eq!(open, AlertStatus::Open);
    assert_eq!(open.as_str(), "open");

    let ack: AlertStatus = serde_json::from_str(r#""acknowledged""#).unwrap();
    assert_eq!(ack, AlertStatus::Acknowledged);

    let resolved: AlertStatus = serde_json::from_str(r#""resolved""#).unwrap();
    assert_eq!(resolved, AlertStatus::Resolved);
}

#[test]
fn alert_status_rejects_invalid_value() {
    let result: Result<AlertStatus, _> = serde_json::from_str(r#""closed""#);
    assert!(result.is_err());
}

// ── Quality deserialization ──

#[test]
fn quality_deserializes_all_variants() {
    let good: Quality = serde_json::from_str(r#""good""#).unwrap();
    assert_eq!(good, Quality::Good);

    let suspect: Quality = serde_json::from_str(r#""suspect""#).unwrap();
    assert_eq!(suspect, Quality::Suspect);

    let bad: Quality = serde_json::from_str(r#""bad""#).unwrap();
    assert_eq!(bad, Quality::Bad);
}

// ── Validation helpers ──

#[test]
fn require_non_empty_accepts_valid_string() {
    assert!(require_non_empty("name", "hello").is_ok());
}

#[test]
fn require_non_empty_rejects_empty_string() {
    assert!(require_non_empty("name", "").is_err());
}

#[test]
fn require_non_empty_rejects_whitespace_only() {
    assert!(require_non_empty("name", "   ").is_err());
}

#[test]
fn require_finite_accepts_normal_values() {
    assert!(require_finite("value", 42.5).is_ok());
    assert!(require_finite("value", 0.0).is_ok());
    assert!(require_finite("value", -100.0).is_ok());
}

#[test]
fn require_finite_rejects_nan() {
    assert!(require_finite("value", f64::NAN).is_err());
}

#[test]
fn require_finite_rejects_infinity() {
    assert!(require_finite("value", f64::INFINITY).is_err());
    assert!(require_finite("value", f64::NEG_INFINITY).is_err());
}

#[test]
fn require_positive_accepts_positive_values() {
    assert!(require_positive("window", 1).is_ok());
    assert!(require_positive("window", 100).is_ok());
}

#[test]
fn require_positive_rejects_zero() {
    assert!(require_positive("window", 0).is_err());
}

#[test]
fn require_positive_rejects_negative() {
    assert!(require_positive("window", -5).is_err());
}

// ── Collect and fail_if_errors ──

#[test]
fn collect_errors_aggregates_multiple_failures() {
    let mut errors = Vec::new();
    collect_error(&mut errors, require_non_empty("name", ""));
    collect_error(&mut errors, require_finite("value", f64::NAN));
    collect_error(&mut errors, require_non_empty("metric", "voltage"));

    // Two failures: name and value. metric passed.
    assert_eq!(errors.len(), 2);

    let result = fail_if_errors(errors);
    assert!(result.is_err());
}

#[test]
fn fail_if_errors_passes_with_no_errors() {
    let errors: Vec<String> = Vec::new();
    assert!(fail_if_errors(errors).is_ok());
}
