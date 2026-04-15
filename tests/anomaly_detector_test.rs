//! Threshold check tests — src/anomaly/detector.rs.
//!
//! Tests: above_threshold fires, below_threshold fires,
//! at-threshold does NOT fire.

use iot_sensor_aggregator::anomaly::detector::{evaluate_threshold, ThresholdResult};

// ===================================================================
// above_threshold — value > threshold fires
// ===================================================================

#[test]
fn above_threshold_fires_when_value_exceeds_threshold() {
    let result = evaluate_threshold("above_threshold", 51.0, 50.0);
    assert_eq!(result, ThresholdResult::Fired);
}

// ===================================================================
// above_threshold — value < threshold does not fire
// ===================================================================

#[test]
fn above_threshold_does_not_fire_when_value_below_threshold() {
    let result = evaluate_threshold("above_threshold", 49.0, 50.0);
    assert_eq!(result, ThresholdResult::Ok);
}

// ===================================================================
// above_threshold — value == threshold does NOT fire (strictly greater)
// ===================================================================

#[test]
fn above_threshold_does_not_fire_at_exact_threshold() {
    let result = evaluate_threshold("above_threshold", 50.0, 50.0);
    assert_eq!(result, ThresholdResult::Ok);
}

// ===================================================================
// below_threshold — value < threshold fires
// ===================================================================

#[test]
fn below_threshold_fires_when_value_below_threshold() {
    let result = evaluate_threshold("below_threshold", 19.0, 20.0);
    assert_eq!(result, ThresholdResult::Fired);
}

// ===================================================================
// below_threshold — value > threshold does not fire
// ===================================================================

#[test]
fn below_threshold_does_not_fire_when_value_above_threshold() {
    let result = evaluate_threshold("below_threshold", 21.0, 20.0);
    assert_eq!(result, ThresholdResult::Ok);
}

// ===================================================================
// below_threshold — value == threshold does NOT fire (strictly less)
// ===================================================================

#[test]
fn below_threshold_does_not_fire_at_exact_threshold() {
    let result = evaluate_threshold("below_threshold", 20.0, 20.0);
    assert_eq!(result, ThresholdResult::Ok);
}

// ===================================================================
// Unknown condition type returns Ok (no fire)
// ===================================================================

#[test]
fn unknown_condition_type_returns_ok() {
    let result = evaluate_threshold("unknown_type", 100.0, 50.0);
    assert_eq!(result, ThresholdResult::Ok);
}

// ===================================================================
// Edge case: extreme values
// ===================================================================

#[test]
fn above_threshold_fires_for_large_difference() {
    let result = evaluate_threshold("above_threshold", 1_000_000.0, 0.0);
    assert_eq!(result, ThresholdResult::Fired);
}

#[test]
fn below_threshold_fires_for_negative_values() {
    let result = evaluate_threshold("below_threshold", -100.0, -50.0);
    assert_eq!(result, ThresholdResult::Fired);
}
