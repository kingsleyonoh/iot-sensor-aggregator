//! Threshold evaluation engine for anomaly detection.
//!
//! Evaluates sensor readings against alert rule conditions.
//! Supports `above_threshold` and `below_threshold` checks.
//! At-threshold values do NOT fire (strictly greater/less).

/// Result of a threshold evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThresholdResult {
    /// The condition was met — alert should fire.
    Fired,
    /// The condition was not met — reading is normal.
    Ok,
}

/// Evaluate a reading value against a threshold condition.
///
/// - `above_threshold`: fires if `value > threshold` (strictly greater)
/// - `below_threshold`: fires if `value < threshold` (strictly less)
/// - Unknown condition types return `ThresholdResult::Ok` (no fire).
pub fn evaluate_threshold(
    condition_type: &str,
    value: f64,
    threshold: f64,
) -> ThresholdResult {
    match condition_type {
        "above_threshold" => {
            if value > threshold {
                ThresholdResult::Fired
            } else {
                ThresholdResult::Ok
            }
        }
        "below_threshold" => {
            if value < threshold {
                ThresholdResult::Fired
            } else {
                ThresholdResult::Ok
            }
        }
        _ => ThresholdResult::Ok,
    }
}
