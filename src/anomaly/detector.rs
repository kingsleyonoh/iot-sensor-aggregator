//! Threshold and deviation evaluation for anomaly detection.
//!
//! Evaluates sensor readings against alert rule conditions.
//! Supports `above_threshold`, `below_threshold`, and
//! `deviation_from_mean` checks.

use sqlx::PgPool;
use uuid::Uuid;

/// Result of a threshold evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThresholdResult {
    /// The condition was met — alert should fire.
    Fired,
    /// The condition was not met — reading is normal.
    Ok,
}

/// Result of a deviation evaluation against rolling statistics.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DeviationResult {
    /// Value deviates beyond threshold * stddev from mean.
    Fired { mean: f64, stddev: f64 },
    /// Value is within normal range.
    Ok,
    /// Insufficient samples in window (< min_samples).
    Skipped,
}

/// Row returned from the readings_1m aggregate statistics query.
#[derive(Debug, sqlx::FromRow)]
struct AggregateStats {
    mean: Option<f64>,
    stddev: Option<f64>,
    samples: Option<i64>,
}

/// Minimum number of samples required for deviation check.
const DEFAULT_MIN_SAMPLES: i64 = 5;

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

/// Evaluate a reading against the rolling mean + stddev from
/// the `readings_1m` continuous aggregate.
///
/// Fires if `abs(value - mean) > threshold_stddevs * stddev`.
/// Skips if fewer than `DEFAULT_MIN_SAMPLES` (5) buckets exist
/// in the window.
pub async fn evaluate_deviation(
    pool: &PgPool,
    tenant_id: Uuid,
    device_id: Uuid,
    metric: &str,
    value: f64,
    threshold_stddevs: f64,
    window_minutes: i32,
) -> Result<DeviationResult, sqlx::Error> {
    if window_minutes <= 0
        || !value.is_finite()
        || !threshold_stddevs.is_finite()
        || threshold_stddevs < 0.0
    {
        return Ok(DeviationResult::Skipped);
    }

    let stats = sqlx::query_as::<_, AggregateStats>(
        "SELECT \
             avg(avg_value)::double precision AS mean, \
             stddev(avg_value)::double precision AS stddev, \
             count(*)::bigint AS samples \
         FROM readings_1m \
         WHERE tenant_id = $1 \
           AND device_id = $2 \
           AND metric = $3 \
           AND bucket >= NOW() - make_interval(mins => $4)",
    )
    .bind(tenant_id)
    .bind(device_id)
    .bind(metric)
    .bind(window_minutes)
    .fetch_one(pool)
    .await?;

    let samples = stats.samples.unwrap_or(0);
    if samples < DEFAULT_MIN_SAMPLES {
        return Ok(DeviationResult::Skipped);
    }

    let mean = match stats.mean {
        Some(m) if m.is_finite() => m,
        _ => return Ok(DeviationResult::Skipped),
    };

    let stddev = match stats.stddev {
        Some(s) if !s.is_finite() || s < 0.0 => return Ok(DeviationResult::Skipped),
        Some(s) if s > 0.0 => s,
        // Zero stddev means all values identical — any deviation fires
        Some(_) => {
            if (value - mean).abs() > f64::EPSILON {
                return Ok(DeviationResult::Fired { mean, stddev: 0.0 });
            }
            return Ok(DeviationResult::Ok);
        }
        None => return Ok(DeviationResult::Skipped),
    };

    if (value - mean).abs() > threshold_stddevs * stddev {
        Ok(DeviationResult::Fired { mean, stddev })
    } else {
        Ok(DeviationResult::Ok)
    }
}
