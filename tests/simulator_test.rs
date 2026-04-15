//! Tests for data simulator generation logic.
//!
//! Validates sinusoidal voltage curve range, temperature seasonal
//! variation, power correlation, and anomaly injection frequency.

use iot_sensor_aggregator::simulator::generators::{
    MetricType, inject_anomaly, power_from_voltage, should_inject_anomaly,
    solar_voltage, temperature,
};

// ── Solar voltage ──────────────────────────────────────────────

#[test]
fn voltage_range_over_full_day() {
    // Without noise, voltage should stay in [200, 260]
    for hour_tenths in 0..240 {
        let hour = hour_tenths as f64 / 10.0;
        let v = solar_voltage(hour, 0.0);
        assert!(
            (200.0..=260.0).contains(&v),
            "Voltage {v} at hour {hour} out of [200, 260]"
        );
    }
}

#[test]
fn voltage_noon_higher_than_midnight() {
    let noon = solar_voltage(12.0, 0.0);
    let midnight = solar_voltage(0.0, 0.0);
    assert!(noon > midnight);
}

#[test]
fn voltage_symmetry_around_noon() {
    // 6AM and 6PM should produce roughly the same voltage (base)
    let morning = solar_voltage(6.0, 0.0);
    let evening = solar_voltage(18.0, 0.0);
    assert!(
        (morning - evening).abs() < 1.0,
        "6AM ({morning}) and 6PM ({evening}) should be close to base"
    );
}

#[test]
fn voltage_with_extreme_noise_stays_reasonable() {
    // With noise of 10, max voltage should be ~270, min ~190
    let max_v = solar_voltage(12.0, 10.0);
    let min_v = solar_voltage(0.0, -10.0);
    assert!(max_v <= 280.0, "Max voltage {max_v} too high");
    assert!(min_v >= 190.0, "Min voltage {min_v} too low");
}

// ── Temperature ────────────────────────────────────────────────

#[test]
fn temperature_range_over_full_year() {
    // Without noise, temperature should stay in [15, 25]
    for day in 1..=365 {
        let t = temperature(day, 0.0);
        assert!(
            (15.0..=25.0).contains(&t),
            "Temperature {t} at day {day} out of [15, 25]"
        );
    }
}

#[test]
fn temperature_summer_warmer_than_winter() {
    let summer = temperature(172, 0.0);
    let winter = temperature(355, 0.0);
    assert!(
        summer > winter,
        "Summer ({summer}) should be warmer than winter ({winter})"
    );
}

#[test]
fn temperature_spring_equinox_near_base() {
    // Day 80 (spring equinox offset) should be near the base of 20
    let spring = temperature(80, 0.0);
    assert!(
        (spring - 20.0).abs() < 0.5,
        "Spring equinox temp {spring} should be near 20.0"
    );
}

// ── Power ──────────────────────────────────────────────────────

#[test]
fn power_proportional_to_voltage() {
    let p_low = power_from_voltage(200.0, 0.0);
    let p_high = power_from_voltage(260.0, 0.0);
    assert!(p_high > p_low);
    // With 0 current noise, power = voltage * 5
    assert!((p_low - 1000.0).abs() < f64::EPSILON);
    assert!((p_high - 1300.0).abs() < f64::EPSILON);
}

#[test]
fn power_with_current_noise() {
    let base = power_from_voltage(230.0, 0.0);
    let noisy = power_from_voltage(230.0, 1.0);
    // 230 * 5 = 1150, 230 * 6 = 1380
    assert!((base - 1150.0).abs() < f64::EPSILON);
    assert!((noisy - 1380.0).abs() < f64::EPSILON);
}

// ── Anomaly injection ──────────────────────────────────────────

#[test]
fn anomaly_fires_at_expected_indices() {
    // Should fire at 99, 199, 299, ...
    assert!(!should_inject_anomaly(0));
    assert!(!should_inject_anomaly(1));
    assert!(!should_inject_anomaly(98));
    assert!(should_inject_anomaly(99));
    assert!(!should_inject_anomaly(100));
    assert!(should_inject_anomaly(199));
}

#[test]
fn anomaly_count_in_range() {
    let count: u64 = (0..500)
        .filter(|i| should_inject_anomaly(*i))
        .count() as u64;
    assert_eq!(count, 5, "Expected 5 anomalies in 500 readings");
}

#[test]
fn anomaly_injection_amplifies_value() {
    let original = 230.0;
    let factor_low = 1.5;
    let factor_high = 2.0;
    let low = inject_anomaly(original, factor_low);
    let high = inject_anomaly(original, factor_high);
    assert!((low - 345.0).abs() < f64::EPSILON);
    assert!((high - 460.0).abs() < f64::EPSILON);
    assert!(low > original);
    assert!(high > low);
}

#[test]
fn anomaly_injection_on_negative_value() {
    let original = -10.0;
    let spiked = inject_anomaly(original, 1.5);
    assert!((spiked - (-15.0)).abs() < f64::EPSILON);
}

// ── MetricType ─────────────────────────────────────────────────

#[test]
fn metric_types_have_correct_names() {
    assert_eq!(MetricType::Voltage.name(), "voltage");
    assert_eq!(MetricType::Temperature.name(), "temperature");
    assert_eq!(MetricType::Power.name(), "power");
}

#[test]
fn metric_types_have_correct_units() {
    assert_eq!(MetricType::Voltage.unit(), "V");
    assert_eq!(MetricType::Temperature.unit(), "C");
    assert_eq!(MetricType::Power.unit(), "W");
}

#[test]
fn all_metric_types_count() {
    assert_eq!(MetricType::all().len(), 3);
}
