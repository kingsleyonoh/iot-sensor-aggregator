//! Data simulator -- pure functions for generating synthetic
//! sensor readings with realistic patterns.
//!
//! Provides solar voltage (sinusoidal daily curve), temperature
//! (seasonal drift), and power (correlated with voltage) generators.
//! Anomaly injection injects a spike every ~100 readings.

pub mod generators;
