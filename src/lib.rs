//! IoT Sensor Data Aggregator — shared library.
//!
//! This module re-exports all shared code that is used by both the
//! binary (`main.rs`) and integration tests. The module hierarchy
//! mirrors the project structure documented in `CODEBASE_CONTEXT.md`.

pub mod anomaly;
pub mod api;
pub mod config;
pub mod consumer;
pub mod db;
pub mod shared;
pub mod simulator;
pub mod state;
