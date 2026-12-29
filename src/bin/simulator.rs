//! Data simulator CLI -- publishes synthetic sensor data to NATS.
//!
//! Generates solar panel voltage (sinusoidal daily curve), temperature
//! (seasonal drift), and power (correlated with voltage) readings.
//! Injects anomalies approximately every 100 readings.
//!
//! Usage:
//!   cargo run --bin simulator -- --devices 5 --frequency-ms 1000 \
//!       --noise-level 2.0 --tenant-api-key iot_sk_abc123

use std::time::Duration;

use clap::Parser;
use rand::RngExt;
use serde_json::json;
use time::OffsetDateTime;
use tracing::{error, info};
use uuid::Uuid;

use iot_sensor_aggregator::config::redact_url_userinfo;
use iot_sensor_aggregator::consumer::nats::connect_options;
use iot_sensor_aggregator::simulator::generators::{
    MetricType, inject_anomaly, power_from_voltage, should_inject_anomaly,
    solar_voltage, temperature,
};

/// IoT Sensor Data Simulator -- publishes synthetic readings to NATS.
#[derive(Parser, Debug)]
#[command(name = "simulator", about = "Generate synthetic sensor data")]
struct Args {
    /// Number of simulated devices
    #[arg(long, default_value_t = 5)]
    devices: u32,

    /// Publish interval in milliseconds
    #[arg(long, default_value_t = 1000)]
    frequency_ms: u64,

    /// Gaussian noise standard deviation
    #[arg(long, default_value_t = 2.0)]
    noise_level: f64,

    /// Tenant API key for authentication
    #[arg(long)]
    tenant_api_key: String,

    /// NATS server URL (defaults to NATS_URL env or nats://localhost:4222)
    #[arg(long)]
    nats_url: Option<String>,
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt::init();

    let args = Args::parse();

    let nats_url = args
        .nats_url
        .or_else(|| std::env::var("NATS_URL").ok())
        .unwrap_or_else(|| "nats://localhost:4222".to_string());

    info!(
        devices = args.devices,
        frequency_ms = args.frequency_ms,
        noise_level = args.noise_level,
        "Starting simulator"
    );

    let client = match connect_options(None).connect(&nats_url).await {
        Ok(c) => c,
        Err(e) => {
            error!(error = %e, url = %redact_url_userinfo(&nats_url), "Failed to connect to NATS");
            std::process::exit(1);
        }
    };

    // Generate stable device IDs upfront
    let device_ids: Vec<Uuid> = (0..args.devices).map(|_| Uuid::new_v4()).collect();

    info!(
        device_count = device_ids.len(),
        "Generated device IDs, beginning publish loop"
    );

    let mut rng = rand::rng();
    let mut reading_index: u64 = 0;

    loop {
        let now = OffsetDateTime::now_utc();
        let hour_fraction = now.hour() as f64
            + now.minute() as f64 / 60.0
            + now.second() as f64 / 3600.0;
        let day_of_year = now.ordinal();

        for device_id in &device_ids {
            for metric_type in MetricType::all() {
                let noise: f64 =
                    rng.random_range(-args.noise_level..=args.noise_level);

                let mut value = match metric_type {
                    MetricType::Voltage => solar_voltage(hour_fraction, noise),
                    MetricType::Temperature => {
                        temperature(day_of_year, noise)
                    }
                    MetricType::Power => {
                        let v = solar_voltage(hour_fraction, 0.0);
                        let current_noise =
                            rng.random_range(-args.noise_level..=args.noise_level);
                        power_from_voltage(v, current_noise)
                    }
                };

                // Anomaly injection every ~100 readings
                if should_inject_anomaly(reading_index) {
                    let factor =
                        rng.random_range(1.5..=2.0);
                    value = inject_anomaly(value, factor);
                    info!(
                        device_id = %device_id,
                        metric = metric_type.name(),
                        value,
                        factor,
                        "Anomaly injected"
                    );
                }

                let timestamp = now
                    .format(&time::format_description::well_known::Rfc3339)
                    .unwrap_or_default();

                let subject = format!(
                    "sensors.default.solar_panel.{device_id}"
                );

                let payload = json!({
                    "device_id": device_id,
                    "metric": metric_type.name(),
                    "value": value,
                    "unit": metric_type.unit(),
                    "timestamp": timestamp,
                    "tenant_api_key": args.tenant_api_key,
                });

                if let Err(e) = client
                    .publish(
                        subject.clone(),
                        payload.to_string().into(),
                    )
                    .await
                {
                    error!(
                        error = %e,
                        subject,
                        "Failed to publish to NATS"
                    );
                }

                reading_index += 1;
            }
        }

        tokio::time::sleep(Duration::from_millis(args.frequency_ms.max(1))).await;
    }
}
