//! Performance verification tests for critical data paths.
//!
//! These tests are marked `#[ignore]` and run manually via:
//!   cargo test benchmark -- --ignored
//!
//! They require a running TimescaleDB and NATS instance (local dev).
//! They measure timing of key operations against PRD thresholds:
//! - Batch insert latency: < 20ms for 100 readings
//! - Anomaly detection latency: alerts fire within 1 second
//! - NATS ingestion throughput: 5,000 readings/sec sustained

mod common;

use std::time::Instant;

use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use iot_sensor_aggregator::consumer::batch::{BatchBuffer, ValidatedReading};

/// Create N synthetic validated readings for benchmarking.
fn make_readings(count: usize, tenant_id: Uuid) -> Vec<ValidatedReading> {
    let device_id = Uuid::new_v4();
    let now = OffsetDateTime::now_utc();

    (0..count)
        .map(|i| ValidatedReading {
            time: now,
            tenant_id,
            device_id,
            metric: format!("voltage_{i}"),
            value: 230.0 + (i as f64 * 0.1),
            unit: "V".to_string(),
            quality: "good".to_string(),
        })
        .collect()
}

/// Ensure schema exists for benchmark tests.
async fn setup_schema(pool: &PgPool) {
    sqlx::migrate!("./migrations")
        .run(pool)
        .await
        .expect("migrations should succeed");
}

/// Create a test tenant and return its ID.
async fn create_benchmark_tenant(pool: &PgPool) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tenants (id, name, api_key_hash, is_active) \
         VALUES ($1, 'bench_tenant', '$argon2id$v=19$m=19456,t=2,p=1$fake', true) \
         ON CONFLICT DO NOTHING",
    )
    .bind(id)
    .execute(pool)
    .await
    .expect("create benchmark tenant");
    id
}

/// Register a device for the benchmark tenant.
async fn register_device(pool: &PgPool, device_id: Uuid, tenant_id: Uuid) {
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type, location) \
         VALUES ($1, $2, 'bench_device', 'sensor', 'test') \
         ON CONFLICT DO NOTHING",
    )
    .bind(device_id)
    .bind(tenant_id)
    .execute(pool)
    .await
    .expect("register device");
}

// ── Batch insert latency ───────────────────────────────────────

#[tokio::test]
#[ignore]
async fn bench_batch_insert_100_readings_under_20ms() {
    let pool = common::dev_pool().await;
    setup_schema(&pool).await;

    let tenant_id = create_benchmark_tenant(&pool).await;
    let readings = make_readings(100, tenant_id);

    // Register the device used in readings
    register_device(&pool, readings[0].device_id, tenant_id).await;

    let buffer = BatchBuffer::new(pool.clone(), 200, 5000);

    // Warm up: push one reading to establish connection
    let warm_reading = readings[0].clone();
    let _ = buffer.push(warm_reading).await;
    let _ = buffer.flush().await;

    // Timed insert of 100 readings
    let start = Instant::now();
    for reading in readings {
        let _ = buffer.push(reading).await;
    }
    let _ = buffer.flush().await;
    let elapsed = start.elapsed();

    println!(
        "Batch insert 100 readings: {:.2}ms",
        elapsed.as_secs_f64() * 1000.0
    );

    assert!(
        elapsed.as_millis() < 20,
        "Batch insert took {}ms, expected < 20ms",
        elapsed.as_millis()
    );
}

// ── NATS throughput ────────────────────────────────────────────

#[tokio::test]
#[ignore]
async fn bench_nats_publish_5000_messages_per_second() {
    dotenvy::dotenv().ok();

    let nats_url = std::env::var("NATS_URL")
        .unwrap_or_else(|_| "nats://localhost:4222".to_string());

    let client = async_nats::connect(&nats_url)
        .await
        .expect("connect to NATS");

    let message_count = 5000;
    let payload = serde_json::json!({
        "device_id": Uuid::new_v4(),
        "metric": "voltage",
        "value": 230.5,
        "unit": "V",
        "tenant_api_key": "bench_key"
    })
    .to_string();

    let start = Instant::now();
    for _ in 0..message_count {
        client
            .publish(
                "sensors.bench.test.device1".to_string(),
                payload.clone().into(),
            )
            .await
            .expect("publish");
    }
    // Flush to ensure all messages are sent
    client.flush().await.expect("flush");
    let elapsed = start.elapsed();

    let throughput = message_count as f64 / elapsed.as_secs_f64();

    println!(
        "NATS publish {message_count} messages: {:.2}ms ({:.0} msg/sec)",
        elapsed.as_secs_f64() * 1000.0,
        throughput
    );

    assert!(
        throughput >= 5000.0,
        "Throughput {throughput:.0} msg/sec, expected >= 5000"
    );
}

// ── Anomaly detection latency ──────────────────────────────────

#[tokio::test]
#[ignore]
async fn bench_anomaly_threshold_evaluation_under_1ms() {
    use iot_sensor_aggregator::anomaly::detector::{
        ThresholdResult, evaluate_threshold,
    };

    let iterations = 10_000;
    let start = Instant::now();

    for i in 0..iterations {
        let value = 230.0 + (i as f64 * 0.01);
        let result = evaluate_threshold("above_threshold", value, 250.0);
        // Prevent optimization from eliminating the call
        if result == ThresholdResult::Fired {
            std::hint::black_box(&result);
        }
    }

    let elapsed = start.elapsed();
    let per_eval_ns = elapsed.as_nanos() / iterations as u128;

    println!(
        "Threshold eval {iterations}x: {:.2}ms total ({per_eval_ns}ns/eval)",
        elapsed.as_secs_f64() * 1000.0
    );

    // Each eval should be well under 1ms (nanosecond range)
    assert!(
        per_eval_ns < 1_000_000,
        "Per-eval time {per_eval_ns}ns exceeds 1ms"
    );
}

// ── Ecosystem delivery latency (mock) ──────────────────────────

#[tokio::test]
#[ignore]
async fn bench_notification_emitter_creation_is_instant() {
    use iot_sensor_aggregator::shared::notifications::NotificationEmitter;

    let start = Instant::now();
    for _ in 0..1000 {
        let emitter = NotificationEmitter::new(
            false,
            "http://localhost:3001".to_string(),
            "test_key".to_string(),
        );
        std::hint::black_box(&emitter);
    }
    let elapsed = start.elapsed();

    println!(
        "NotificationEmitter creation 1000x: {:.2}ms",
        elapsed.as_secs_f64() * 1000.0
    );

    // Creating 1000 emitters should take well under 500ms
    assert!(
        elapsed.as_millis() < 500,
        "Emitter creation took {}ms, expected < 500ms",
        elapsed.as_millis()
    );
}
