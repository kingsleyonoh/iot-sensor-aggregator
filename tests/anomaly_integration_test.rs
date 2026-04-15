//! Integration tests: anomaly detection pipeline + cooldown logic.
//!
//! Verifies threshold detection fires alerts, cooldown suppresses
//! duplicates, and the full evaluate_batch pipeline works end-to-end
//! against a real database and NATS connection.

mod common;

use argon2::password_hash::{SaltString, rand_core::OsRng};
use argon2::{Argon2, PasswordHasher};
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use iot_sensor_aggregator::anomaly::evaluator::evaluate_batch;
use iot_sensor_aggregator::consumer::batch::ValidatedReading;
use iot_sensor_aggregator::shared::notifications::NotificationEmitter;
use iot_sensor_aggregator::shared::workflows::WorkflowTrigger;

/// Disabled ecosystem integrations for testing.
fn test_emitter() -> NotificationEmitter {
    NotificationEmitter::new(false, String::new(), String::new())
}
fn test_trigger() -> WorkflowTrigger {
    WorkflowTrigger::new(false, String::new(), String::new(), None)
}

async fn insert_tenant(pool: &PgPool, name: &str) -> Uuid {
    let id = Uuid::new_v4();
    let key = format!("iot_sk_test_{}", Uuid::new_v4());
    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default()
        .hash_password(key.as_bytes(), &salt)
        .expect("hash").to_string();
    let prefix = common::api_key_prefix(&key);
    sqlx::query("INSERT INTO tenants (id, name, api_key_hash, api_key_prefix, is_active) VALUES ($1,$2,$3,$4,true)")
        .bind(id).bind(name).bind(&hash).bind(&prefix)
        .execute(pool).await.expect("insert tenant");
    id
}

async fn insert_device(pool: &PgPool, tenant_id: Uuid) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query("INSERT INTO devices (id, tenant_id, name, device_type) VALUES ($1,$2,'TestDev','sensor')")
        .bind(id).bind(tenant_id)
        .execute(pool).await.expect("insert device");
    id
}

async fn insert_rule(
    pool: &PgPool, tenant_id: Uuid, device_id: Option<Uuid>,
    metric: &str, condition: &str, threshold: f64, cooldown: i32,
) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO alert_rules (id, tenant_id, device_id, metric, condition_type, \
         threshold_value, cooldown_minutes, severity) VALUES ($1,$2,$3,$4,$5,$6,$7,'warning')",
    )
    .bind(id).bind(tenant_id).bind(device_id).bind(metric)
    .bind(condition).bind(threshold).bind(cooldown)
    .execute(pool).await.expect("insert rule");
    id
}

fn make_reading(tenant_id: Uuid, device_id: Uuid, metric: &str, value: f64) -> ValidatedReading {
    ValidatedReading {
        time: OffsetDateTime::now_utc(),
        tenant_id,
        device_id,
        metric: metric.to_string(),
        value,
        unit: "celsius".to_string(),
        quality: "good".to_string(),
    }
}

async fn alert_count_for_rule(pool: &PgPool, rule_id: Uuid) -> i64 {
    let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM alerts WHERE rule_id = $1")
        .bind(rule_id).fetch_one(pool).await.unwrap();
    row.0
}

async fn cleanup(pool: &PgPool, tenant_id: Uuid) {
    sqlx::query("DELETE FROM alerts WHERE tenant_id = $1").bind(tenant_id).execute(pool).await.ok();
    sqlx::query("DELETE FROM alert_rules WHERE tenant_id = $1").bind(tenant_id).execute(pool).await.ok();
    sqlx::query("DELETE FROM readings WHERE tenant_id = $1").bind(tenant_id).execute(pool).await.ok();
    sqlx::query("DELETE FROM devices WHERE tenant_id = $1").bind(tenant_id).execute(pool).await.ok();
    sqlx::query("DELETE FROM tenants WHERE id = $1").bind(tenant_id).execute(pool).await.ok();
}

// ===================================================================
// above_threshold rule fires alert when reading exceeds threshold
// ===================================================================

#[tokio::test]
async fn above_threshold_fires_alert() {
    let pool = common::dev_pool().await;
    let nats_url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4223".into());
    let nats = async_nats::connect(&nats_url).await.expect("NATS connect");

    let tid = insert_tenant(&pool, "Anomaly AboveThresh Tenant").await;
    let did = insert_device(&pool, tid).await;
    let rid = insert_rule(&pool, tid, Some(did), "temperature", "above_threshold", 50.0, 15).await;

    // Reading of 55 exceeds threshold of 50
    let readings = vec![make_reading(tid, did, "temperature", 55.0)];
    let alert_ids = evaluate_batch(&pool, &nats, &readings, &test_emitter(), &test_trigger()).await.expect("evaluate_batch");

    assert_eq!(alert_ids.len(), 1, "should fire exactly 1 alert");
    assert_eq!(alert_count_for_rule(&pool, rid).await, 1);

    cleanup(&pool, tid).await;
}

// ===================================================================
// below_threshold rule fires alert when reading is below threshold
// ===================================================================

#[tokio::test]
async fn below_threshold_fires_alert() {
    let pool = common::dev_pool().await;
    let nats_url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4223".into());
    let nats = async_nats::connect(&nats_url).await.expect("NATS connect");

    let tid = insert_tenant(&pool, "Anomaly BelowThresh Tenant").await;
    let did = insert_device(&pool, tid).await;
    let rid = insert_rule(&pool, tid, Some(did), "temperature", "below_threshold", 10.0, 15).await;

    let readings = vec![make_reading(tid, did, "temperature", 5.0)];
    let alert_ids = evaluate_batch(&pool, &nats, &readings, &test_emitter(), &test_trigger()).await.expect("evaluate_batch");

    assert_eq!(alert_ids.len(), 1, "should fire exactly 1 alert");
    assert_eq!(alert_count_for_rule(&pool, rid).await, 1);

    cleanup(&pool, tid).await;
}

// ===================================================================
// Reading within threshold does not fire alert
// ===================================================================

#[tokio::test]
async fn reading_within_threshold_does_not_fire() {
    let pool = common::dev_pool().await;
    let nats_url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4223".into());
    let nats = async_nats::connect(&nats_url).await.expect("NATS connect");

    let tid = insert_tenant(&pool, "Anomaly NoFire Tenant").await;
    let did = insert_device(&pool, tid).await;
    let rid = insert_rule(&pool, tid, Some(did), "temperature", "above_threshold", 50.0, 15).await;

    // Reading of 45 is below threshold of 50
    let readings = vec![make_reading(tid, did, "temperature", 45.0)];
    let alert_ids = evaluate_batch(&pool, &nats, &readings, &test_emitter(), &test_trigger()).await.expect("evaluate_batch");

    assert!(alert_ids.is_empty(), "should not fire alert for normal reading");
    assert_eq!(alert_count_for_rule(&pool, rid).await, 0);

    cleanup(&pool, tid).await;
}

// ===================================================================
// Cooldown suppresses duplicate alerts within window
// ===================================================================

#[tokio::test]
async fn cooldown_suppresses_duplicate_alerts() {
    let pool = common::dev_pool().await;
    let nats_url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4223".into());
    let nats = async_nats::connect(&nats_url).await.expect("NATS connect");

    let tid = insert_tenant(&pool, "Anomaly Cooldown Tenant").await;
    let did = insert_device(&pool, tid).await;
    // 60 min cooldown -- way longer than test duration
    let rid = insert_rule(&pool, tid, Some(did), "temperature", "above_threshold", 50.0, 60).await;

    // First breach: should fire
    let r1 = vec![make_reading(tid, did, "temperature", 55.0)];
    let ids1 = evaluate_batch(&pool, &nats, &r1, &test_emitter(), &test_trigger()).await.expect("batch 1");
    assert_eq!(ids1.len(), 1, "first breach should fire");

    // Second breach within cooldown: should suppress
    let r2 = vec![make_reading(tid, did, "temperature", 60.0)];
    let ids2 = evaluate_batch(&pool, &nats, &r2, &test_emitter(), &test_trigger()).await.expect("batch 2");
    assert!(ids2.is_empty(), "second breach within cooldown should be suppressed");

    // Total: only 1 alert for this rule
    assert_eq!(alert_count_for_rule(&pool, rid).await, 1);

    cleanup(&pool, tid).await;
}

// ===================================================================
// Cooldown = 0 does not suppress (fires every time)
// ===================================================================

#[tokio::test]
async fn zero_cooldown_fires_every_time() {
    let pool = common::dev_pool().await;
    let nats_url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4223".into());
    let nats = async_nats::connect(&nats_url).await.expect("NATS connect");

    let tid = insert_tenant(&pool, "Anomaly ZeroCooldown Tenant").await;
    let did = insert_device(&pool, tid).await;
    let rid = insert_rule(&pool, tid, Some(did), "temperature", "above_threshold", 50.0, 0).await;

    let r1 = vec![make_reading(tid, did, "temperature", 55.0)];
    let ids1 = evaluate_batch(&pool, &nats, &r1, &test_emitter(), &test_trigger()).await.expect("batch 1");
    assert_eq!(ids1.len(), 1);

    let r2 = vec![make_reading(tid, did, "temperature", 60.0)];
    let ids2 = evaluate_batch(&pool, &nats, &r2, &test_emitter(), &test_trigger()).await.expect("batch 2");
    assert_eq!(ids2.len(), 1, "zero cooldown should fire again");

    assert_eq!(alert_count_for_rule(&pool, rid).await, 2);

    cleanup(&pool, tid).await;
}

// ===================================================================
// Global rule (device_id NULL) fires for any device
// ===================================================================

#[tokio::test]
async fn global_rule_fires_for_any_device() {
    let pool = common::dev_pool().await;
    let nats_url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4223".into());
    let nats = async_nats::connect(&nats_url).await.expect("NATS connect");

    let tid = insert_tenant(&pool, "Anomaly GlobalRule Tenant").await;
    let did = insert_device(&pool, tid).await;
    // Global rule: device_id = None
    let _rid = insert_rule(&pool, tid, None, "temperature", "above_threshold", 50.0, 0).await;

    let readings = vec![make_reading(tid, did, "temperature", 55.0)];
    let alert_ids = evaluate_batch(&pool, &nats, &readings, &test_emitter(), &test_trigger()).await.expect("evaluate_batch");

    assert_eq!(alert_ids.len(), 1, "global rule should fire for any device");

    cleanup(&pool, tid).await;
}
