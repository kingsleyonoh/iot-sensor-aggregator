//! Alert NATS publishing tests -- src/anomaly/alerts.rs publish_alert_event.
//!
//! Tests: alert event published to correct subject with expected payload.

mod common;

use std::time::Duration;

use futures::StreamExt;
use uuid::Uuid;

use iot_sensor_aggregator::anomaly::alerts::{PublishAlertInput, publish_alert_event};

// ===================================================================
// Alert event published to correct subject
// ===================================================================

#[tokio::test]
async fn publish_alert_event_sends_to_correct_subject() {
    dotenvy::dotenv().ok();
    let nats_url = std::env::var("NATS_URL")
        .unwrap_or_else(|_| "nats://localhost:4223".to_string());

    let client = async_nats::connect(&nats_url)
        .await
        .expect("connect to NATS");

    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();
    let alert_id = Uuid::new_v4();
    let metric = "temperature";

    let expected_subject = format!("alerts.{tenant_id}.{device_id}.{metric}");

    // Subscribe before publishing
    let mut subscriber = client
        .subscribe(expected_subject.clone())
        .await
        .expect("subscribe");

    // Publish the alert event
    publish_alert_event(
        &client,
        &PublishAlertInput {
            tenant_id,
            device_id,
            metric,
            alert_id,
            value: 55.0,
            threshold: 50.0,
            severity: "warning",
        },
    )
    .await
    .expect("publish_alert_event should succeed");

    client.flush().await.expect("flush");

    // Read the message with timeout
    let msg = tokio::time::timeout(Duration::from_secs(5), subscriber.next())
        .await
        .expect("timeout waiting for message")
        .expect("no message received");

    // Parse payload
    let payload: serde_json::Value =
        serde_json::from_slice(&msg.payload).expect("parse payload JSON");

    assert_eq!(
        payload["alert_id"],
        alert_id.to_string(),
        "alert_id should match"
    );
    assert_eq!(
        payload["tenant_id"],
        tenant_id.to_string(),
        "tenant_id should match"
    );
    assert_eq!(
        payload["device_id"],
        device_id.to_string(),
        "device_id should match"
    );
    assert_eq!(payload["metric"], "temperature");
    assert!((payload["value"].as_f64().unwrap() - 55.0).abs() < f64::EPSILON);
    assert!(
        (payload["threshold"].as_f64().unwrap() - 50.0).abs() < f64::EPSILON
    );
    assert_eq!(payload["severity"], "warning");
}

// ===================================================================
// Alert event payload has all required fields
// ===================================================================

#[tokio::test]
async fn publish_alert_event_payload_has_required_fields() {
    dotenvy::dotenv().ok();
    let nats_url = std::env::var("NATS_URL")
        .unwrap_or_else(|_| "nats://localhost:4223".to_string());

    let client = async_nats::connect(&nats_url)
        .await
        .expect("connect to NATS");

    let tenant_id = Uuid::new_v4();
    let device_id = Uuid::new_v4();
    let alert_id = Uuid::new_v4();

    let subject = format!("alerts.{tenant_id}.{device_id}.humidity");
    let mut subscriber = client.subscribe(subject).await.expect("subscribe");

    publish_alert_event(
        &client,
        &PublishAlertInput {
            tenant_id,
            device_id,
            metric: "humidity",
            alert_id,
            value: 10.0,
            threshold: 20.0,
            severity: "critical",
        },
    )
    .await
    .expect("publish");

    client.flush().await.expect("flush");

    let msg = tokio::time::timeout(Duration::from_secs(5), subscriber.next())
        .await
        .expect("timeout")
        .expect("no message");

    let payload: serde_json::Value =
        serde_json::from_slice(&msg.payload).expect("parse");

    // Verify all required fields are present
    assert!(payload.get("alert_id").is_some(), "missing alert_id");
    assert!(payload.get("tenant_id").is_some(), "missing tenant_id");
    assert!(payload.get("device_id").is_some(), "missing device_id");
    assert!(payload.get("metric").is_some(), "missing metric");
    assert!(payload.get("value").is_some(), "missing value");
    assert!(payload.get("threshold").is_some(), "missing threshold");
    assert!(payload.get("severity").is_some(), "missing severity");
}
