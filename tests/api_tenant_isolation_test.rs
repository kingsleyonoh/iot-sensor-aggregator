//! Tenant isolation (API path): two tenants, zero cross-tenant leakage.

mod common;

use std::time::Instant;

use argon2::password_hash::{SaltString, rand_core::OsRng};
use argon2::{Argon2, PasswordHasher};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use iot_sensor_aggregator::api;
use iot_sensor_aggregator::shared::tenant::TenantResolver;

async fn tenant(pool: &PgPool, name: &str) -> (Uuid, String) {
    let id = Uuid::new_v4();
    let key = format!("iot_sk_test_{}", Uuid::new_v4());
    let salt = SaltString::generate(&mut OsRng);
    let hash = Argon2::default().hash_password(key.as_bytes(), &salt).expect("hash").to_string();
    let prefix = common::api_key_prefix(&key);
    sqlx::query("INSERT INTO tenants (id,name,api_key_hash,api_key_prefix,is_active) VALUES ($1,$2,$3,$4,true)")
        .bind(id).bind(name).bind(&hash).bind(&prefix).execute(pool).await.expect("ins tenant");
    (id, key)
}

fn app(pool: PgPool) -> axum::Router {
    let r = TenantResolver::new(pool.clone());
    let s = common::test_app_state(pool, r);
    s.set_start_time(Instant::now());
    api::router(s, common::test_prom_handle())
}

async fn cleanup(pool: &PgPool, tid: Uuid) {
    for q in &[
        "DELETE FROM alerts WHERE tenant_id=$1",
        "DELETE FROM alert_rules WHERE tenant_id=$1",
        "DELETE FROM readings WHERE tenant_id=$1",
        "DELETE FROM devices WHERE tenant_id=$1",
        "DELETE FROM tenants WHERE id=$1",
    ] { sqlx::query(q).bind(tid).execute(pool).await.ok(); }
}

async fn create_device(pool: &PgPool, key: &str, name: &str) -> String {
    let b = serde_json::json!({"name": name, "device_type": "sensor"});
    let req = Request::builder().method("POST").uri("/api/devices")
        .header("Content-Type","application/json").header("X-API-Key",key)
        .body(Body::from(serde_json::to_vec(&b).unwrap())).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
    j["id"].as_str().unwrap().to_string()
}

async fn create_rule(pool: &PgPool, key: &str, metric: &str) -> String {
    let b = serde_json::json!({"metric":metric,"condition_type":"above_threshold","threshold_value":50.0,"severity":"warning"});
    let req = Request::builder().method("POST").uri("/api/alert-rules")
        .header("Content-Type","application/json").header("X-API-Key",key)
        .body(Body::from(serde_json::to_vec(&b).unwrap())).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
    j["id"].as_str().unwrap().to_string()
}

/// GET helper returning parsed JSON data array.
async fn get_list(pool: &PgPool, key: &str, uri: &str) -> Vec<serde_json::Value> {
    let req = Request::builder().method("GET").uri(uri)
        .header("X-API-Key",key).body(Body::empty()).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let j: serde_json::Value = serde_json::from_slice(&body).unwrap();
    j["data"].as_array().cloned().unwrap_or_default()
}

// ── Devices isolation ───────────────────────────────────────────

#[tokio::test]
async fn devices_list_isolation() {
    let pool = common::dev_pool().await;
    let (ta, ka) = tenant(&pool, "IsoDevL A").await;
    let (tb, kb) = tenant(&pool, "IsoDevL B").await;
    let da = create_device(&pool, &ka, "A-Sensor").await;
    let db = create_device(&pool, &kb, "B-Sensor").await;

    let list_a = get_list(&pool, &ka, "/api/devices").await;
    assert!(list_a.iter().any(|d| d["id"].as_str() == Some(&da)));
    assert!(list_a.iter().all(|d| d["id"].as_str() != Some(&db)));

    let list_b = get_list(&pool, &kb, "/api/devices").await;
    assert!(list_b.iter().any(|d| d["id"].as_str() == Some(&db)));
    assert!(list_b.iter().all(|d| d["id"].as_str() != Some(&da)));

    cleanup(&pool, ta).await;
    cleanup(&pool, tb).await;
}

#[tokio::test]
async fn device_get_cross_tenant_404() {
    let pool = common::dev_pool().await;
    let (ta, ka) = tenant(&pool, "IsoDevG A").await;
    let (tb, kb) = tenant(&pool, "IsoDevG B").await;
    let db = create_device(&pool, &kb, "B-Sensor").await;

    let req = Request::builder().method("GET").uri(format!("/api/devices/{db}"))
        .header("X-API-Key",&ka).body(Body::empty()).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    cleanup(&pool, ta).await;
    cleanup(&pool, tb).await;
}

// ── Alert rules isolation ───────────────────────────────────────

#[tokio::test]
async fn alert_rules_list_isolation() {
    let pool = common::dev_pool().await;
    let (ta, ka) = tenant(&pool, "IsoRuleL A").await;
    let (tb, kb) = tenant(&pool, "IsoRuleL B").await;
    let ra = create_rule(&pool, &ka, "temperature").await;
    let rb = create_rule(&pool, &kb, "humidity").await;

    let list_a = get_list(&pool, &ka, "/api/alert-rules").await;
    assert!(list_a.iter().any(|r| r["id"].as_str() == Some(&ra)));
    assert!(list_a.iter().all(|r| r["id"].as_str() != Some(&rb)));

    let list_b = get_list(&pool, &kb, "/api/alert-rules").await;
    assert!(list_b.iter().any(|r| r["id"].as_str() == Some(&rb)));
    assert!(list_b.iter().all(|r| r["id"].as_str() != Some(&ra)));

    cleanup(&pool, ta).await;
    cleanup(&pool, tb).await;
}

#[tokio::test]
async fn cannot_delete_other_tenant_rule() {
    let pool = common::dev_pool().await;
    let (ta, ka) = tenant(&pool, "IsoRuleD A").await;
    let (tb, kb) = tenant(&pool, "IsoRuleD B").await;
    let rb = create_rule(&pool, &kb, "humidity").await;

    let req = Request::builder().method("DELETE").uri(format!("/api/alert-rules/{rb}"))
        .header("X-API-Key",&ka).body(Body::empty()).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Rule still exists for B
    let list_b = get_list(&pool, &kb, "/api/alert-rules").await;
    assert!(list_b.iter().any(|r| r["id"].as_str() == Some(&rb)));

    cleanup(&pool, ta).await;
    cleanup(&pool, tb).await;
}

// ── Alerts isolation ────────────────────────────────────────────

#[tokio::test]
async fn alerts_list_isolation() {
    let pool = common::dev_pool().await;
    let (ta, ka) = tenant(&pool, "IsoAlrtL A").await;
    let (tb, kb) = tenant(&pool, "IsoAlrtL B").await;

    // Seed directly: devices, rules, alerts for each tenant
    for (tid, label) in [(ta, "A"), (tb, "B")] {
        let dev = Uuid::new_v4();
        let rule = Uuid::new_v4();
        sqlx::query("INSERT INTO devices (id,tenant_id,name,device_type) VALUES ($1,$2,$3,'sensor')")
            .bind(dev).bind(tid).bind(format!("D{label}")).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO alert_rules (id,tenant_id,device_id,metric,condition_type,threshold_value,severity) VALUES ($1,$2,$3,'t','above_threshold',50,'warning')")
            .bind(rule).bind(tid).bind(dev).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO alerts (id,tenant_id,rule_id,device_id,metric,value,threshold,severity,status) VALUES ($1,$2,$3,$4,'t',55,50,'warning','open')")
            .bind(Uuid::new_v4()).bind(tid).bind(rule).bind(dev).execute(&pool).await.unwrap();
    }

    let list_a = get_list(&pool, &ka, "/api/alerts").await;
    let list_b = get_list(&pool, &kb, "/api/alerts").await;

    // Every alert in A's list must belong to tenant A
    for a in &list_a {
        assert_eq!(a["tenant_id"].as_str().unwrap(), ta.to_string());
    }
    for b in &list_b {
        assert_eq!(b["tenant_id"].as_str().unwrap(), tb.to_string());
    }
    assert!(!list_a.is_empty() && !list_b.is_empty());

    cleanup(&pool, ta).await;
    cleanup(&pool, tb).await;
}

#[tokio::test]
async fn cannot_acknowledge_other_tenant_alert() {
    let pool = common::dev_pool().await;
    let (ta, ka) = tenant(&pool, "IsoAlrtA A").await;
    let (tb, _kb) = tenant(&pool, "IsoAlrtA B").await;

    let dev = Uuid::new_v4();
    let rule = Uuid::new_v4();
    let alert = Uuid::new_v4();
    sqlx::query("INSERT INTO devices (id,tenant_id,name,device_type) VALUES ($1,$2,'D','sensor')")
        .bind(dev).bind(tb).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO alert_rules (id,tenant_id,device_id,metric,condition_type,threshold_value,severity) VALUES ($1,$2,$3,'t','above_threshold',50,'warning')")
        .bind(rule).bind(tb).bind(dev).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO alerts (id,tenant_id,rule_id,device_id,metric,value,threshold,severity,status) VALUES ($1,$2,$3,$4,'t',55,50,'warning','open')")
        .bind(alert).bind(tb).bind(rule).bind(dev).execute(&pool).await.unwrap();

    let req = Request::builder().method("PUT").uri(format!("/api/alerts/{alert}/acknowledge"))
        .header("X-API-Key",&ka).body(Body::empty()).unwrap();
    let resp = app(pool.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    cleanup(&pool, ta).await;
    cleanup(&pool, tb).await;
}
