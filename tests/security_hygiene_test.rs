//! Regression tests for 10WH performance, reliability, security & secret hygiene.
//!
//! All tests run in-process (using ephemeral loopback listeners where needed)
//! with zero external network calls.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use iot_sensor_aggregator::anomaly::alerts::sanitize_subject_token;
use iot_sensor_aggregator::anomaly::detector::{DeviationResult, evaluate_deviation};
use iot_sensor_aggregator::api::rate_limit::RateLimiter;
use iot_sensor_aggregator::config::{AppConfig, redact_url_userinfo};
use iot_sensor_aggregator::consumer::devices::DeviceRegistrationCache;
use iot_sensor_aggregator::consumer::nats::{connect_options, validate_reading};
use iot_sensor_aggregator::shared::notifications::{NotificationEmitter, NotificationPayload};
use iot_sensor_aggregator::shared::workflows::{WorkflowPayload, WorkflowTrigger};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use uuid::Uuid;

static ENV_LOCK: Mutex<()> = Mutex::new(());

fn clear_config_vars() {
    for var in [
        "DATABASE_URL",
        "NATS_URL",
        "NATS_TOKEN",
        "DATABASE_MAX_CONNECTIONS",
        "BATCH_SIZE",
        "BATCH_FLUSH_MS",
        "NOTIFICATION_HUB_ENABLED",
        "NOTIFICATION_HUB_URL",
        "NOTIFICATION_HUB_API_KEY",
        "WORKFLOW_ENGINE_ENABLED",
        "WORKFLOW_ENGINE_URL",
        "WORKFLOW_ENGINE_API_KEY",
        "WORKFLOW_ENGINE_WEBHOOK_PATH",
        "WORKFLOW_ENGINE_WEBHOOK_SECRET",
    ] {
        // SAFETY: serialized by ENV_LOCK
        unsafe { std::env::remove_var(var) };
    }
}

fn set_required_vars() {
    // SAFETY: serialized by ENV_LOCK
    unsafe {
        std::env::set_var("DATABASE_URL", "postgresql://admin:dbsecret@localhost/iot");
        std::env::set_var("NATS_URL", "nats://user:natspass@localhost:4222");
    }
}

// ── Config secret redaction & bounds validation ──────────────────

#[test]
fn app_config_debug_redacts_secrets() {
    let _lock = ENV_LOCK.lock().unwrap();
    clear_config_vars();
    set_required_vars();
    unsafe {
        std::env::set_var("NATS_TOKEN", "super-nats-token");
        std::env::set_var(
            "NOTIFICATION_HUB_URL",
            "https://hubuser:huburlpass@hub.internal/notify",
        );
        std::env::set_var("NOTIFICATION_HUB_API_KEY", "hub-secret-key");
        std::env::set_var(
            "WORKFLOW_ENGINE_URL",
            "https://wfuser:wfurlpass@wf.internal/hooks",
        );
        std::env::set_var("WORKFLOW_ENGINE_API_KEY", "wf-api-secret");
        std::env::set_var("WORKFLOW_ENGINE_WEBHOOK_SECRET", "wf-hmac-secret");
    }

    let config = AppConfig::from_env().expect("valid config");
    let dbg = format!("{config:?}");

    assert!(!dbg.contains("dbsecret"), "DATABASE_URL leaked in Debug");
    assert!(!dbg.contains("natspass"), "NATS_URL password leaked in Debug");
    assert!(
        !dbg.contains("huburlpass"),
        "NOTIFICATION_HUB_URL password leaked in Debug"
    );
    assert!(
        !dbg.contains("wfurlpass"),
        "WORKFLOW_ENGINE_URL password leaked in Debug"
    );
    assert!(
        !dbg.contains("super-nats-token"),
        "NATS_TOKEN leaked in Debug"
    );
    assert!(
        !dbg.contains("hub-secret-key"),
        "NOTIFICATION_HUB_API_KEY leaked in Debug"
    );
    assert!(
        !dbg.contains("wf-api-secret"),
        "WORKFLOW_ENGINE_API_KEY leaked in Debug"
    );
    assert!(
        !dbg.contains("wf-hmac-secret"),
        "WORKFLOW_ENGINE_WEBHOOK_SECRET leaked in Debug"
    );
    assert!(dbg.contains("[REDACTED]"));
}

#[test]
fn redact_url_userinfo_strips_credentials() {
    assert_eq!(
        redact_url_userinfo("nats://user:p@ss@nats.internal:4222/path"),
        "nats://[REDACTED]@nats.internal:4222/path"
    );
    assert_eq!(
        redact_url_userinfo("nats://localhost:4222"),
        "nats://localhost:4222"
    );
    assert_eq!(
        redact_url_userinfo("user:pass@host:4222"),
        "[REDACTED]@host:4222"
    );
    assert_eq!(
        redact_url_userinfo("user:p@ss@host:4222/path?a=1"),
        "[REDACTED]@host:4222/path?a=1"
    );
    assert_eq!(
        redact_url_userinfo("https://host/@user"),
        "https://host/@user"
    );
    assert_eq!(
        redact_url_userinfo("https://host?handle=@user"),
        "https://host?handle=@user"
    );
    assert_eq!(
        redact_url_userinfo("https://host#@section"),
        "https://host#@section"
    );
    assert_eq!(
        redact_url_userinfo("https://u:p@host/@user?email=a@b"),
        "https://[REDACTED]@host/@user?email=a@b"
    );
    assert_eq!(redact_url_userinfo("host/@user"), "host/@user");
}

#[test]
fn app_config_rejects_out_of_range_pool_and_batch_settings() {
    let _lock = ENV_LOCK.lock().unwrap();

    for (key, bad_val) in [
        ("DATABASE_MAX_CONNECTIONS", "0"),
        ("DATABASE_MAX_CONNECTIONS", "201"),
        ("BATCH_SIZE", "0"),
        ("BATCH_SIZE", "50001"),
        ("BATCH_FLUSH_MS", "0"),
        ("BATCH_FLUSH_MS", "300001"),
    ] {
        clear_config_vars();
        set_required_vars();
        unsafe { std::env::set_var(key, bad_val) };
        let res = AppConfig::from_env();
        assert!(res.is_err(), "Expected {key}={bad_val} to be rejected");
    }
}

// ── Ecosystem integrations fail-closed & redirect SSRF guard ────

#[test]
fn notification_emitter_fails_closed_when_misconfigured() {
    assert!(
        !NotificationEmitter::new(false, "http://localhost:3001".into(), "k".into()).is_enabled()
    );
    assert!(
        !NotificationEmitter::new(true, "http://localhost:3001".into(), "   ".into()).is_enabled()
    );
    assert!(!NotificationEmitter::new(true, String::new(), "k".into()).is_enabled());
    assert!(!NotificationEmitter::new(true, "file:///etc/passwd".into(), "k".into()).is_enabled());
    assert!(!NotificationEmitter::new(true, "ftp://example.com".into(), "k".into()).is_enabled());
    assert!(
        NotificationEmitter::new(true, "https://notify.example.com/".into(), "key".into())
            .is_enabled()
    );
}

#[test]
fn workflow_trigger_fails_closed_and_normalizes_url() {
    assert!(
        !WorkflowTrigger::new(false, "http://localhost:8000".into(), "alerts".into(), None)
            .is_enabled()
    );
    assert!(
        !WorkflowTrigger::new(true, "http://localhost:8000".into(), "   ".into(), None)
            .is_enabled()
    );
    assert!(!WorkflowTrigger::new(true, String::new(), "alerts".into(), None).is_enabled());
    assert!(
        !WorkflowTrigger::new(true, "file:///etc/passwd".into(), "alerts".into(), None)
            .is_enabled()
    );

    let valid = WorkflowTrigger::new(
        true,
        "http://localhost:8000/".into(),
        "/hooks/alerts".into(),
        Some("secret".into()),
    );
    assert!(valid.is_enabled());
    assert_eq!(
        valid.build_url(),
        "http://localhost:8000/webhooks/hooks/alerts"
    );
}

#[tokio::test]
async fn notification_emitter_does_not_follow_redirects() {
    let trap_hits = Arc::new(AtomicUsize::new(0));
    let trap_hits_clone = Arc::clone(&trap_hits);
    let trap_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trap_addr = trap_listener.local_addr().unwrap();

    tokio::spawn(async move {
        if let Ok((mut sock, _)) = trap_listener.accept().await {
            trap_hits_clone.fetch_add(1, Ordering::SeqCst);
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    });

    let redirect_hits = Arc::new(AtomicUsize::new(0));
    let redirect_hits_clone = Arc::clone(&redirect_hits);
    let redirect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let redirect_addr = redirect_listener.local_addr().unwrap();

    tokio::spawn(async move {
        if let Ok((mut sock, _)) = redirect_listener.accept().await {
            let mut buf = [0u8; 2048];
            let _ = sock.read(&mut buf).await;
            redirect_hits_clone.fetch_add(1, Ordering::SeqCst);
            let resp = format!(
                "HTTP/1.1 302 Found\r\nLocation: http://{trap_addr}/ssrf\r\nContent-Length: 0\r\n\r\n"
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let emitter = NotificationEmitter::new(
        true,
        format!("http://{redirect_addr}"),
        "test-api-key".into(),
    );
    emitter.emit(
        "sensor.alert.critical",
        NotificationPayload {
            device_name: "d1".into(),
            device_id: Uuid::new_v4().to_string(),
            metric: "temp".into(),
            value: 99.0,
            threshold: 50.0,
            severity: "critical".into(),
            rule_condition: "above_threshold".into(),
            timestamp: "2026-12-29T00:00:00Z".into(),
        },
    );

    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(redirect_hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        trap_hits.load(Ordering::SeqCst),
        0,
        "NotificationEmitter must not follow HTTP redirects"
    );
}

#[tokio::test]
async fn workflow_trigger_does_not_follow_redirects_and_signs_payload() {
    let trap_hits = Arc::new(AtomicUsize::new(0));
    let trap_hits_clone = Arc::clone(&trap_hits);
    let trap_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trap_addr = trap_listener.local_addr().unwrap();

    tokio::spawn(async move {
        if let Ok((mut sock, _)) = trap_listener.accept().await {
            trap_hits_clone.fetch_add(1, Ordering::SeqCst);
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    });

    let seen_sig = Arc::new(Mutex::new(false));
    let seen_sig_clone = Arc::clone(&seen_sig);
    let redirect_hits = Arc::new(AtomicUsize::new(0));
    let redirect_hits_clone = Arc::clone(&redirect_hits);
    let redirect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let redirect_addr = redirect_listener.local_addr().unwrap();

    tokio::spawn(async move {
        if let Ok((mut sock, _)) = redirect_listener.accept().await {
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).to_lowercase();
            if req.contains("x-hub-signature-256: sha256=") {
                *seen_sig_clone.lock().unwrap() = true;
            }
            redirect_hits_clone.fetch_add(1, Ordering::SeqCst);
            let resp = format!(
                "HTTP/1.1 302 Found\r\nLocation: http://{trap_addr}/ssrf\r\nContent-Length: 0\r\n\r\n"
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });

    let trigger = WorkflowTrigger::new(
        true,
        format!("http://{redirect_addr}"),
        "alert-hook".into(),
        Some("hmac-secret".into()),
    );
    trigger.trigger(WorkflowPayload {
        alert_id: Uuid::new_v4().to_string(),
        device_id: Uuid::new_v4().to_string(),
        device_name: "d1".into(),
        metric: "temp".into(),
        value: 99.0,
        threshold: 50.0,
        severity: "critical".into(),
        rule_condition: "above_threshold".into(),
        timestamp: "2026-12-29T00:00:00Z".into(),
        iot_api_url: String::new(),
    });

    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(redirect_hits.load(Ordering::SeqCst), 1);
    assert!(*seen_sig.lock().unwrap(), "Expected HMAC signature header");
    assert_eq!(
        trap_hits.load(Ordering::SeqCst),
        0,
        "WorkflowTrigger must not follow HTTP redirects"
    );
}

// ── Bounded caches & rate limiter ───────────────────────────────

#[test]
fn rate_limiter_enforces_bucket_cap() {
    let limiter = RateLimiter::with_capacity(2);
    assert!(limiter.check("secret-key-1", 10));
    assert!(limiter.check("secret-key-2", 10));
    assert_eq!(limiter.len(), 2);

    // 3rd unknown key fails closed rather than growing memory unboundedly
    assert!(!limiter.check("secret-key-3", 10));
    assert_eq!(limiter.len(), 2);

    // Existing keys remain serviceable
    assert!(limiter.check("secret-key-1", 10));
}

#[test]
fn device_registration_cache_is_bounded_and_checks_tenant_owner() {
    let cache = DeviceRegistrationCache::with_capacity(2);
    let t1 = Uuid::new_v4();
    let t2 = Uuid::new_v4();
    let d1 = Uuid::new_v4();
    let d2 = Uuid::new_v4();
    let d3 = Uuid::new_v4();

    cache.insert(d1, t1);
    assert_eq!(cache.check_owner(d1, t1), Some(true));
    assert_eq!(cache.check_owner(d1, t2), Some(false));

    cache.insert(d2, t1);
    cache.insert(d3, t2);
    assert!(cache.len() <= 2);
}

// ── NATS subject injection & reading validation ─────────────────

#[test]
fn validate_reading_rejects_nats_wildcards_whitespace_and_control_chars() {
    assert!(validate_reading(10.0, "temp*", "C").is_err());
    assert!(validate_reading(10.0, "temp>", "C").is_err());
    assert!(validate_reading(10.0, "temp reading", "C").is_err());
    assert!(validate_reading(10.0, "temp\n", "C").is_err());
    assert!(validate_reading(10.0, "temp", "C\0").is_err());
    assert!(validate_reading(10.0, "pm2.5", "ug/m3").is_ok());
}

#[test]
fn sanitize_subject_token_neutralizes_separators_and_wildcards() {
    assert_eq!(sanitize_subject_token("pm2.5"), "pm2_5");
    assert_eq!(sanitize_subject_token("a.b*c>d e"), "a_b_c_d_e");
    assert_eq!(sanitize_subject_token("temperature-1_a"), "temperature-1_a");
    assert_eq!(sanitize_subject_token(""), "unknown");
    assert_eq!(sanitize_subject_token("   "), "unknown");
    assert_eq!(sanitize_subject_token("..."), "unknown");
    assert_eq!(sanitize_subject_token("***"), "unknown");
}

#[test]
fn nats_connect_options_accepts_optional_token() {
    let _no_tok = connect_options(None);
    let _empty_tok = connect_options(Some(""));
    let _with_tok = connect_options(Some("tok"));
}

#[tokio::test]
async fn evaluate_deviation_skips_non_positive_window_and_non_finite_inputs() {
    let lazy_pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgresql://invalid:invalid@127.0.0.1:1/none")
        .expect("lazy pool");

    let tid = Uuid::new_v4();
    let did = Uuid::new_v4();
    assert_eq!(
        evaluate_deviation(&lazy_pool, tid, did, "temp", 10.0, 2.0, 0)
            .await
            .unwrap(),
        DeviationResult::Skipped
    );
    assert_eq!(
        evaluate_deviation(&lazy_pool, tid, did, "temp", f64::NAN, 2.0, 60)
            .await
            .unwrap(),
        DeviationResult::Skipped
    );
    assert_eq!(
        evaluate_deviation(&lazy_pool, tid, did, "temp", 10.0, f64::INFINITY, 60)
            .await
            .unwrap(),
        DeviationResult::Skipped
    );
    assert_eq!(
        evaluate_deviation(&lazy_pool, tid, did, "temp", 10.0, f64::NAN, 60)
            .await
            .unwrap(),
        DeviationResult::Skipped
    );
    assert_eq!(
        evaluate_deviation(&lazy_pool, tid, did, "temp", 10.0, -1.0, 60)
            .await
            .unwrap(),
        DeviationResult::Skipped
    );
}

// ── Repository secret-hygiene & fail-closed compose defaults ────

#[test]
fn ignore_files_cover_env_and_secret_artifacts() {
    for path in [".gitignore", ".dockerignore"] {
        let content = std::fs::read_to_string(path).expect(path);
        for required in [
            ".env*",
            "!.env.example",
            "**/credentials.json",
            "**/*.key",
            "**/*.pem",
        ] {
            assert!(
                content.lines().any(|line| line.trim() == required),
                "{path} missing pattern {required}"
            );
        }
    }
}

#[test]
fn docker_compose_prod_defaults_integrations_to_false() {
    let content = std::fs::read_to_string("docker-compose.prod.yml").expect("compose file");
    assert!(
        content.contains("NOTIFICATION_HUB_ENABLED=${NOTIFICATION_HUB_ENABLED:-false}"),
        "NOTIFICATION_HUB_ENABLED must default to false in docker-compose.prod.yml"
    );
    assert!(
        content.contains("WORKFLOW_ENGINE_ENABLED=${WORKFLOW_ENGINE_ENABLED:-false}"),
        "WORKFLOW_ENGINE_ENABLED must default to false in docker-compose.prod.yml"
    );
}
