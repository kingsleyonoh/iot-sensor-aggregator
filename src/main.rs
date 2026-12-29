use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::{error, info, warn};

use iot_sensor_aggregator::api;
use iot_sensor_aggregator::config::AppConfig;
use iot_sensor_aggregator::consumer::batch::BatchBuffer;
use iot_sensor_aggregator::consumer::nats::run_consumer_with_shutdown;
use iot_sensor_aggregator::db::pool;
use iot_sensor_aggregator::shared::notifications::NotificationEmitter;
use iot_sensor_aggregator::shared::tenant::TenantResolver;
use iot_sensor_aggregator::shared::workflows::WorkflowTrigger;
use iot_sensor_aggregator::state::AppState;

mod logging;

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    logging::init();

    let config = AppConfig::from_env().expect("Failed to load configuration");

    // Initialize database pool
    let db_pool = pool::connect(
        &config.database_url,
        Some(config.database_max_connections),
    )
    .await;

    // Initialize shared utilities
    let tenant_resolver = TenantResolver::new(db_pool.clone());
    let notification_emitter = NotificationEmitter::new(
        config.notification_hub_enabled,
        config.notification_hub_url.clone(),
        config.notification_hub_api_key.clone().unwrap_or_default(),
    );
    let workflow_trigger = WorkflowTrigger::new(
        config.workflow_engine_enabled,
        config.workflow_engine_url.clone(),
        config.workflow_engine_webhook_path.clone().unwrap_or_default(),
        config.workflow_engine_webhook_secret.clone(),
    );

    // Install Prometheus metrics exporter
    let prom_builder = metrics_exporter_prometheus::PrometheusBuilder::new();
    let prom_handle = prom_builder
        .install_recorder()
        .expect("Failed to install Prometheus recorder");

    // Build shared application state
    let app_state = Arc::new(AppState::new(
        db_pool.clone(),
        tenant_resolver,
        notification_emitter,
        workflow_trigger,
    ));
    app_state.set_start_time(Instant::now());
    app_state.set_self_registration_enabled(config.self_registration_enabled);

    // Create batch buffer for the NATS consumer
    let batch_buffer = Arc::new(BatchBuffer::new(
        db_pool.clone(),
        config.batch_size,
        config.batch_flush_ms,
    ));

    // Shutdown coordination channel for background producer tasks
    let (shutdown_tx, mut timer_shutdown_rx) = tokio::sync::watch::channel(false);
    let consumer_shutdown_rx = shutdown_tx.subscribe();

    // Spawn the batch flush timer task
    let timer_buffer = Arc::clone(&batch_buffer);
    let flush_interval = config.batch_flush_ms.max(1);
    let timer_handle = tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(Duration::from_millis(flush_interval));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                () = wait_for_shutdown(&mut timer_shutdown_rx) => {
                    info!("Batch flush timer received shutdown signal, stopping");
                    break;
                }
                _ = interval.tick() => {
                    if let Err(e) = timer_buffer.flush().await {
                        error!(error = %e, "Timer flush failed");
                    }
                }
            }
        }
    });

    // Spawn the NATS consumer (shares the API TenantResolver cache)
    let nats_state = Arc::clone(&app_state);
    let consumer_resolver = Arc::new(app_state.tenant_resolver.clone());
    let consumer_buffer = Arc::clone(&batch_buffer);
    let nats_url = config.nats_url.clone();
    let nats_subject = config.nats_subject.clone();
    let nats_token = config.nats_token.clone();
    let consumer_pool = db_pool.clone();
    let consumer_notifier = app_state.notification_emitter.clone();
    let consumer_workflow = app_state.workflow_trigger.clone();

    let consumer_handle = tokio::spawn(async move {
        let status_state = Arc::clone(&nats_state);
        if let Err(e) = run_consumer_with_shutdown(
            &nats_url,
            &nats_subject,
            nats_token.as_deref(),
            consumer_resolver,
            consumer_buffer,
            consumer_pool,
            consumer_notifier,
            consumer_workflow,
            consumer_shutdown_rx,
            move |connected| status_state.set_nats_connected(connected),
        )
        .await
        {
            error!(error = %e, "NATS consumer failed");
            nats_state.set_nats_connected(false);
        }
    });

    // Build the router with all routes and middleware
    let app = api::router(Arc::clone(&app_state), prom_handle);

    let addr: SocketAddr = format!("{}:{}", config.host, config.port)
        .parse()
        .expect("Invalid HOST:PORT combination");

    info!("Starting server on {addr}");

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("Failed to bind TCP listener");

    // 1. Drain active HTTP requests until SIGINT/SIGTERM arrives
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("Server failed");

    // 2. Stop background producer tasks and wait (bounded) for them to exit
    const SHUTDOWN_JOIN_TIMEOUT: Duration = Duration::from_secs(5);
    info!("HTTP server drained; stopping background producers...");
    let _ = shutdown_tx.send(true);
    tokio::join!(
        join_with_timeout("NATS consumer", consumer_handle, SHUTDOWN_JOIN_TIMEOUT),
        join_with_timeout("batch flush timer", timer_handle, SHUTDOWN_JOIN_TIMEOUT),
    );

    // 3. Mark NATS disconnected now that the consumer has stopped
    app_state.set_nats_connected(false);

    // 4. Flush pending readings once zero producers remain
    if let Err(e) = batch_buffer.flush().await {
        error!(error = %e, "Final batch flush on shutdown failed");
    }

    // 5. Close DB pool last
    db_pool.close().await;
    info!("Database pool closed, shutting down");
}

async fn wait_for_shutdown(shutdown: &mut tokio::sync::watch::Receiver<bool>) {
    while !*shutdown.borrow_and_update() {
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

async fn join_with_timeout(
    name: &'static str,
    mut handle: tokio::task::JoinHandle<()>,
    timeout: Duration,
) {
    match tokio::time::timeout(timeout, &mut handle).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            error!(task = name, error = %e, "Background task failed during shutdown");
        }
        Err(_) => {
            warn!(
                task = name,
                timeout_secs = timeout.as_secs(),
                "Timed out waiting for background task shutdown; aborting"
            );
            handle.abort();
            let _ = handle.await;
        }
    }
}

/// Wait for SIGINT (or SIGTERM on Unix).
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("Failed to install ctrl_c handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("Failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }

    info!("Shutdown signal received, draining HTTP connections...");
}
