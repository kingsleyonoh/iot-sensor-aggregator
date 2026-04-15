use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::{error, info};

use iot_sensor_aggregator::api;
use iot_sensor_aggregator::config::AppConfig;
use iot_sensor_aggregator::consumer::batch::BatchBuffer;
use iot_sensor_aggregator::consumer::nats::run_consumer;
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

    // Spawn the batch flush timer task
    let timer_buffer = Arc::clone(&batch_buffer);
    let flush_interval = config.batch_flush_ms;
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(Duration::from_millis(flush_interval));
        loop {
            interval.tick().await;
            if let Err(e) = timer_buffer.flush().await {
                error!(error = %e, "Timer flush failed");
            }
        }
    });

    // Spawn the NATS consumer
    let nats_state = Arc::clone(&app_state);
    let consumer_resolver = Arc::new(TenantResolver::new(db_pool.clone()));
    let consumer_buffer = Arc::clone(&batch_buffer);
    let nats_url = config.nats_url.clone();
    let nats_subject = config.nats_subject.clone();
    let nats_token = config.nats_token.clone();
    let consumer_pool = db_pool.clone();
    let consumer_notifier = app_state.notification_emitter.clone();
    let consumer_workflow = app_state.workflow_trigger.clone();

    tokio::spawn(async move {
        nats_state.set_nats_connected(true);
        if let Err(e) = run_consumer(
            &nats_url,
            &nats_subject,
            nats_token.as_deref(),
            consumer_resolver,
            consumer_buffer,
            consumer_pool,
            consumer_notifier,
            consumer_workflow,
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

    // Graceful shutdown: wait for ctrl_c, then drain connections
    let shutdown_state = Arc::clone(&app_state);
    let shutdown_pool = db_pool.clone();
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(shutdown_state, shutdown_pool))
        .await
        .expect("Server failed");
}

/// Wait for SIGINT (ctrl_c), then drain the DB pool.
async fn shutdown_signal(state: Arc<AppState>, pool: sqlx::PgPool) {
    tokio::signal::ctrl_c()
        .await
        .expect("Failed to install ctrl_c handler");

    info!("Shutdown signal received, draining connections...");
    state.set_nats_connected(false);
    pool.close().await;
    info!("Database pool closed, shutting down");
}
