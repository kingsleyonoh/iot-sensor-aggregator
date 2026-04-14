use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Instant;

use sqlx::PgPool;

use crate::api::rate_limit::RateLimiter;
use crate::shared::notifications::NotificationEmitter;
use crate::shared::tenant::TenantResolver;
use crate::shared::workflows::WorkflowTrigger;

/// Shared application state, created once at startup and injected
/// into Axum handlers via `State<Arc<AppState>>`.
///
/// All fields are either `Clone`-cheap (PgPool is an Arc internally)
/// or wrapped in `Arc` at the point of creation. This struct itself
/// is wrapped in `Arc<AppState>` before being passed to the router.
///
/// New shared utilities (NotificationEmitter, WorkflowTrigger, etc.)
/// will be added here as they are implemented.
pub struct AppState {
    /// Database connection pool (sqlx PgPool -- internally Arc'd).
    pub pool: PgPool,

    /// Resolves API keys to tenant identities with caching.
    pub tenant_resolver: TenantResolver,

    /// Fire-and-forget HTTP client for the Notification Hub.
    pub notification_emitter: NotificationEmitter,

    /// Fire-and-forget HTTP client for the Workflow Engine.
    pub workflow_trigger: WorkflowTrigger,

    /// In-memory rate limiter keyed by API key.
    pub rate_limiter: RateLimiter,

    /// Server start time for uptime calculation.
    start_time: Mutex<Option<Instant>>,

    /// Whether the NATS connection is alive.
    nats_connected: AtomicBool,

    /// Whether public tenant self-registration is enabled.
    self_registration_enabled: AtomicBool,
}

impl AppState {
    /// Create a new AppState from its component parts.
    pub fn new(
        pool: PgPool,
        tenant_resolver: TenantResolver,
        notification_emitter: NotificationEmitter,
        workflow_trigger: WorkflowTrigger,
    ) -> Self {
        Self {
            pool,
            tenant_resolver,
            notification_emitter,
            workflow_trigger,
            rate_limiter: RateLimiter::new(),
            start_time: Mutex::new(None),
            nats_connected: AtomicBool::new(false),
            self_registration_enabled: AtomicBool::new(false),
        }
    }

    /// Set the server start time (called once at startup).
    pub fn set_start_time(&self, instant: Instant) {
        let mut guard = self.start_time.lock().expect("start_time lock poisoned");
        *guard = Some(instant);
    }

    /// Get uptime in seconds since start_time was set.
    pub fn uptime_seconds(&self) -> u64 {
        let guard = self.start_time.lock().expect("start_time lock poisoned");
        guard.map_or(0, |t| t.elapsed().as_secs())
    }

    /// Set the NATS connection status.
    pub fn set_nats_connected(&self, connected: bool) {
        self.nats_connected.store(connected, Ordering::Relaxed);
    }

    /// Check if NATS is connected.
    pub fn is_nats_connected(&self) -> bool {
        self.nats_connected.load(Ordering::Relaxed)
    }

    /// Set whether self-registration is enabled.
    pub fn set_self_registration_enabled(&self, enabled: bool) {
        self.self_registration_enabled.store(enabled, Ordering::Relaxed);
    }

    /// Check if self-registration is enabled.
    pub fn is_self_registration_enabled(&self) -> bool {
        self.self_registration_enabled.load(Ordering::Relaxed)
    }
}
