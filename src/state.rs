use sqlx::PgPool;

use crate::shared::tenant::TenantResolver;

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
    /// Database connection pool (sqlx PgPool — internally Arc'd).
    pub pool: PgPool,

    /// Resolves API keys to tenant identities with caching.
    pub tenant_resolver: TenantResolver,
}

impl AppState {
    /// Create a new AppState from its component parts.
    pub fn new(pool: PgPool, tenant_resolver: TenantResolver) -> Self {
        Self {
            pool,
            tenant_resolver,
        }
    }
}
