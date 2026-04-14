use uuid::Uuid;

/// Resolved tenant information extracted from API key authentication.
///
/// Stored in the DashMap cache and injected into Axum request extensions
/// by the auth middleware.
#[derive(Debug, Clone)]
pub struct Tenant {
    pub id: Uuid,
    pub name: String,
    pub is_active: bool,
}

/// Resolves API keys to tenant identities.
///
/// Uses a `DashMap<String, CachedTenant>` with per-entry 5-minute TTL.
/// On cache miss, queries the `tenants` table and verifies the argon2
/// hash. On match, caches the resolved tenant.
///
/// Shared across the application via `Arc<TenantResolver>` in AppState.
///
/// **Stub implementation.** Full DashMap + argon2 logic will be added
/// in Phase 1 (`TenantResolver` task in progress.md).
pub struct TenantResolver {
    pool: sqlx::PgPool,
}

impl TenantResolver {
    /// Create a new resolver backed by the given database pool.
    pub fn new(pool: sqlx::PgPool) -> Self {
        Self { pool }
    }

    /// Resolve an API key to a tenant.
    ///
    /// Returns `Some(Tenant)` if the key matches an active tenant,
    /// `None` otherwise.
    ///
    /// **Phase 1 will add:** DashMap cache, argon2 verification, TTL expiry.
    /// Current stub always queries the DB (no caching).
    pub async fn resolve(&self, _api_key: &str) -> Option<Tenant> {
        // Phase 1: implement DashMap cache lookup, argon2 hash verification,
        // TTL-based cache invalidation. For now return None so the system
        // compiles and the interface is established.
        let _pool = &self.pool;
        None
    }
}
