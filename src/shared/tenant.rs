//! Tenant resolution with DashMap cache and argon2 verification.
//!
//! Resolves API keys to tenant identities. Uses a per-entry 5-minute
//! TTL cache backed by DashMap for O(1) lookups on the hot path.
//! argon2 hash verification only runs on cache miss.

use std::time::Instant;

use argon2::{Argon2, PasswordHash, PasswordVerifier};
use dashmap::DashMap;
use sqlx::PgPool;
use tracing::{debug, warn};
use uuid::Uuid;

/// Cache TTL: 5 minutes per entry.
const CACHE_TTL_SECS: u64 = 300;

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

/// A cached tenant entry with creation timestamp for TTL expiry.
#[derive(Debug, Clone)]
struct CachedTenant {
    tenant: Tenant,
    cached_at: Instant,
}

impl CachedTenant {
    fn is_expired(&self) -> bool {
        self.cached_at.elapsed().as_secs() >= CACHE_TTL_SECS
    }
}

/// Row type for the tenants query.
#[derive(Debug, sqlx::FromRow)]
struct TenantRow {
    id: Uuid,
    name: String,
    api_key_hash: String,
    is_active: Option<bool>,
}

/// Resolves API keys to tenant identities.
///
/// Uses a `DashMap<String, CachedTenant>` with per-entry 5-minute TTL.
/// On cache miss, queries the `tenants` table and verifies the argon2
/// hash. On match, caches the resolved tenant.
///
/// Shared across the application via `Arc<TenantResolver>` in AppState.
pub struct TenantResolver {
    pool: PgPool,
    cache: DashMap<String, CachedTenant>,
}

impl TenantResolver {
    /// Create a new resolver backed by the given database pool.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            cache: DashMap::new(),
        }
    }

    /// Resolve an API key to a tenant.
    ///
    /// Returns `Some(Tenant)` if the key matches an active tenant,
    /// `None` otherwise.
    ///
    /// 1. Check DashMap cache by raw key (O(1)).
    /// 2. If found and not expired, return cached tenant.
    /// 3. If expired, remove entry and fall through.
    /// 4. On cache miss: load active tenants from DB, verify argon2
    ///    hashes. On match, cache and return. On no match, return None.
    pub async fn resolve(&self, api_key: &str) -> Option<Tenant> {
        // Check cache first
        if let Some(entry) = self.cache.get(api_key) {
            if !entry.is_expired() {
                debug!(tenant_id = %entry.tenant.id, "Cache hit");
                return Some(entry.tenant.clone());
            }
            // Expired — drop the read guard before removing
            drop(entry);
            self.cache.remove(api_key);
            debug!("Cache entry expired, re-querying DB");
        }

        // Cache miss — query DB for active tenants
        self.lookup_from_db(api_key).await
    }

    /// Expire all cached entries. Used for testing TTL behavior.
    pub fn expire_all(&self) {
        self.cache.clear();
    }

    /// Query active tenants from DB and verify the API key against
    /// each stored argon2 hash. On match, cache and return the tenant.
    async fn lookup_from_db(&self, api_key: &str) -> Option<Tenant> {
        let rows = sqlx::query_as::<_, TenantRow>(
            "SELECT id, name, api_key_hash, is_active \
             FROM tenants WHERE is_active = true",
        )
        .fetch_all(&self.pool)
        .await;

        let rows = match rows {
            Ok(r) => r,
            Err(e) => {
                warn!(error = %e, "Failed to query tenants");
                return None;
            }
        };

        let argon2 = Argon2::default();

        for row in rows {
            let parsed_hash = match PasswordHash::new(&row.api_key_hash) {
                Ok(h) => h,
                Err(e) => {
                    warn!(
                        tenant_id = %row.id,
                        error = %e,
                        "Invalid stored hash format"
                    );
                    continue;
                }
            };

            if argon2
                .verify_password(api_key.as_bytes(), &parsed_hash)
                .is_ok()
            {
                let tenant = Tenant {
                    id: row.id,
                    name: row.name,
                    is_active: row.is_active.unwrap_or(true),
                };

                // Cache the resolved tenant
                self.cache.insert(
                    api_key.to_string(),
                    CachedTenant {
                        tenant: tenant.clone(),
                        cached_at: Instant::now(),
                    },
                );

                debug!(tenant_id = %tenant.id, "Resolved tenant from DB");
                return Some(tenant);
            }
        }

        debug!("No tenant matched the provided API key");
        None
    }
}
