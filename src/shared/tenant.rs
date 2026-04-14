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
#[allow(dead_code)]
struct TenantRow {
    id: Uuid,
    name: String,
    api_key_hash: String,
    is_active: Option<bool>,
    api_key_prefix: Option<String>,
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

    /// Extract the prefix from an API key.
    ///
    /// For keys with `iot_sk_` prefix, returns the first 8 chars
    /// after the prefix. For other keys, returns the first 8 chars.
    fn extract_prefix(api_key: &str) -> String {
        if let Some(rest) = api_key.strip_prefix("iot_sk_") {
            rest.chars().take(8).collect()
        } else {
            api_key.chars().take(8).collect()
        }
    }

    /// Try to verify a single tenant row. On match, cache and return.
    fn try_verify_and_cache(
        &self,
        api_key: &str,
        row: &TenantRow,
    ) -> Option<Tenant> {
        let argon2 = Argon2::default();
        let parsed_hash = match PasswordHash::new(&row.api_key_hash) {
            Ok(h) => h,
            Err(e) => {
                warn!(
                    tenant_id = %row.id,
                    error = %e,
                    "Invalid stored hash format"
                );
                return None;
            }
        };

        if argon2
            .verify_password(api_key.as_bytes(), &parsed_hash)
            .is_ok()
        {
            let tenant = Tenant {
                id: row.id,
                name: row.name.clone(),
                is_active: row.is_active.unwrap_or(true),
            };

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

        None
    }

    /// Query active tenants from DB and verify the API key.
    ///
    /// Uses a two-phase approach:
    /// 1. Try prefix-based lookup (few rows with matching prefix).
    /// 2. Fall back to scan for legacy tenants without a prefix
    ///    (bounded to 50 rows to prevent DoS).
    async fn lookup_from_db(&self, api_key: &str) -> Option<Tenant> {
        let prefix = Self::extract_prefix(api_key);

        // Phase 1: Prefix-based lookup (fast path — typically 1 row)
        let rows = sqlx::query_as::<_, TenantRow>(
            "SELECT id, name, api_key_hash, is_active, api_key_prefix \
             FROM tenants \
             WHERE api_key_prefix = $1 AND is_active = true",
        )
        .bind(&prefix)
        .fetch_all(&self.pool)
        .await;

        match rows {
            Ok(rs) => {
                for r in &rs {
                    if let Some(tenant) = self.try_verify_and_cache(api_key, r) {
                        return Some(tenant);
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "Failed prefix lookup for tenant");
            }
        }

        // Phase 2: Legacy fallback — scan tenants without a prefix
        // Bounded to 50 rows to prevent unbounded argon2 iteration.
        let rows = sqlx::query_as::<_, TenantRow>(
            "SELECT id, name, api_key_hash, is_active, api_key_prefix \
             FROM tenants \
             WHERE api_key_prefix IS NULL AND is_active = true \
             LIMIT 50",
        )
        .fetch_all(&self.pool)
        .await;

        let rows = match rows {
            Ok(r) => r,
            Err(e) => {
                warn!(error = %e, "Failed to query tenants (fallback)");
                return None;
            }
        };

        for r in &rows {
            if let Some(tenant) = self.try_verify_and_cache(api_key, r) {
                return Some(tenant);
            }
        }

        debug!("No tenant matched the provided API key");
        None
    }
}
