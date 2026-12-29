//! Tenant resolution with bounded DashMap cache and argon2 verification.
//!
//! Resolves API keys to tenant identities. Uses a per-entry 5-minute
//! TTL cache backed by a bounded DashMap keyed by SHA-256 digest (never
//! raw API keys) for O(1) lookups on the hot path.
//! argon2 hash verification runs on Tokio's blocking thread pool so async
//! worker threads are never stalled.

use std::sync::Arc;
use std::time::Instant;

use argon2::{Argon2, PasswordHash, PasswordVerifier};
use dashmap::DashMap;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tracing::{debug, warn};
use uuid::Uuid;

/// Cache TTL: 5 minutes per entry.
const CACHE_TTL_SECS: u64 = 300;
/// Maximum number of cached tenant entries.
const MAX_CACHE_ENTRIES: usize = 10_000;

/// Hash an API key for cache indexing so raw secrets are not held in memory.
fn cache_key(api_key: &str) -> [u8; 32] {
    let digest = Sha256::digest(api_key.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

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
/// Uses a bounded `DashMap<[u8; 32], CachedTenant>` with per-entry 5-minute TTL.
/// On cache miss, queries the `tenants` table and verifies the argon2
/// hash off the async worker pool. On match, caches the resolved tenant.
///
/// Cloning is cheap and shares the same cache across API handlers and the
/// NATS consumer.
#[derive(Clone)]
pub struct TenantResolver {
    pool: PgPool,
    cache: Arc<DashMap<[u8; 32], CachedTenant>>,
    max_entries: usize,
}

impl TenantResolver {
    /// Create a new resolver backed by the given database pool.
    pub fn new(pool: PgPool) -> Self {
        Self::with_capacity(pool, MAX_CACHE_ENTRIES)
    }

    /// Create a new resolver with an explicit cache capacity bound.
    pub fn with_capacity(pool: PgPool, max_entries: usize) -> Self {
        Self {
            pool,
            cache: Arc::new(DashMap::new()),
            max_entries: max_entries.max(1),
        }
    }

    /// Return the current number of cached tenant entries.
    pub fn cache_len(&self) -> usize {
        self.cache.len()
    }

    /// Resolve an API key to a tenant.
    ///
    /// Returns `Some(Tenant)` if the key matches an active tenant,
    /// `None` otherwise.
    ///
    /// 1. Check DashMap cache by SHA-256 digest of the key (O(1)).
    /// 2. If found and not expired, return cached tenant.
    /// 3. If expired, remove entry and fall through.
    /// 4. On cache miss: load active tenants from DB, verify argon2
    ///    hashes on blocking thread pool. On match, cache and return.
    pub async fn resolve(&self, api_key: &str) -> Option<Tenant> {
        let key_digest = cache_key(api_key);

        // Check cache first
        if let Some(entry) = self.cache.get(&key_digest) {
            if !entry.is_expired() {
                debug!(tenant_id = %entry.tenant.id, "Cache hit");
                return Some(entry.tenant.clone());
            }
            // Expired — drop the read guard before removing
            drop(entry);
            self.cache.remove(&key_digest);
            debug!("Cache entry expired, re-querying DB");
        }

        // Cache miss — query DB for active tenants
        self.lookup_from_db(api_key, key_digest).await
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

    /// Insert a resolved tenant into the bounded cache, evicting expired
    /// entries first if capacity has been reached.
    fn insert_cached(&self, key_digest: [u8; 32], tenant: Tenant) {
        if !self.cache.contains_key(&key_digest) && self.cache.len() >= self.max_entries {
            self.cache.retain(|_, entry| !entry.is_expired());
            if self.cache.len() >= self.max_entries {
                // Compute evict_key in its own statement so the DashMap shard read
                // guard from `iter()` is dropped before calling `remove()`.
                let evict_key = self.cache.iter().next().map(|entry| *entry.key());
                if let Some(key) = evict_key {
                    self.cache.remove(&key);
                }
            }
        }

        self.cache.insert(
            key_digest,
            CachedTenant {
                tenant,
                cached_at: Instant::now(),
            },
        );
    }

    /// Verify candidate rows against `api_key` on Tokio's blocking pool
    /// so CPU-intensive Argon2 never blocks async worker threads.
    async fn verify_candidates(
        &self,
        api_key: &str,
        key_digest: [u8; 32],
        rows: Vec<TenantRow>,
    ) -> Option<Tenant> {
        if rows.is_empty() {
            return None;
        }

        let key_owned = api_key.to_string();
        let matched = tokio::task::spawn_blocking(move || {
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
                    .verify_password(key_owned.as_bytes(), &parsed_hash)
                    .is_ok()
                {
                    return Some(Tenant {
                        id: row.id,
                        name: row.name,
                        is_active: row.is_active.unwrap_or(true),
                    });
                }
            }
            None
        })
        .await;

        match matched {
            Ok(Some(tenant)) => {
                self.insert_cached(key_digest, tenant.clone());
                debug!(tenant_id = %tenant.id, "Resolved tenant from DB");
                Some(tenant)
            }
            Ok(None) => None,
            Err(e) => {
                warn!(error = %e, "Tenant verification task failed");
                None
            }
        }
    }

    /// Query active tenants from DB and verify the API key.
    ///
    /// Uses a two-phase approach:
    /// 1. Try prefix-based lookup (few rows with matching prefix).
    /// 2. Fall back to scan for legacy tenants without a prefix
    ///    (bounded to 50 rows to prevent DoS).
    async fn lookup_from_db(&self, api_key: &str, key_digest: [u8; 32]) -> Option<Tenant> {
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
                if let Some(tenant) = self.verify_candidates(api_key, key_digest, rs).await {
                    return Some(tenant);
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

        if let Some(tenant) = self.verify_candidates(api_key, key_digest, rows).await {
            return Some(tenant);
        }

        debug!("No tenant matched the provided API key");
        None
    }
}
