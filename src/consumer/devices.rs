//! Device auto-registration — checks if a device_id exists for a tenant
//! and creates it with device_type='unknown' if not found.
//!
//! Called by the NATS consumer before pushing readings to the batch buffer.

use dashmap::DashMap;
use sqlx::PgPool;
use tracing::info;
use uuid::Uuid;

/// Maximum number of cached device-to-tenant ownership entries.
const MAX_DEVICE_CACHE_ENTRIES: usize = 10_000;

/// Bounded cache mapping `device_id -> tenant_id` to avoid hitting the
/// database for device registration on every ingested reading.
pub struct DeviceRegistrationCache {
    entries: DashMap<Uuid, Uuid>,
    max_entries: usize,
}

impl DeviceRegistrationCache {
    /// Create a new cache with the default entry cap.
    pub fn new() -> Self {
        Self::with_capacity(MAX_DEVICE_CACHE_ENTRIES)
    }

    /// Create a new cache with an explicit entry cap.
    pub fn with_capacity(max_entries: usize) -> Self {
        Self {
            entries: DashMap::new(),
            max_entries: max_entries.max(1),
        }
    }

    /// Check if `device_id` is already confirmed owned by `tenant_id`.
    pub fn check_owner(&self, device_id: Uuid, tenant_id: Uuid) -> Option<bool> {
        self.entries
            .get(&device_id)
            .map(|owner| *owner == tenant_id)
    }

    /// Record a confirmed `device_id -> tenant_id` ownership mapping.
    pub fn insert(&self, device_id: Uuid, tenant_id: Uuid) {
        if !self.entries.contains_key(&device_id) && self.entries.len() >= self.max_entries {
            // Compute evict_id in its own scope so the DashMap shard read guard
            // from `iter()` is dropped before calling `remove()`.
            let evict_id = self.entries.iter().next().map(|entry| *entry.key());
            if let Some(id) = evict_id {
                self.entries.remove(&id);
            }
        }
        self.entries.insert(device_id, tenant_id);
    }

    /// Current number of cached entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Default for DeviceRegistrationCache {
    fn default() -> Self {
        Self::new()
    }
}

/// Ensure a device is registered for the given tenant.
///
/// If the device_id does not exist in the `devices` table, inserts a
/// new row with `device_type = 'unknown'` and `name = device_id`.
/// If the device already exists for this tenant, this is a no-op.
///
/// Uses `ON CONFLICT DO NOTHING` to handle concurrent registrations
/// safely without race conditions.
pub async fn ensure_device_registered(
    pool: &PgPool,
    device_id: Uuid,
    tenant_id: Uuid,
) -> Result<(), sqlx::Error> {
    let _ = ensure_device_belongs_to_tenant(pool, device_id, tenant_id, None).await?;
    Ok(())
}

/// Ensure a device exists and verify it belongs to `tenant_id`.
///
/// Returns `Ok(true)` if the device is owned by `tenant_id` (existing or
/// newly auto-registered), or `Ok(false)` if `device_id` already belongs to
/// a different tenant. Uses `cache` when provided to avoid per-reading queries.
pub async fn ensure_device_belongs_to_tenant(
    pool: &PgPool,
    device_id: Uuid,
    tenant_id: Uuid,
    cache: Option<&DeviceRegistrationCache>,
) -> Result<bool, sqlx::Error> {
    if let Some(c) = cache
        && let Some(matches) = c.check_owner(device_id, tenant_id)
    {
        return Ok(matches);
    }

    // Fast path: check existing owner by primary key
    let existing_owner: Option<(Uuid,)> =
        sqlx::query_as("SELECT tenant_id FROM devices WHERE id = $1 LIMIT 1")
            .bind(device_id)
            .fetch_optional(pool)
            .await?;

    if let Some((owner_id,)) = existing_owner {
        if let Some(c) = cache {
            c.insert(device_id, owner_id);
        }
        return Ok(owner_id == tenant_id);
    }

    // Auto-register with type='unknown', name=device_id
    let device_name = device_id.to_string();
    let inserted: Option<(Uuid,)> = sqlx::query_as(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, $3, 'unknown') \
         ON CONFLICT (id) DO NOTHING \
         RETURNING tenant_id",
    )
    .bind(device_id)
    .bind(tenant_id)
    .bind(&device_name)
    .fetch_optional(pool)
    .await?;

    if let Some((owner_id,)) = inserted {
        info!(
            device_id = %device_id,
            tenant_id = %tenant_id,
            "Auto-registered unknown device"
        );
        if let Some(c) = cache {
            c.insert(device_id, owner_id);
        }
        return Ok(owner_id == tenant_id);
    }

    // Lost a concurrent insert race; re-check actual owner
    let owner: Option<(Uuid,)> =
        sqlx::query_as("SELECT tenant_id FROM devices WHERE id = $1 LIMIT 1")
            .bind(device_id)
            .fetch_optional(pool)
            .await?;

    if let Some((owner_id,)) = owner {
        if let Some(c) = cache {
            c.insert(device_id, owner_id);
        }
        Ok(owner_id == tenant_id)
    } else {
        Ok(false)
    }
}
