//! Device auto-registration — checks if a device_id exists for a tenant
//! and creates it with device_type='unknown' if not found.
//!
//! Called by the NATS consumer before pushing readings to the batch buffer.

use sqlx::PgPool;
use tracing::info;
use uuid::Uuid;

/// Ensure a device is registered for the given tenant.
///
/// If the device_id does not exist in the `devices` table, inserts a
/// new row with `device_type = 'unknown'` and `name = device_id`.
/// If the device already exists, this is a no-op.
///
/// Uses `ON CONFLICT DO NOTHING` to handle concurrent registrations
/// safely without race conditions.
pub async fn ensure_device_registered(
    pool: &PgPool,
    device_id: Uuid,
    tenant_id: Uuid,
) -> Result<(), sqlx::Error> {
    // Check if device already exists for this tenant (fast path)
    let exists: Option<(Uuid,)> = sqlx::query_as(
        "SELECT id FROM devices WHERE id = $1 AND tenant_id = $2 LIMIT 1",
    )
    .bind(device_id)
    .bind(tenant_id)
    .fetch_optional(pool)
    .await?;

    if exists.is_some() {
        return Ok(());
    }

    // Auto-register with type='unknown', name=device_id
    let device_name = device_id.to_string();
    sqlx::query(
        "INSERT INTO devices (id, tenant_id, name, device_type) \
         VALUES ($1, $2, $3, 'unknown') \
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(device_id)
    .bind(tenant_id)
    .bind(&device_name)
    .execute(pool)
    .await?;

    info!(
        device_id = %device_id,
        tenant_id = %tenant_id,
        "Auto-registered unknown device"
    );

    Ok(())
}
