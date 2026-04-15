//! Cooldown enforcement for alert rules.
//!
//! Checks whether a recent alert already exists for the same
//! (rule_id, device_id) combination within the cooldown window.
//! Returns `true` if within cooldown (alert should be skipped).

use sqlx::PgPool;
use uuid::Uuid;

/// Check whether an alert was recently fired for this rule + device.
///
/// Returns `true` if an alert exists with the same `rule_id` and
/// `device_id` where `created_at > NOW() - cooldown_minutes`.
/// Returns `false` if no recent alert exists (safe to fire).
pub async fn check_cooldown(
    pool: &PgPool,
    rule_id: Uuid,
    device_id: Uuid,
    cooldown_minutes: i32,
) -> Result<bool, sqlx::Error> {
    let row: (bool,) = sqlx::query_as(
        "SELECT EXISTS(\
             SELECT 1 FROM alerts \
             WHERE rule_id = $1 \
               AND device_id = $2 \
               AND created_at > NOW() - make_interval(mins => $3)\
         )",
    )
    .bind(rule_id)
    .bind(device_id)
    .bind(cooldown_minutes)
    .fetch_one(pool)
    .await?;

    Ok(row.0)
}
