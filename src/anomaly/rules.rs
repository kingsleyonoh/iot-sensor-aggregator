//! Alert rule query — fetches matching rules for anomaly evaluation.
//!
//! Queries the `alert_rules` table for rules that match a given
//! (tenant_id, device_id, metric) tuple. Returns both device-specific
//! rules AND global rules (device_id IS NULL).
//!
//! Only enabled rules (enabled = TRUE) are returned.

use sqlx::PgPool;
use uuid::Uuid;

/// An alert rule fetched from the database.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct AlertRule {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub device_id: Option<Uuid>,
    pub metric: String,
    pub condition_type: String,
    pub threshold_value: f64,
    pub window_minutes: Option<i32>,
    pub cooldown_minutes: Option<i32>,
    pub severity: String,
    pub enabled: Option<bool>,
}

/// Fetch all enabled alert rules matching the given tenant, device, and metric.
///
/// Returns rules where:
/// - `tenant_id` matches
/// - `device_id` matches OR `device_id IS NULL` (global rules)
/// - `metric` matches
/// - `enabled = TRUE`
pub async fn fetch_matching_rules(
    pool: &PgPool,
    tenant_id: Uuid,
    device_id: Uuid,
    metric: &str,
) -> Result<Vec<AlertRule>, sqlx::Error> {
    let rules = sqlx::query_as::<_, AlertRule>(
        "SELECT id, tenant_id, device_id, metric, condition_type, \
         threshold_value, window_minutes, cooldown_minutes, severity, enabled \
         FROM alert_rules \
         WHERE tenant_id = $1 \
           AND (device_id = $2 OR device_id IS NULL) \
           AND metric = $3 \
           AND enabled = TRUE",
    )
    .bind(tenant_id)
    .bind(device_id)
    .bind(metric)
    .fetch_all(pool)
    .await?;

    Ok(rules)
}
