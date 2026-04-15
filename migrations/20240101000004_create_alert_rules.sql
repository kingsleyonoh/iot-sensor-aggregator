-- Migration 004: alert_rules table (PRD Section 4.4)
-- Configurable anomaly detection rules per tenant.
-- device_id is nullable: NULL means the rule applies globally
-- to all devices for that tenant + metric combination.

CREATE TABLE alert_rules (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id         UUID NOT NULL REFERENCES tenants(id),
    device_id         UUID REFERENCES devices(id),
    metric            TEXT NOT NULL,
    condition_type    TEXT NOT NULL,
    threshold_value   DOUBLE PRECISION NOT NULL,
    window_minutes    INTEGER DEFAULT 60,
    cooldown_minutes  INTEGER DEFAULT 15,
    severity          TEXT NOT NULL DEFAULT 'warning',
    enabled           BOOLEAN DEFAULT TRUE,
    created_at        TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_alert_rules_tenant_id
    ON alert_rules (tenant_id);

CREATE INDEX idx_alert_rules_tenant_device_metric
    ON alert_rules (tenant_id, device_id, metric);
