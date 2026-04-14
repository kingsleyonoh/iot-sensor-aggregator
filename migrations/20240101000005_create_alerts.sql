-- Migration 005: alerts table (PRD Section 4.5)
-- Stores fired anomaly alerts with severity and status tracking.
-- Supports acknowledge/resolve lifecycle: open -> acknowledged -> resolved.

CREATE TABLE alerts (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    rule_id         UUID NOT NULL REFERENCES alert_rules(id),
    device_id       UUID NOT NULL REFERENCES devices(id),
    metric          TEXT NOT NULL,
    value           DOUBLE PRECISION NOT NULL,
    threshold       DOUBLE PRECISION NOT NULL,
    baseline_mean   DOUBLE PRECISION,
    baseline_stddev DOUBLE PRECISION,
    severity        TEXT NOT NULL DEFAULT 'warning',
    status          TEXT NOT NULL DEFAULT 'open',
    acknowledged_at TIMESTAMPTZ,
    resolved_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_alerts_tenant_device_created
    ON alerts (tenant_id, device_id, created_at DESC);

CREATE INDEX idx_alerts_tenant_status
    ON alerts (tenant_id, status);

CREATE INDEX idx_alerts_rule_device_created
    ON alerts (rule_id, device_id, created_at DESC);
