-- Migration 002: devices table (PRD Section 4.2)
-- Sensor device registry, scoped per tenant.
-- Supports soft-disable via `enabled` flag.

CREATE TABLE devices (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id   UUID NOT NULL REFERENCES tenants(id),
    name        TEXT NOT NULL,
    device_type TEXT NOT NULL,
    location    TEXT,
    metadata    JSONB DEFAULT '{}',
    enabled     BOOLEAN DEFAULT TRUE,
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_devices_tenant_id ON devices (tenant_id);
CREATE INDEX idx_devices_tenant_id_device_type ON devices (tenant_id, device_type);
