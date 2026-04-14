-- Migration 003: readings hypertable (PRD Section 4.3)
-- Time-series sensor data stored as a TimescaleDB hypertable.
-- NO FK constraints on hypertable — PRD explicitly omits them
-- for performance at 5K inserts/sec.

CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

CREATE TABLE readings (
    time        TIMESTAMPTZ NOT NULL,
    tenant_id   UUID NOT NULL,
    device_id   UUID NOT NULL,
    metric      TEXT NOT NULL,
    value       DOUBLE PRECISION NOT NULL,
    unit        TEXT NOT NULL,
    quality     TEXT DEFAULT 'good'
);

SELECT create_hypertable('readings', 'time');

CREATE INDEX idx_readings_tenant_device_time
    ON readings (tenant_id, device_id, time DESC);

CREATE INDEX idx_readings_tenant_metric_time
    ON readings (tenant_id, metric, time DESC);
