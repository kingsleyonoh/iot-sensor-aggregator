-- Migration 006: continuous aggregates (PRD Section 4.6)
-- 1-minute and 1-hour materialized views over the readings hypertable.
-- TimescaleDB automatically maintains these as new data arrives.

CREATE MATERIALIZED VIEW readings_1m
    WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute', time) AS bucket,
    tenant_id,
    device_id,
    metric,
    avg(value)   AS avg_value,
    min(value)   AS min_value,
    max(value)   AS max_value,
    count(*)     AS sample_count
FROM readings
GROUP BY bucket, tenant_id, device_id, metric
WITH NO DATA;

CREATE MATERIALIZED VIEW readings_1h
    WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 hour', time) AS bucket,
    tenant_id,
    device_id,
    metric,
    avg(value)   AS avg_value,
    min(value)   AS min_value,
    max(value)   AS max_value,
    count(*)     AS sample_count
FROM readings
GROUP BY bucket, tenant_id, device_id, metric
WITH NO DATA;

SELECT add_continuous_aggregate_policy('readings_1m',
    start_offset  => INTERVAL '3 minutes',
    end_offset    => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute');

SELECT add_continuous_aggregate_policy('readings_1h',
    start_offset  => INTERVAL '3 hours',
    end_offset    => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');
