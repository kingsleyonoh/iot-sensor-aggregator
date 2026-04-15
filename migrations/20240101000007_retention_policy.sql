-- Migration 007: retention policy (PRD Section 4.7)
-- Automatically drop raw readings older than 30 days.
-- Continuous aggregates (readings_1m, readings_1h) are kept indefinitely.

SELECT add_retention_policy('readings', INTERVAL '30 days');
