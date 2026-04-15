-- Migration 009: Add api_key_prefix for efficient tenant lookup.
--
-- Previously, TenantResolver loaded ALL active tenants on cache miss
-- and iterated argon2 checks. This O(N) scan is a DoS vector.
-- Now, the first 8 chars after "iot_sk_" are stored as a plaintext
-- prefix. On cache miss, lookup by prefix first (returns 0-1 rows),
-- then verify argon2 on just that one row.

ALTER TABLE tenants ADD COLUMN api_key_prefix TEXT;

-- Index for fast prefix lookups
CREATE INDEX idx_tenants_api_key_prefix ON tenants (api_key_prefix) WHERE api_key_prefix IS NOT NULL;
