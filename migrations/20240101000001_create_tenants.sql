-- Migration 001: tenants table (PRD Section 4.1)
-- Multi-tenant isolation: each tenant has a unique API key hash.
-- API keys are hashed with argon2 before storage.

CREATE TABLE tenants (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT NOT NULL,
    api_key_hash TEXT NOT NULL,
    is_active   BOOLEAN DEFAULT TRUE,
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_tenants_api_key_hash ON tenants (api_key_hash);
