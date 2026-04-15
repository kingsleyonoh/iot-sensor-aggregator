# IoT Sensor Data Aggregator — Codebase Context

> Last updated: 2026-04-14
> Template synced: 2026-04-14

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Language | Rust (stable, 2024 edition) |
| Async Runtime | Tokio |
| Messaging | NATS 2.x (async-nats client) |
| Database | TimescaleDB 2.x (PostgreSQL 16 extension) |
| HTTP Framework | Axum 0.8+ |
| DB Driver | sqlx 0.8+ (async, compile-time query checking) |
| Serialization | serde + serde_json |
| Hashing | argon2 |
| Testing | cargo test + testcontainers-rs |
| Containerization | Docker + Docker Compose |
| Hosting | Docker on DigitalOcean VPS behind Traefik |

## Project Structure

```
iot-sensor-aggregator/
├── src/
│   ├── main.rs                  # Tokio runtime, NATS + Axum startup
│   ├── config.rs                # Env config via dotenvy
│   ├── lib/
│   │   ├── mod.rs
│   │   ├── errors.rs            # AppError enum
│   │   ├── tenant.rs            # TenantResolver (cached lookup)
│   │   ├── notifications.rs     # NotificationEmitter (Hub HTTP client)
│   │   └── workflows.rs         # WorkflowTrigger (WE webhook client)
│   ├── consumer/
│   │   ├── mod.rs
│   │   ├── nats.rs              # NATS subscription + deserialization
│   │   └── batch.rs             # BatchBuffer (size + time flush)
│   ├── anomaly/
│   │   ├── mod.rs
│   │   ├── detector.rs          # Rule evaluation engine
│   │   └── rules.rs             # Rule types + condition matching
│   ├── api/
│   │   ├── mod.rs               # Router assembly
│   │   ├── middleware.rs        # API key auth + rate limiting
│   │   ├── tenants.rs           # POST /register, GET /me
│   │   ├── devices.rs           # CRUD
│   │   ├── readings.rs          # Query with auto-resolution
│   │   ├── aggregates.rs        # Aggregate queries
│   │   ├── alerts.rs            # Alert history + acknowledge/resolve
│   │   ├── alert_rules.rs       # Alert rule CRUD
│   │   ├── health.rs            # /health + /metrics
│   │   └── pagination.rs        # Cursor encode/decode
│   └── db/
│       ├── mod.rs
│       ├── pool.rs              # sqlx PgPool setup
│       └── queries/             # .sql files for compile-time queries
├── src/bin/
│   ├── setup.rs                 # First-run seed script
│   └── simulator.rs             # Synthetic data generator CLI
├── migrations/                  # 001-007 SQL migrations
├── tests/
│   ├── common/mod.rs            # Test helpers, testcontainers
│   ├── consumer_test.rs
│   ├── anomaly_test.rs
│   ├── api_test.rs
│   └── tenant_test.rs
├── docker-compose.yml           # Dev: NATS + TimescaleDB
├── docker-compose.prod.yml      # Production with Traefik
├── Dockerfile
├── Cargo.toml
└── .env.example
```

## Key Modules

| Module | Purpose | Key Files |
|--------|---------|-----------|
| NATS Consumer | Ingests sensor readings from NATS, validates, batches into TimescaleDB | `src/consumer/` |
| Batch Buffer | Accumulates readings and flushes as single batch INSERT | `src/consumer/batch.rs` |
| Anomaly Detector | Evaluates readings against alert rules, fires alerts | `src/anomaly/` |
| Query API | HTTP endpoints for readings, devices, alerts, aggregates | `src/api/` |
| Shared Utilities | TenantResolver, NotificationEmitter, WorkflowTrigger | `src/lib/` |
| Database Layer | Connection pool, compile-time checked SQL queries | `src/db/` |
| Data Simulator | CLI tool generating synthetic sensor data for testing | `src/bin/simulator.rs` |

## Database Schema

| Table | Purpose | Key Fields |
|-------|---------|-----------|
| tenants | Multi-tenant isolation | id (UUID), name, api_key_hash (argon2), is_active |
| devices | Sensor device registry per tenant | id (UUID), tenant_id FK, name, device_type, location, metadata JSONB |
| readings | Time-series sensor data (hypertable) | time, tenant_id, device_id, metric, value, unit, quality |
| alert_rules | Configurable anomaly detection rules | id (UUID), tenant_id FK, device_id FK (nullable=global), condition_type, threshold_value |
| alerts | Fired anomaly alerts with status tracking | id (UUID), tenant_id FK, rule_id FK, severity, status (open/acknowledged/resolved) |
| readings_1m | 1-minute continuous aggregate | bucket, tenant_id, device_id, metric, avg/min/max/count |
| readings_1h | 1-hour continuous aggregate | bucket, tenant_id, device_id, metric, avg/min/max/count |

## External Integrations

| Service | Purpose | Auth Method |
|---------|---------|------------|
| NATS 2.x | Sensor data ingestion + alert event pub/sub | Optional NATS_TOKEN |
| TimescaleDB 2.x | Time-series storage + continuous aggregates | PostgreSQL user/pass via DATABASE_URL |
| Notification Hub | Alert delivery (email, Telegram) | X-API-Key header |
| Workflow Engine | Alert escalation workflows | HMAC-SHA256 webhook signature |
| BetterStack | Uptime monitoring via /api/health | N/A (polled externally) |

## Ecosystem Connections

| System | Direction | Method | Env Vars |
|--------|-----------|--------|----------|
| Event-Driven Notification Hub | This -> Hub | REST POST /api/events | NOTIFICATION_HUB_URL, NOTIFICATION_HUB_API_KEY |
| Workflow Automation Engine | This -> WE | HTTP POST /webhooks/{path} | WORKFLOW_ENGINE_URL, WORKFLOW_ENGINE_WEBHOOK_PATH, WORKFLOW_ENGINE_WEBHOOK_SECRET |

## Tenant Model

- Isolation strategy: API key in `X-API-Key` header -> TenantResolver -> `tenant_id` in Axum extensions
- `tenants` table: UUID PK, argon2-hashed API key, is_active flag
- Middleware location: `src/api/middleware.rs`
- Every query includes `WHERE tenant_id = :current_tenant`

## Environment Variables

| Variable | Purpose | Source |
|----------|---------|--------|
| DATABASE_URL | TimescaleDB connection string | .env |
| NATS_URL | NATS server address | .env |
| HOST / PORT | HTTP server bind address | .env |
| RUST_LOG | Tracing filter level | .env |
| BATCH_SIZE / BATCH_FLUSH_MS | Consumer batching config | .env |
| NOTIFICATION_HUB_ENABLED | Feature flag for Hub integration | .env |
| NOTIFICATION_HUB_URL / NOTIFICATION_HUB_API_KEY | Hub connection | .env |
| WORKFLOW_ENGINE_ENABLED | Feature flag for WE integration | .env |
| WORKFLOW_ENGINE_URL / WORKFLOW_ENGINE_WEBHOOK_PATH / WORKFLOW_ENGINE_WEBHOOK_SECRET | WE connection | .env |
| SELF_REGISTRATION_ENABLED | Allow public tenant registration | .env |

## Commands

| Action | Command |
|--------|---------|
| Dev server | `cargo run` |
| Run tests | `cargo test` |
| Lint/check | `cargo clippy -- -D warnings` |
| Build | `cargo build --release` |
| Migrate DB | `sqlx migrate run` |
| E2E tests | `cargo test --test e2e` |
| Start infra | `docker compose up -d` |
| Run simulator | `cargo run --bin simulator -- --devices 5 --frequency-ms 1000 --tenant-api-key KEY` |
| Seed tenant | `cargo run --bin setup` |

## Key Patterns & Conventions

- File naming: `snake_case.rs` (Rust convention)
- Module structure: Each domain (`consumer/`, `anomaly/`, `api/`, `db/`, `lib/`) has `mod.rs` + sub-modules
- Import conventions: std -> external crates -> local modules, blank line between groups
- Error handling: `AppError` enum -> Axum `IntoResponse`, consistent JSON error format
- Tenant isolation: Every query filtered by `tenant_id` from auth middleware
- Shared state: `Arc<T>` for shared utilities created at startup, injected via Axum State
- Async patterns: Tokio runtime, `tokio::sync::Mutex` for mutable state, `tokio::spawn` for fire-and-forget

## Gotchas & Lessons Learned

> Discovered during implementation. Added automatically by `/implement-next` Step 9.3.
> These prevent the same mistakes from being repeated across sessions.

| Date | Area | Gotcha | Discovered In |
|------|------|--------|---------------|
| 2026-04-05 | PostgreSQL | Local port 5432 may conflict with system PostgreSQL. Map Docker PostgreSQL to alternate port (e.g. 5440) via docker-compose.override.yml and update DATABASE_URL accordingly. | Swarm Intelligence Gateway |

## Shared Foundation (MUST READ before any implementation)

> These files define the project's shared patterns, configuration, and utilities.
> The AI MUST read these **in full** before writing ANY new code. Never recreate what exists here.

| Category | File(s) | What it establishes |
|----------|---------|-------------------|
| Error handling | `src/lib/errors.rs` | AppError enum, consistent JSON error responses |
| Tenant resolution | `src/lib/tenant.rs` | Cached tenant lookup, API key -> tenant_id |
| DB connection | `src/db/pool.rs` | sqlx PgPool setup with health check |
| Config | `src/config.rs` | All env vars loaded into typed struct |
| Auth middleware | `src/api/middleware.rs` | API key extraction, tenant injection into requests |
| Notification client | `src/lib/notifications.rs` | Fire-and-forget HTTP client for Hub |
| Workflow client | `src/lib/workflows.rs` | HMAC-signed webhook client for WE |

## Deep References

> For detailed implementation patterns, read the source directly. Keeps this file lean.

| Topic | Where to look |
|-------|--------------|
| NATS consumer | `src/consumer/` |
| Batch insert logic | `src/consumer/batch.rs` |
| Anomaly detection | `src/anomaly/` |
| API endpoints | `src/api/` |
| Database queries | `src/db/queries/` |
| Migrations | `migrations/` |
| Test patterns | `tests/` |
| CLI tools | `src/bin/` |
