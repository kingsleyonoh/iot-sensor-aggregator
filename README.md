# IoT Sensor Data Aggregator -- High-performance sensor ingestion, anomaly detection, and alerting in Rust

Built by [Kingsley Onoh](https://kingsleyonoh.com) -- Systems Architect

## The Problem

Monitoring a fleet of IoT sensors -- solar panels, temperature probes, power meters -- means building the same pipeline every time: ingest readings, store them in a time-series database, compute rolling aggregates, detect anomalies, and fire alerts. Most teams glue together Python scripts, cron jobs, and InfluxDB, then spend months debugging message loss under load. This service replaces that entire stack with a single Rust binary that sustains 5,000+ readings per second, batches inserts into TimescaleDB, runs threshold and statistical deviation checks on every reading, and routes alerts to downstream notification and workflow systems -- all with sub-second detection latency.

## Architecture

```mermaid
%%{init: {'theme':'base','themeVariables':{'primaryColor':'#3B82F6','primaryTextColor':'#F0F0F5','primaryBorderColor':'#3B82F6','lineColor':'#3B82F6','secondaryColor':'#141418','tertiaryColor':'#0D0D0F','background':'#0D0D0F','mainBkg':'#141418','nodeBorder':'#3B82F6','clusterBkg':'#0D0D0F','clusterBorder':'#33333F','titleColor':'#F0F0F5','edgeLabelBackground':'#141418'}}}%%
graph TB
    Devices["IoT Devices"] -->|publish readings| NATS["NATS 2.x"]

    subgraph Aggregator["IoT Sensor Aggregator (Rust)"]
        Consumer["NATS Consumer"] --> BatchBuffer["Batch Buffer"]
        Consumer --> Anomaly["Anomaly Detector"]
        BatchBuffer -->|batch INSERT via UNNEST| TSWrite["Write Path"]
        Anomaly -->|rule evaluation| AlertStore["Alert Persistence"]
        API["Axum REST API"] --> TSRead["Read Path"]
        Metrics["/metrics Prometheus"]
    end

    NATS --> Consumer
    TSWrite --> TimescaleDB["TimescaleDB"]
    TSRead --> TimescaleDB
    AlertStore --> TimescaleDB
    Anomaly -->|fire-and-forget| Hub["Notification Hub"]
    Anomaly -->|HMAC-signed webhook| WE["Workflow Engine"]
```

## Key Decisions

- **Rust over Python/Go for the ingestion hot path.** The NATS consumer processes every message without allocation pressure. At 5,000 readings/second, garbage collection pauses in Go or Python's GIL would introduce latency spikes that compound with batch flush timing. Rust's zero-cost async (Tokio) keeps the consumer and HTTP server on the same runtime without contention.

- **TimescaleDB over InfluxDB for time-series storage.** InfluxDB would mean learning a proprietary query language (Flux/InfluxQL) and losing JOIN capability for alert rule lookups. TimescaleDB gives us continuous aggregates (automatic 1-minute and 1-hour rollups), retention policies, and standard SQL -- all on PostgreSQL 16, which the rest of the stack already speaks.

- **NATS over Kafka for messaging.** Kafka's partition model and ZooKeeper dependency are overkill for a single-node deployment. NATS gives sub-millisecond pub/sub, automatic reconnection with backoff, and a 5MB Docker image. JetStream is available if persistence is needed later, but the current design inserts before acknowledging -- message loss means the batch failed, not that NATS dropped it.

- **Batch INSERT with UNNEST arrays instead of per-row inserts.** One round-trip to TimescaleDB per batch of 100 readings instead of 100 round-trips. The `BatchBuffer` accumulates readings behind a `tokio::sync::Mutex`, flushes on size threshold (100) or time threshold (500ms), and swaps the buffer before releasing the lock so the insert runs without holding it.

- **DashMap + argon2 for API key resolution instead of JWT.** API keys are simpler for machine-to-machine IoT traffic -- no token refresh, no expiry management. The `TenantResolver` caches resolved keys in a `DashMap` with 5-minute per-entry TTL. argon2 verification only runs on cache miss, so the hot path is an O(1) hash map lookup.

## Setup

### Prerequisites

- Rust (stable, 2024 edition)
- Docker and Docker Compose
- sqlx-cli (`cargo install sqlx-cli --no-default-features --features postgres`)

### Installation

```bash
git clone https://github.com/kingsleyonoh/iot-sensor-aggregator.git
cd iot-sensor-aggregator
```

### Environment

```bash
cp .env.example .env
```

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `DATABASE_URL` | Yes | -- | TimescaleDB connection string |
| `NATS_URL` | Yes | -- | NATS server address |
| `HOST` | No | `0.0.0.0` | HTTP server bind address |
| `PORT` | No | `3000` | HTTP server port |
| `RUST_LOG` | No | `info` | Tracing filter level |
| `RUST_LOG_FORMAT` | No | `pretty` | Set to `json` for structured logs in production |
| `SELF_REGISTRATION_ENABLED` | No | `true` | Allow public tenant registration |
| `BATCH_SIZE` | No | `100` | Readings per batch before flush |
| `BATCH_FLUSH_MS` | No | `500` | Max milliseconds before time-based flush |
| `DATABASE_MAX_CONNECTIONS` | No | `20` | Connection pool size |
| `ALERT_COOLDOWN_MINUTES` | No | `15` | Minimum time between duplicate alerts |
| `DEVIATION_MIN_SAMPLES` | No | `5` | Minimum samples for deviation detection |
| `RAW_RETENTION_DAYS` | No | `30` | Days to keep raw readings (aggregates kept indefinitely) |
| `NATS_SUBJECT` | No | `sensors.>` | NATS subscription pattern |
| `NATS_TOKEN` | No | -- | NATS auth token (optional) |
| `NOTIFICATION_HUB_ENABLED` | No | `false` | Enable alert delivery to Notification Hub |
| `NOTIFICATION_HUB_URL` | No | `http://localhost:3001` | Notification Hub base URL |
| `NOTIFICATION_HUB_API_KEY` | No | -- | API key for Notification Hub |
| `WORKFLOW_ENGINE_ENABLED` | No | `false` | Enable alert escalation via Workflow Engine |
| `WORKFLOW_ENGINE_URL` | No | `http://localhost:8000` | Workflow Engine base URL |
| `WORKFLOW_ENGINE_WEBHOOK_PATH` | No | -- | Webhook path on the Workflow Engine |
| `WORKFLOW_ENGINE_WEBHOOK_SECRET` | No | -- | HMAC-SHA256 signing secret for webhooks |

### Run

```bash
# Start NATS and TimescaleDB
docker compose up -d

# Run database migrations
sqlx migrate run

# Seed a default tenant (prints API key)
cargo run --bin setup

# Start the service
cargo run
```

## How It Works

```
1. Device publishes JSON to NATS subject "sensors.{tenant}.{type}.{device_id}"
2. Consumer deserializes, validates (finite value, non-empty metric/unit), resolves tenant
3. Unknown devices are auto-registered with type "unknown"
4. Reading is pushed into the BatchBuffer
5. Buffer flushes on size (100) or time (500ms) -- single INSERT with UNNEST arrays
6. After insert, batch is passed to the Anomaly Detector
7. Detector fetches matching alert rules, evaluates:
   - above_threshold / below_threshold: direct value comparison
   - deviation_from_mean: rolling stats from 1-minute aggregate, fires if > N stddevs
8. Cooldown check prevents duplicate alerts within configured window
9. Alert is persisted, published to NATS, and optionally forwarded to:
   - Notification Hub (email, Telegram) -- fire-and-forget
   - Workflow Engine (escalation DAGs) -- HMAC-signed webhook
```

## Usage

All protected endpoints require the `X-API-Key` header. The examples below use `localhost:3000` (the default dev port).

### Register a Tenant

```bash
curl -X POST http://localhost:3000/api/tenants/register \
  -H "Content-Type: application/json" \
  -d '{"name": "Solar Farm Alpha"}'
```

```json
{"id": "550e8400-...", "name": "Solar Farm Alpha", "apiKey": "iot_sk_a1b2c3d4..."}
```

Save the `apiKey` -- it is only returned once.

### Create a Device

```bash
curl -X POST http://localhost:3000/api/devices \
  -H "X-API-Key: iot_sk_a1b2c3d4..." \
  -H "Content-Type: application/json" \
  -d '{"name": "Panel A", "device_type": "solar_panel", "location": "Roof Section 3"}'
```

### Create an Alert Rule

```bash
curl -X POST http://localhost:3000/api/alert-rules \
  -H "X-API-Key: iot_sk_a1b2c3d4..." \
  -H "Content-Type: application/json" \
  -d '{
    "metric": "voltage",
    "condition_type": "above_threshold",
    "threshold_value": 38.0,
    "severity": "critical",
    "cooldown_minutes": 15
  }'
```

### Query Readings (Auto-Resolution)

The API automatically selects the right data source based on your time range: raw readings for ranges under 1 hour, 1-minute aggregates for 1-24 hours, and 1-hour aggregates beyond that.

```bash
curl "http://localhost:3000/api/readings?device_id=DEVICE_UUID&start=2026-04-14T00:00:00Z&end=2026-04-14T12:00:00Z" \
  -H "X-API-Key: iot_sk_a1b2c3d4..."
```

### Manage Alerts

```bash
# List open alerts
curl "http://localhost:3000/api/alerts?status=open" \
  -H "X-API-Key: iot_sk_a1b2c3d4..."

# Acknowledge an alert
curl -X PUT http://localhost:3000/api/alerts/ALERT_UUID/acknowledge \
  -H "X-API-Key: iot_sk_a1b2c3d4..."

# Resolve an alert
curl -X PUT http://localhost:3000/api/alerts/ALERT_UUID/resolve \
  -H "X-API-Key: iot_sk_a1b2c3d4..."
```

### Generate Test Data

The built-in simulator publishes synthetic solar panel data with periodic anomaly injection:

```bash
cargo run --bin simulator -- \
  --devices 5 \
  --frequency-ms 1000 \
  --tenant-api-key iot_sk_a1b2c3d4...
```

### API Reference

| Method | Path | Auth | Description |
|--------|------|------|-------------|
| POST | `/api/tenants/register` | None | Register tenant, receive API key |
| GET | `/api/tenants/me` | API Key | Current tenant profile |
| GET | `/api/devices` | API Key | List devices (cursor paginated) |
| POST | `/api/devices` | API Key | Create device |
| GET | `/api/devices/:id` | API Key | Device detail + latest readings per metric |
| PUT | `/api/devices/:id` | API Key | Update device |
| DELETE | `/api/devices/:id` | API Key | Soft-disable device |
| GET | `/api/readings` | API Key | Query readings with auto-resolution |
| GET | `/api/aggregates` | API Key | Query 1m/1h aggregate buckets |
| GET | `/api/alerts` | API Key | Alert history with filters |
| PUT | `/api/alerts/:id/acknowledge` | API Key | Acknowledge an open alert |
| PUT | `/api/alerts/:id/resolve` | API Key | Resolve an open/acknowledged alert |
| POST | `/api/alert-rules` | API Key | Create anomaly detection rule |
| PUT | `/api/alert-rules/:id` | API Key | Update rule |
| GET | `/api/alert-rules` | API Key | List rules |
| DELETE | `/api/alert-rules/:id` | API Key | Delete rule |
| GET | `/api/health` | None | Health check (200 healthy, 503 degraded) |
| GET | `/metrics` | None | Prometheus metrics |

## Tests

```bash
cargo test
```

Integration tests run against real TimescaleDB and NATS via testcontainers -- no mocks for infrastructure the service owns. The test suite covers tenant isolation, anomaly detection with cooldowns, batch insert retry logic, and full API request/response cycles with authentication.

```bash
cargo clippy -- -D warnings    # Lint
```

## AI Integration

This project includes machine-readable context for AI tools:

| File | What it does |
|------|-------------|
| [`llms.txt`](llms.txt) | Project summary for LLMs ([llmstxt.org](https://llmstxt.org)) |
| [`AGENTS.md`](AGENTS.md) | Full codebase instructions for AI coding agents |
| [`openapi.yaml`](openapi.yaml) | OpenAPI 3.1 API specification |
| [`mcp.json`](mcp.json) | MCP server definition for AI IDEs |

### Cursor / Other AI IDEs
Point your AI agent at `AGENTS.md` for full codebase context.

## Deployment

This project runs on a DigitalOcean VPS behind Traefik with automatic image pulls via Watchtower.

### Production Stack

| Component | Role |
|-----------|------|
| `iot-sensor-aggregator` | Rust service (512MB, 1 CPU) -- ingestion, API, anomaly detection |
| `nats` | NATS 2.x Alpine (256MB) -- message broker |
| `timescaledb` | TimescaleDB on PostgreSQL 16 (1GB) -- time-series storage |
| Traefik | TLS termination and routing (configured for `iot.kingsleyonoh.com`) |

### Self-Host

```bash
# Pull the image
docker pull ghcr.io/kingsleyonoh/iot-sensor-aggregator:latest

# Or use the compose file
docker compose -f docker-compose.prod.yml up -d
```

Set the environment variables listed in **Setup > Environment** before starting.

---

Full case study, architectural breakdown, and engineering deep-dive at [kingsleyonoh.com/projects/sensor-telemetry-engine](https://www.kingsleyonoh.com/projects/sensor-telemetry-engine)
