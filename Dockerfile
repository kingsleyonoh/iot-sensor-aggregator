# ── Build stage ──────────────────────────────────
FROM rust:latest AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
# Cache dependencies by building with empty main
RUN mkdir src && echo "fn main() {}" > src/main.rs && cargo build --release && rm -rf src
COPY . .
RUN cargo build --release

# ── Runtime stage ────────────────────────────────
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates libssl-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/iot-sensor-aggregator .
COPY --from=builder /app/migrations ./migrations
COPY --from=builder /app/.env.example .env.example

# Install sqlx-cli for migrations
COPY --from=builder /usr/local/cargo/bin/sqlx /usr/local/bin/sqlx

EXPOSE 3000

# Run migrations then start the service
CMD ["sh", "-c", "sqlx migrate run && ./iot-sensor-aggregator"]
