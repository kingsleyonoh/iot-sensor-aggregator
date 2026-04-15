# ── Build stage ──────────────────────────────────
FROM rust:latest AS builder
WORKDIR /app

# Install sqlx-cli for migrations
RUN cargo install sqlx-cli --no-default-features --features postgres

# Cache dependencies by building with empty sources
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src/bin \
    && echo "fn main() {}" > src/main.rs \
    && echo "" > src/lib.rs \
    && echo "fn main() {}" > src/bin/simulator.rs \
    && echo "fn main() {}" > src/bin/setup.rs \
    && cargo build --release \
    && rm -rf src

# Copy source and .sqlx for offline compile-time checks (if present)
COPY src ./src
COPY migrations ./migrations
COPY .sqlx ./.sqlx

# Build all binaries
ENV SQLX_OFFLINE=true
RUN cargo build --release

# ── Runtime stage ────────────────────────────────
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y ca-certificates libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /app/target/release/iot-sensor-aggregator .
COPY --from=builder /app/target/release/simulator .
COPY --from=builder /app/target/release/setup .
COPY --from=builder /app/migrations ./migrations
COPY --from=builder /app/.env.example .env.example
COPY --from=builder /usr/local/cargo/bin/sqlx /usr/local/bin/sqlx

RUN useradd -m -r appuser
USER appuser

EXPOSE 3000

# Run migrations then start the service
CMD ["sh", "-c", "sqlx migrate run && ./iot-sensor-aggregator"]
