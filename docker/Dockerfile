# =====================================================
# FenicDB Production Dockerfile
# High-Performance Multi-Core with Periodic Snapshots
# =====================================================
FROM rustlang/rust:nightly-bookworm AS builder

WORKDIR /app

# Install dependencies
RUN apt-get update && apt-get install -y cmake clang pkg-config libssl-dev libclang-dev liburing-dev

# Copy source
COPY Cargo.toml Cargo.lock* ./
COPY .cargo .cargo
COPY src ./src

# Build release
RUN cargo build --release

# Runtime stage
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y procps && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Create data directory for snapshots
RUN mkdir -p /data

# Copy binaries
COPY --from=builder /app/target/release/fenicdb .

# Environment variables for optimal Docker performance
ENV FENICDB_THREADS=4 \
    FENICDB_PORT=6379 \
    FENICDB_BIND=0.0.0.0 \
    FENICDB_AOF_SYNC=no \
    FENICDB_SNAPSHOT=true \
    FENICDB_SNAPSHOT_INTERVAL=30 \
    FENICDB_DATA_DIR=/data

# Expose Redis port
EXPOSE 6379

# Volume for persistence (snapshots saved here every 30 seconds)
VOLUME ["/data"]

# Run FenicDB
CMD ["./fenicdb"]
