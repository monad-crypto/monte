# Multi-stage build for the local Docker Compose live sandbox
# (public market-data recorders + LiveViewer).
FROM rust:1.95-bookworm AS builder

WORKDIR /workspace

# Copy workspace manifests and crates.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates ./crates

RUN cargo build --release --locked \
    -p algo-mm-market-data-recorder \
        --bin coinbase_recorder \
        --bin binance_recorder \
        --bin hyperliquid_recorder \
        --bin kuru2_recorder \
    -p algo-mm-live-viewer --bin live_viewer

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /workspace/target/release/coinbase_recorder /usr/local/bin/coinbase_recorder
COPY --from=builder /workspace/target/release/binance_recorder /usr/local/bin/binance_recorder
COPY --from=builder /workspace/target/release/hyperliquid_recorder /usr/local/bin/hyperliquid_recorder
COPY --from=builder /workspace/target/release/kuru2_recorder /usr/local/bin/kuru2_recorder
COPY --from=builder /workspace/target/release/live_viewer /usr/local/bin/live_viewer

RUN mkdir -p /data/market_data
WORKDIR /data
