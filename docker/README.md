# Local Docker Sandbox (Optional / Testing Only)

> **Not for production:** Production deployments run native Rust binaries directly on Linux hosts under `systemd` (with CPU pinning, segment spool ingestion, Postgres catalog indexing, and object-store uploads). See [Deployment](../docs/operations/deployment.md) and the [Quickstart](../docs/quickstart.md) for the standard production setup.

This directory provides an optional, self-contained Docker Compose sandbox for trying out live multi-venue market-data recording and **LiveViewer** on a laptop with no cloud server, Postgres database, or API keys.

## What It Runs

- **`nats`** — Local Core NATS bus (`127.0.0.1:4222`, monitoring on `127.0.0.1:8222`)
- **`coinbase-recorder`** — `COINBASE.MONUSD`
- **`hyperliquid-recorder`** — `HYPERLIQUID.MONUSDCP`
- **`kraken-recorder`** — `KRAKEN.MONUSD`
- **`kuru2-recorder`** — `KURU2.MONUSDC` (Monad on-chain CLOB; uses `ALLOW_EMPTY_BOOK_START=true` for immediate local startup)
- **`lighter-recorder`** — `LIGHTER.MONUSDCP`
- **`live-viewer`** — Real-time browser order-book ladders and ladder-aligned price charts at [http://127.0.0.1:8787](http://127.0.0.1:8787)

## Usage

From the repository root:

```sh
docker compose -f docker/docker-compose.yml up --build
```

Open [http://127.0.0.1:8787](http://127.0.0.1:8787) — it redirects directly to all five MON order-book ladders (with the empty Strategies panel collapsed; click **Chart** on any ladder or **Both** to expand price charts).

- **Recorded segments:** Finalized 15-minute Avro segments are written to `./.docker-data/market_data` (gitignored) and can be replayed locally with `MARKET_DATA_ROOT=./.docker-data/market_data`.
- **Customize instruments:** Edit the JSON files in `docker/instruments/`.
- **Custom Monad RPC:** Set `RPC_URL` and `RPC_WEBSOCKET_URL` in your environment before running `docker compose` (defaults to `https://rpc.monad.xyz` and `wss://rpc.monad.xyz`).
- **Stop:** Press `Ctrl-C`, then run `docker compose -f docker/docker-compose.yml down`.
