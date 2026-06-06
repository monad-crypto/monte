# Live Market Data Capture Setup

This document summarizes what needs to be configured for exchanges whose
historical data is only available from live websocket capture in this repo.

Live-only exchanges:

- Binance
- Bybit
- Coinbase
- Hyperliquid
- OKX

Kuru and Perpl are not covered here because they have chain/RPC historical
backfill paths. For the exchanges above, missed runtime means missed data unless
another independent capture process was running.

## Capture Contract

Each live writer:

- Reads market selection from a JSON config file.
- Reads `MARKET_DATA_ROOT` for the root output directory. `DATA_DIR` is accepted
  only as a legacy fallback.
- Writes Avro OCF event files under `MARKET_DATA_ROOT/<exchange>/...`.
- Creates active files as `STARTNS.avro`.
- Starts the first file at the capture start timestamp.
- Rotates later files at UTC day boundaries.
- Finalizes closed files as `STARTNS_STOPNS.avro`, where `STOPNS` is the last
  event timestamp in the file.

The finalizer binary is not part of the normal capture path. A healthy writer
renames files itself whenever it rotates or exits cleanly. During an active
capture, the only expected `STARTNS.avro` files are the files currently open for
writing.

All timestamps are UTC epoch nanoseconds.

## Shared Environment

Set these for every capture process:

```sh
MARKET_DATA_ROOT=/Users/keone/market_data
AVRO_CODEC=zstandard
```

Optional shared controls:

```sh
RUN_SECONDS=60
CAPTURE_SECONDS=60
INITIAL_LOOKBACK_SECONDS=5
```

Notes:

- Omit `RUN_SECONDS` and `CAPTURE_SECONDS` for persistent captures.
- `RUN_SECONDS`/`CAPTURE_SECONDS` are useful for smoke tests.
- `AVRO_CODEC` defaults to `zstandard`. Supported values are `zstandard`,
  `zstd`, `deflate`, and `null`.
- Prefer exchange-specific config variables such as
  `BINANCE_MARKET_DATA_CONFIG` over the generic `MARKET_DATA_CONFIG` when more
  than one writer is supervised from the same environment.

## Exchange Configs

Checked-in canonical configs live under
[config](config/). Use these as the starting point for production captures.

| Exchange | Binary | Config env var | Checked-in config |
| --- | --- | --- | --- |
| Binance | `binance_market_data_writer` | `BINANCE_MARKET_DATA_CONFIG` | [config/binance-market-data.json](config/binance-market-data.json) |
| Bybit | `bybit_market_data_writer` | `BYBIT_MARKET_DATA_CONFIG` | [config/bybit-market-data.json](config/bybit-market-data.json) |
| Coinbase | `coinbase_market_data_writer` | `COINBASE_MARKET_DATA_CONFIG` | [config/coinbase-market-data.json](config/coinbase-market-data.json) |
| Hyperliquid | `hyperliquid_market_data_writer` | `HYPERLIQUID_MARKET_DATA_CONFIG` | [config/hyperliquid-market-data.json](config/hyperliquid-market-data.json) |
| OKX | `okx_market_data_writer` | `OKX_MARKET_DATA_CONFIG` | [config/okx-market-data.json](config/okx-market-data.json) |

### Binance

Config shape:

```json
{
  "markets": [
    { "category": "spot", "symbol": "BTCUSDT" },
    { "category": "perp", "symbol": "BTCUSDT" }
  ]
}
```

Supported categories:

- `spot`
- `usdm`, `usd-m`, `linear`, `perp`, `perps`, `perpetual`, `perpetuals`

Optional top-level config fields:

- `websocket_url`
- `spot_websocket_url`
- `usdm_websocket_url`
- `depth_levels`
- `depth_interval`

Env overrides:

- `BINANCE_WS_URL`
- `BINANCE_SPOT_WS_URL`
- `BINANCE_USDM_WS_URL`
- `BINANCE_PERP_WS_URL`
- `BINANCE_DEPTH_LEVELS`
- `BINANCE_DEPTH_INTERVAL`

Defaults:

- spot websocket: `wss://stream.binance.com:9443`
- USD-M websocket: `wss://fstream.binance.com/public`
- depth levels: `20`
- depth interval: `100ms`

Output:

```text
MARKET_DATA_ROOT/binance/<category>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

### Bybit

Config shape:

```json
{
  "markets": [
    { "category": "spot", "symbol": "MONUSDT" },
    { "category": "linear", "symbol": "MONUSDT" }
  ]
}
```

Supported categories:

- `spot`
- `linear`, `perp`, `perps`, `perpetual`, `perpetuals`

Optional top-level config fields:

- `websocket_url`
- `spot_websocket_url`
- `linear_websocket_url`
- `orderbook_depth`

Env overrides:

- `BYBIT_WS_URL`
- `BYBIT_SPOT_WS_URL`
- `BYBIT_LINEAR_WS_URL`
- `BYBIT_PERP_WS_URL`
- `BYBIT_ORDERBOOK_DEPTH`

Defaults:

- spot websocket: `wss://stream.bybit.com/v5/public/spot`
- linear websocket: `wss://stream.bybit.com/v5/public/linear`
- order book depth: `50`

Output:

```text
MARKET_DATA_ROOT/bybit/<category>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

### Coinbase

Config shape:

```json
{
  "markets": [
    { "product_id": "MON-USD", "symbol": "MONUSD" },
    { "product_id": "BTC-USD", "symbol": "BTCUSD" }
  ]
}
```

Optional top-level config field:

- `websocket_url`

Env override:

- `COINBASE_WS_URL`

Default websocket:

- `wss://advanced-trade-ws.coinbase.com`

The writer subscribes to:

- `level2`
- `market_trades`
- `heartbeats`

Output:

```text
MARKET_DATA_ROOT/coinbase/events/<product_id>/YYYY/MM/DD/START_STOP.avro
```

### Hyperliquid

Config shape:

```json
{
  "markets": [
    { "coin": "MON", "symbol": "MONUSDCP" },
    { "coin": "BTC", "symbol": "BTCUSDCP" }
  ]
}
```

Optional top-level config field:

- `websocket_url`

Env override:

- `HYPERLIQUID_WS_URL`

Default websocket:

- `wss://api.hyperliquid.xyz/ws`

The writer subscribes to:

- `l2Book`
- `bbo`
- `trades`

Output:

```text
MARKET_DATA_ROOT/hyperliquid/events/<coin>/YYYY/MM/DD/START_STOP.avro
```

### OKX

Config shape:

```json
{
  "markets": [
    { "category": "spot", "inst_id": "MON-USDT" },
    { "category": "swap", "inst_id": "MON-USDT-SWAP" }
  ]
}
```

Supported categories:

- `spot`
- `swap`, `linear`, `perp`, `perps`, `perpetual`, `perpetuals`

Optional top-level config field:

- `websocket_url`

Env override:

- `OKX_WS_URL`

Default websocket:

- `wss://ws.okx.com:8443/ws/v5/public`

Output:

```text
MARKET_DATA_ROOT/okx/<category>/events/<inst_id>/YYYY/MM/DD/START_STOP.avro
```

## Build And Smoke Test

Build the writer binaries:

```sh
cargo build -p algo-mm-historical-data --release \
  --bin binance_market_data_writer \
  --bin bybit_market_data_writer \
  --bin coinbase_market_data_writer \
  --bin hyperliquid_market_data_writer \
  --bin okx_market_data_writer
```

Smoke-test one exchange with a short capture:

```sh
MARKET_DATA_ROOT=/tmp/market_data-smoke \
AVRO_CODEC=null \
RUN_SECONDS=60 \
HYPERLIQUID_MARKET_DATA_CONFIG=crates/historical_data/config/hyperliquid-market-data.json \
cargo run -q -p algo-mm-historical-data --bin hyperliquid_market_data_writer
```

Then confirm files were written and finalized:

```sh
find /tmp/market_data-smoke/hyperliquid -name '*.avro' -type f -print
target/debug/finalize_market_data_files --dry-run --root /tmp/market_data-smoke/hyperliquid
```

The `--dry-run` finalizer command is only an audit step here. It should report
no required renames after a normal `RUN_SECONDS` smoke test, because the writer
should have finalized its own files before exiting.

## Supervision Checklist

For each live-only exchange:

1. Decide the exact markets to capture and update the exchange JSON config.
2. Build or deploy the corresponding writer binary.
3. Configure a persistent process with:
   - `MARKET_DATA_ROOT`
   - `AVRO_CODEC`
   - the exchange-specific config env var
   - any exchange-specific websocket/depth overrides
4. Send stdout/stderr to durable logs.
5. Use a restart policy, but monitor restarts as data-gap events.
6. Make sure only one writer owns a given exchange/category/market path.
7. Alert when no Avro file has grown recently for an expected live market.
8. Alert on active `STARTNS.avro` files that are older than the current UTC day
   unless a writer still has them open.

## Finalizer And Repair

New market data captures do not need a separate finalizer job. On normal
writer-controlled rotation or exit, including a `RUN_SECONDS` smoke test, the
writer closes and finalizes its active Avro files itself.

Use `finalize_market_data_files` only as a maintenance tool:

- to audit a capture tree with `--dry-run`
- to repair files left open by a crash, host restart, or external kill
- to migrate older live files whose start timestamp did not come from the first
  captured event

If a process is externally killed, crashes, or the host restarts, active files
can be left as `STARTNS.avro`. Repair closed files with:

```sh
target/debug/finalize_market_data_files --apply --root "$MARKET_DATA_ROOT/<exchange>"
```

If some writers are still running, build a skip list of open Avro files and pass
it to the finalizer:

```sh
lsof -Fn -c hyperliquid_market_data_writer \
  | awk '/^n.*\.avro$/ {print substr($0,2)}' \
  > /tmp/open-avro.txt

target/debug/finalize_market_data_files \
  --apply \
  --root "$MARKET_DATA_ROOT/hyperliquid" \
  --skip-open-list /tmp/open-avro.txt
```

For older live files whose filename start was rounded to a window boundary,
repair the start side from the first Avro row while preserving the stop side:

```sh
target/debug/finalize_market_data_files \
  --apply \
  --start-from-first-record \
  --root "$MARKET_DATA_ROOT/hyperliquid"
```

## Replay Readiness

Before relying on a live-only capture for research or replay:

- Verify every expected market has at least one finalized Avro file.
- Verify active `STARTNS.avro` files are either currently open or intentionally
  being captured.
- Optionally run the finalizer in `--dry-run` mode and confirm it reports no
  unexpected renames. This is an audit, not a required step for normal captures.
- Confirm the strategy/replay config uses the same canonical symbols as the
  exchange market-data config.
