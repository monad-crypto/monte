# Live Market Data Recording Setup

This page describes the implemented live recorders.
The venue sections list repository defaults and overrides.
They do not guarantee that a public endpoint remains available.

Live-only venues:

- Binance
- Bybit
- Coinbase
- HelloTrade
- Hyperliquid
- Lighter
- OKX

The on-chain venues (Crystal, KURU2, Perpl, and Drake) backfill from chain
RPC; their storage contracts are in [SPEC.md](SPEC.md). Kuru is retired and
no longer recorded, but its contract is documented there too, for the archived
segments that still replay. Databento backfills from its historical API.
See [Data backfill](../../docs/operations/data-backfill.md).
For live-only venues, stopped recording leaves a gap.
An independent recording can supply the missing data.

## Contents

- [Recording Contract](#recording-contract)
- [Shared Environment](#shared-environment)
- [Venue Configs](#venue-configs)
  - [Databento](#databento)
  - [Binance](#binance)
  - [Lighter](#lighter)
  - [Bybit](#bybit)
  - [Coinbase](#coinbase)
  - [HelloTrade](#hellotrade)
  - [Hyperliquid](#hyperliquid)
  - [Kraken](#kraken)
  - [OKX](#okx)
- [Build And Smoke Test](#build-and-smoke-test)
- [Supervision Checklist](#supervision-checklist)
- [Finalizer And Repair](#finalizer-and-repair)
- [Replay Readiness](#replay-readiness)

## Recording Contract

The rotating WebSocket recorders and Databento use this contract.
The on-chain venues use the shared
[on-chain recording engine](SPEC.md#on-chain-recording-engine) instead.

Each rotating writer:

- Reads market selection from a JSON config file.
- Reads `MARKET_DATA_ROOT` for the root output directory. `DATA_DIR` is accepted
  only as a legacy fallback.
- Writes Avro OCF event files under `MARKET_DATA_ROOT/<venue>/...`.
- Requires `MARKET_DATA_SEGMENT_SPOOL` and announces each finalized file to it
  (`none` records without registering).
- Takes an exclusive lock (`.writer.lock`) on `MARKET_DATA_ROOT/<venue>` at
  start, so a second recorder or backfill on the same tree fails. A recorder
  limited to one category (`BINANCE_CATEGORY`, `BYBIT_CATEGORY`,
  `OKX_CATEGORY`: `spot` or `perp`) takes the venue lock shared and
  `<venue>/<category>` exclusively, so the spot and perp processes run side by
  side but not beside a whole-venue writer or a second one of their category.
- Exits with an error when the venue closes its websocket, so the service
  manager restarts it. Production runs Binance, Bybit, and OKX as one unit per
  category: in one process, a connection that ended in one category was left
  unrecorded while the other kept the process alive.
- Queues Avro row appends onto bounded background writer threads before
  publishing to the live stream; rotation, shutdown, and clean exits wait for queued rows before
  finalizing files.
- Creates active files as `STARTNS.avro`.
- Starts the first CEX websocket file at the recording start timestamp.
- Rotates at even `SEGMENT_SECONDS` boundaries (default 900). For example,
  `SEGMENT_SECONDS=900` rotates at `:00`, `:15`, `:30`, and `:45`, so the first
  file after process start can be shorter than 15 minutes.
- Finalizes closed files as `STARTNS_STOPNS.avro`, where `STOPNS` is the
  window end, or for the last file of a run, the time the recorder stopped.
- Finalizes its open files on SIGINT or SIGTERM, at the time it stopped.
  systemd stops recorder units with SIGINT.
- Does not resume an earlier run's file after a restart mid-window: that file
  ends where the earlier run stopped and the new run's file starts where it
  began, so the gap shows in the names.
- At start, finalizes any `STARTNS.avro` an earlier run of the same market left
  open (a crash, a kill, a host restart), named for its last readable row. A
  half-written last block is dropped and the rows before it kept; a file with
  no readable rows is removed.

The finalizer binary is not part of the normal recording path. A healthy recorder
renames files itself whenever it rotates or stops, and on its next start it
finalizes files a crash left open. During an active
recording, the only expected `STARTNS.avro` files are the files currently open for
writing.

All timestamps are UTC epoch nanoseconds.

## Shared Environment

Export these values in the shell that starts the recording process:

```sh
export MARKET_DATA_ROOT=/data/market_data
export AVRO_CODEC=zstandard
export MARKET_DATA_SEGMENT_SPOOL=/data/algo-mm-segment-spool
```

Optional shared controls:

```sh
SEGMENT_SECONDS=900
RUN_SECONDS=60
INITIAL_LOOKBACK_SECONDS=5
MARKET_DATA_CONFIG_REFRESH_SECONDS=60
```

Notes:

- `SEGMENT_SECONDS` defaults to 900, the production setting, aligned to even
  15-minute UTC boundaries. Production services still set it explicitly.
- `MARKET_DATA_SEGMENT_SPOOL` is required; a recorder without it fails at
  start. Set it to `none` for a run that should not be registered, such as a
  smoke test.
- Omit `RUN_SECONDS` for persistent recordings.
- `RUN_SECONDS` is useful for smoke tests.
- Recorders with config-refresh support check the file mtime every 60 seconds and
  parse changed configs in a background task. Set
  `MARKET_DATA_CONFIG_REFRESH_SECONDS` or `CONFIG_REFRESH_SECONDS` to tune that
  check interval, or set it to `0` to disable refresh. Refresh adds newly
  configured markets to the running websocket subscription and opens matching
  recorders. Removing markets or changing websocket/depth settings still requires
  a restart.
- `AVRO_CODEC` defaults to `zstandard`. Every recorder accepts `zstandard`,
  `zstd`, `deflate`, and `null`.
- `AVRO_ZSTD_LEVEL` sets the zstandard level, 1 to 22; unset uses zstd's
  default, 3. Setting it with any other codec is a startup error. Level 19
  writes about 20% fewer bytes than the default on exchange order books, for
  roughly ten times the compression CPU (about 0.2 of a core across every
  recorder in the busiest window measured). Compression runs on each
  recorder's writer thread, so it never holds up the feed, and zstd reads
  back at the same speed whatever the level.
- Prefer venue-specific config variables such as
  `BINANCE_MARKET_DATA_CONFIG` over the generic `MARKET_DATA_CONFIG` when more
  than one recorder is supervised from the same environment.

## Venue Configs

Checked-in canonical configs live under
[config](config/). Use these as the starting point for production recordings.

| Venue | Binary | Config env var | Checked-in config |
| --- | --- | --- | --- |
| Binance | `binance_recorder` | `BINANCE_MARKET_DATA_CONFIG` | [config/binance-market-data.json](config/binance-market-data.json) |
| Bybit | `bybit_recorder` | `BYBIT_MARKET_DATA_CONFIG` | [config/bybit-market-data.json](config/bybit-market-data.json) |
| Coinbase | `coinbase_recorder` | `COINBASE_MARKET_DATA_CONFIG` | [config/coinbase-market-data.json](config/coinbase-market-data.json) |
| Databento | `databento_recorder` | `DATABENTO_MARKET_DATA_CONFIG` | [config/databento-market-data.json](config/databento-market-data.json) |
| Drake | `drake_recorder` | `DRAKE_MARKET_DATA_CONFIG` | [config/drake-market-data.json](config/drake-market-data.json) |
| HelloTrade | `hellotrade_recorder` | `HELLOTRADE_MARKET_DATA_CONFIG` | [config/hellotrade-market-data.json](config/hellotrade-market-data.json) |
| Hyperliquid | `hyperliquid_recorder` | `HYPERLIQUID_MARKET_DATA_CONFIG` | [config/hyperliquid-market-data.json](config/hyperliquid-market-data.json) |
| Kraken | `kraken_recorder` | `KRAKEN_MARKET_DATA_CONFIG` | [config/kraken-market-data.json](config/kraken-market-data.json) |
| Lighter | `lighter_recorder` | `LIGHTER_MARKET_DATA_CONFIG` | [config/lighter-market-data.json](config/lighter-market-data.json) |
| OKX | `okx_recorder` | `OKX_MARKET_DATA_CONFIG` | [config/okx-market-data.json](config/okx-market-data.json) |

### Databento

Databento support records US equity data from `EQUS.MINI`. Set
`DATABENTO_API_KEY` in the recorder environment, and use
`DATABENTO_MARKET_DATA_CONFIG` to point at the checked-in equities config. The recorder
subscribes to Databento `MBP-1` for top-of-book updates and `Trades` for public
trade prints.

Databento also supports timestamp-range historical backfill through the
`databento_backfill` binary in `algo-mm-market-data-backfill`. The backfill
recorder uses `WRITE_START_NS` and `WRITE_END_NS`, writes the same Avro event files
as live recording, and does not use block, RPC, or checkpoint settings.

Some Databento equity trade rows can report side `N`. The recorder stores that raw
unknown side in Avro. Live publish and historical replay infer a buy or sell side
from the current BBO, and then from the tick rule, so the shared trade signal
model can still emit signed trade signals.

The on-disk event stream is written as Avro OCF files under:

```text
MARKET_DATA_ROOT/
  databento/
    events/
      <raw_symbol>/
        YYYY/
          MM/
            DD/
              <segment_start_ns>.avro
              <segment_start_ns>_<stop_ns>.avro
```

The live bus source is `DATABENTO`, and configured instruments include
`DATABENTO.SPY`, `DATABENTO.QQQ`, `DATABENTO.EWY`, `DATABENTO.SMH`,
`DATABENTO.SGOV`, `DATABENTO.NVDA`, `DATABENTO.TSLA`, and `DATABENTO.ANT`.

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
- `book_stream`: `diff` (the default) or `partial`; see
  `docs/reference/binance-streams.md`
- `depth_levels`, for the partial stream
- `depth_interval`
- `spot_rest_url`, `usdm_rest_url`, `depth_snapshot_limit`, for the diff
  stream's REST snapshots

Env overrides:

- `BINANCE_WS_URL`
- `BINANCE_SPOT_WS_URL`
- `BINANCE_USDM_WS_URL`
- `BINANCE_PERP_WS_URL`
- `BINANCE_BOOK_STREAM`
- `BINANCE_DEPTH_LEVELS`
- `BINANCE_DEPTH_INTERVAL`
- `BINANCE_SPOT_REST_URL`
- `BINANCE_USDM_REST_URL`
- `BINANCE_DEPTH_SNAPSHOT_LIMIT`

Defaults:

- spot websocket: `wss://stream.binance.com:9443`
- USD-M websocket: `wss://fstream.binance.com/public`
- book stream: `diff`
- depth levels: `20`
- depth interval: `100ms`
- spot REST: `https://api.binance.com`
- USD-M REST: `https://fapi.binance.com`
- depth snapshot limit: `1000`

Output:

```text
MARKET_DATA_ROOT/binance/<category>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

### Lighter

Config shape:

```json
{
  "markets": [
    { "market_type": "perp", "symbol": "MON", "market_index": 91 }
  ]
}
```

Supported market types:

- `perp`, `perps`, `perpetual`, `perpetuals`
- `spot`

Optional top-level config fields:

- `websocket_url`

Env overrides:

- `LIGHTER_WS_URL`

Defaults:

- websocket: `wss://mainnet.zklighter.elliot.ai/stream?readonly=true`

Notes:

- Market indexes can be looked up at `https://explorer.elliot.ai/api/markets`
  or the documented Lighter endpoint at
  `https://apidocs.lighter.xyz/reference/get_markets`.
- The recorder subscribes to `order_book/{market_index}` and
  `trade/{market_index}`. The order book channel sends an initial full snapshot
  followed by changed aggregate levels.

Output:

```text
MARKET_DATA_ROOT/lighter/<market_type>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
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
- `orderbook_depths`: the book depths to merge, any of `1`, `50`, `200` and
  `1000`

Env overrides:

- `BYBIT_WS_URL`
- `BYBIT_SPOT_WS_URL`
- `BYBIT_LINEAR_WS_URL`
- `BYBIT_PERP_WS_URL`
- `BYBIT_ORDERBOOK_DEPTHS`, comma-separated

Defaults:

- spot websocket: `wss://stream.bybit.com/v5/public/spot`
- linear websocket: `wss://stream.bybit.com/v5/public/linear`
- order book depths: `1,50,200,1000`, merged into one book; see
  `src/bybit/merged_book.rs`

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

The recorder subscribes to:

- `level2`
- `market_trades`
- `heartbeats`

Output:

```text
MARKET_DATA_ROOT/coinbase/events/<product_id>/YYYY/MM/DD/START_STOP.avro
```

### HelloTrade

HelloTrade recording uses the unauthenticated public WebSocket at
`wss://marketdata.app.hello.trade/ws`. Configure explicit raw/canonical symbol
pairs in [config/hellotrade-market-data.json](config/hellotrade-market-data.json).
The default 11 perpetual markets use USDC-quoted instrument IDs such as
`HELLOTRADE.BTCUSDCP` and `HELLOTRADE.NVDAUSDCP`.

Run `hellotrade_recorder` with `HELLOTRADE_MARKET_DATA_CONFIG`,
`MARKET_DATA_ROOT`, and `SEGMENT_SECONDS=900`. No API key is required.
`RUN_SECONDS` bounds a diagnostic run. `AVRO_CODEC` and `AVRO_ZSTD_LEVEL` work
as for the other recorders. The production service restarts on disconnect or stale feed, and SIGINT
flushes and finalizes files. Reconnection skips the initial recent-trade snapshot
until each symbol's zero-quantity boundary arrives, avoiding duplicate prints.

The recorder records 20-level order-book snapshots at the documented 100 ms
interval, live trades, snapshot boundaries, corrections, and instrument metadata.
Depth can be 1/5/10/20/100 and interval 100/1000/2000 ms in the JSON config.
Avro files are stored under `hellotrade/events/<raw_symbol>/YYYY/MM/DD/` and use
[schemas/hellotrade_market_event.avsc](schemas/hellotrade_market_event.avsc).
Each record has typed receive/source timestamps, session ID, sequence, symbol,
and checkpoint flag. A typed Avro union holds book levels (including order
counts), trades with inferred side and snapshot flag, snapshot-end markers,
trade corrections, or instrument metadata. No JSON event body is stored or
parsed during replay. Replay uses
**receive time**, preserving cross-channel causality. A book checkpoint seeds
new segments; checkpoint rows are explicitly marked. The usual finalized-file
spool registers canonical symbols in Postgres for upload and dashboard coverage.

The public trade feed provides neither aggressor side nor a unique trade ID.
Direction is inferred using the available BBO and tick rule, and stored in the
archive; a trade with no inferable direction is archived but omitted from signals.
Identical live prints are preserved rather than deduplicated by price/time.
Negative quantities are trade cancellations, never sell prints. They are retained
as typed correction records and reported as live status events. Historical replay
skips corrections and reports their count per instrument and requested interval.
Replay preserves trades as originally observed: it does not retract cancelled
trades or subtract their volume because the engine cannot undo earlier trades.
Corrections never generate trade signals or modify the snapshot book.
This feed is suitable for snapshot-based research, not exact order-level queue
reconstruction. There is no historical order-book backfill adapter.

For deterministic fixture generation, set `HELLOTRADE_INPUT_JSONL` to a recording
with `received_ns` and `message` per line. Offline mode disables live publication.
Use an isolated data root and no segment spool when generating test archives.

Sources: [books](https://docs.hello.trade/developer-tools/websocket-api/market-data/partial-order-book),
[trades](https://docs.hello.trade/developer-tools/websocket-api/market-data/live-trades).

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

The recorder subscribes to:

- `l2Book`
- `bbo`
- `trades`

Output:

```text
MARKET_DATA_ROOT/hyperliquid/events/<coin>/YYYY/MM/DD/START_STOP.avro
```

### Kraken

Config shape:

```json
{
  "markets": [
    { "pair": "USDC/USD", "symbol": "USDCUSD", "price_precision": 4, "qty_precision": 8 },
    { "pair": "BTC/USD", "symbol": "BTCUSD", "price_precision": 1, "qty_precision": 8 },
    { "pair": "ETH/USD", "symbol": "ETHUSD", "price_precision": 2, "qty_precision": 8 }
  ]
}
```

`pair` is Kraken's websocket v2 symbol, which is what the subscribe must
carry: v2 spells Bitcoin `BTC`, and `XBT/USD` is rejected with
`Currency pair not supported`. REST `AssetPairs` still reports the old
spelling, so the pair's row is under `wsname` `XBT/USD` there and the
[instrument metadata check](../../docs/reference/instrument-metadata.md) maps
between the two.

`price_precision` and `qty_precision` must equal the pair's `pair_decimals`
and `lot_decimals` from `https://api.kraken.com/0/public/AssetPairs`: the
recorder computes Kraken's book checksum at them, so a wrong value fails every
book message rather than mis-scaling one. The metadata check verifies both
against the API.

Optional top-level config fields:

- `websocket_url`
- `book_depth`, one of 10, 25, 100, 500 or 1000 (default 1000)

Env overrides:

- `KRAKEN_WS_URL`
- `KRAKEN_BOOK_DEPTH`

Default websocket:

- `wss://ws.kraken.com/v2`

The recorder subscribes to:

- `book` at `book_depth`, with a snapshot
- `trade` without its snapshot of recent trades, so a reconnect does not
  archive trades a second time

Output:

```text
MARKET_DATA_ROOT/kraken/events/<pair>/YYYY/MM/DD/START_STOP.avro
```

`<pair>` is the websocket symbol with `-` for `/`, so `USDC/USD` writes under
`USDC-USD`.

The recorder exits with an error on a Close frame, on a request Kraken
rejects, after 15 seconds with no message (Kraken sends a heartbeat every
second), and after three book checksum mismatches with no verified update
between them. Supervision restarts it; a single mismatch is recovered from by
resubscribing the pair for a new snapshot. See the Kraken section of
[SPEC.md](SPEC.md#kraken-spot-public-market-data).

### OKX

Config shape:

```json
{
  "book_channel": "books",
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
- `book_channel`: defaults to `books`; supported values are `books`,
  `books5`, `bbo-tbt`, `books50-l2-tbt`, and `books-l2-tbt`.

Env override:

- `OKX_WS_URL`
- `OKX_BOOK_CHANNEL`

Default websocket:

- `wss://ws.okx.com:8443/ws/v5/public`

Output:

```text
MARKET_DATA_ROOT/okx/<category>/events/<inst_id>/YYYY/MM/DD/START_STOP.avro
```

## Build And Smoke Test

Build the recorder binaries:

```sh
cargo build -p algo-mm-market-data-recorder --release --bins
cargo build -p algo-mm-market-data-backfill --release --bin finalize_market_data_files
```

Smoke-test one venue with a short recording:

```sh
MARKET_DATA_ROOT=/tmp/market_data-smoke \
MARKET_DATA_SEGMENT_SPOOL=none \
AVRO_CODEC=null \
RUN_SECONDS=60 \
HYPERLIQUID_MARKET_DATA_CONFIG=crates/market_data/config/hyperliquid-market-data.json \
cargo run -q -p algo-mm-market-data-recorder --bin hyperliquid_recorder
```

Then confirm files were written and finalized:

```sh
find /tmp/market_data-smoke/hyperliquid -name '*.avro' -type f -print
cargo run -q -p algo-mm-market-data-backfill --bin finalize_market_data_files -- \
  --dry-run \
  --unfinalized-only \
  --root /tmp/market_data-smoke/hyperliquid
```

The `--dry-run` finalizer command is only an audit step here. It should report
nothing to recover after a normal `RUN_SECONDS` smoke test, because the recorder
should have finalized its own files before exiting. Leave `--unfinalized-only`
on: without it the finalizer would rename every file to its last row.

## Supervision Checklist

For each live-only venue:

1. Decide the exact markets to record and update the venue JSON config.
2. Build or deploy the corresponding recorder binary.
3. Configure a persistent process with:
   - `MARKET_DATA_ROOT`
   - `AVRO_CODEC`
   - `SEGMENT_SECONDS=900`
   - `MARKET_DATA_SEGMENT_SPOOL`
   - the venue-specific config env var
   - any venue-specific websocket/depth overrides
4. Send stdout/stderr to durable logs.
5. Use a restart policy for crashes only; monitor restarts as data-gap events.
6. Run one recorder per venue tree, or per category of it. The writer lock
   makes a second one fail at start.
7. Alert when no Avro file has grown recently for an expected live market.
8. Alert on active `STARTNS.avro` files that are older than the current UTC day
   unless a recorder still has them open.

For the on-chain venues, see the
[on-chain recording engine](SPEC.md#on-chain-recording-engine). Omitting
`END_BLOCK` makes the recorder follow the chain. A bounded backfill sets
`START_BLOCK` and `END_BLOCK` (inclusive, already finalized) and exits after
writing the windows it closes; `END_BLOCK` without `START_BLOCK` is rejected.
When following, these recorders learn of finalized blocks from the websocket
`monadNewHeads` subscription (polling the finalized block when it is
unavailable), then fetch their logs through HTTP RPC before applying updates.

## Finalizer And Repair

New market data recordings do not need a separate finalizer job. On rotation, on
exit (including a `RUN_SECONDS` smoke test), and on SIGINT or SIGTERM, the
recorder closes and finalizes its active Avro files itself, and a recorder that
starts finalizes files an earlier run of its markets left open.

Use `finalize_market_data_files` only as a maintenance tool:

- to audit a recording tree with `--dry-run`
- to repair files left open by a crash, host restart, or external kill
- to migrate older live files whose start timestamp did not come from the first
  recorded event

If a process is killed, crashes, or the host restarts, active files can be left
as `STARTNS.avro`; the recorder finalizes its own on its next start. To repair
them without restarting it, or for a venue that is not running, use
`--unfinalized-only`. It only touches files named for their start alone, so
segments already registered and uploaded are never renamed; it keeps the
readable rows of a file with a torn last block and removes files with none.
Check with `--dry-run` first:

```sh
cargo run -q -p algo-mm-market-data-backfill --bin finalize_market_data_files -- \
  --apply \
  --unfinalized-only \
  --root "$MARKET_DATA_ROOT/<venue>"
```

Without `--unfinalized-only`, the finalizer renames every file whose stop does
not match its last row, including finalized ones that are already registered
and uploaded. Use that mode only on a tree that is not registered yet, such as a
backfill staging root.

If some recorders are still running, build a skip list of open Avro files and pass
it to the finalizer:

```sh
lsof -Fn -c hyperliquid_recorder \
  | awk '/^n.*\.avro$/ {print substr($0,2)}' \
  > /tmp/open-avro.txt

cargo run -q -p algo-mm-market-data-backfill --bin finalize_market_data_files -- \
  --apply \
  --unfinalized-only \
  --root "$MARKET_DATA_ROOT/hyperliquid" \
  --skip-open-list /tmp/open-avro.txt
```

For older live files whose filename start was rounded to a window boundary,
repair the start side from the first Avro row while preserving the stop side.
Do not run it on current recordings: their rotated files are meant to start on
the window boundary.

```sh
cargo run -q -p algo-mm-market-data-backfill --bin finalize_market_data_files -- \
  --apply \
  --start-from-first-record \
  --root "$MARKET_DATA_ROOT/hyperliquid"
```

## Replay Readiness

Before relying on a live-only recording for research or replay:

- Verify every expected market has at least one finalized Avro file.
- Verify active `STARTNS.avro` files are either currently open or intentionally
  being recorded.
- Optionally run the finalizer with `--dry-run --unfinalized-only` and confirm it
  reports no unexpected recoveries. This is an audit, not a required step for normal recordings.
- Confirm the strategy/replay config uses the same canonical symbols as the
  venue market-data config.
