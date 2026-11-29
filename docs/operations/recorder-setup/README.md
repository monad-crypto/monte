# Live Recording Setup

- **A live-only venue cannot be backfilled.** A stopped recorder on Binance,
  Bybit, Coinbase, HelloTrade, Hyperliquid, Kraken, Lighter, or OKX leaves a
  gap only an independent recording can fill, so treat every restart as a
  data-gap event. On-chain venues and Databento can be backfilled.
- **Every recorder needs `MARKET_DATA_SEGMENT_SPOOL` and its own
  `MARKET_DATA_RECORDED_INSTRUMENTS`.** The instruments file is set per unit,
  never in a shared environment file, and there is no "all".
- **One recorder per venue tree, or per category of it.** The writer lock
  makes a second one fail at start.
- **Files rotate on `SEGMENT_SECONDS` windows** (900 in production). A
  recorder finalizes its files on SIGINT or SIGTERM and finalizes crash
  leftovers at start (except HelloTrade, which needs the finalizer), so in a
  healthy recording the only unfinalized files are the ones open now.
- **A recorder exits when its venue closes the websocket,** so the service
  manager restarts it.
- **Adding an instrument needs no restart** on recorders with config refresh;
  removing one, or changing websocket or depth settings, does.

Read [Recording](../../architecture/recording.md) first for why the contract
is shaped this way. Per venue: [Venues](#venues). Fixing files a crash left
open: [Finalizer And Repair](repair.md).

## Contents

- [Which Venues Can Re-fetch](#which-venues-can-re-fetch)
- [Recording Contract](#recording-contract)
- [Shared Environment](#shared-environment)
- [Venues](#venues)
- [Build And Smoke Test](#build-and-smoke-test)
- [Supervision Checklist](#supervision-checklist)
- [Replay Readiness](#replay-readiness)

## Which Venues Can Re-fetch

| Venues | Missed data |
| --- | --- |
| Binance, Bybit, Coinbase, HelloTrade, Hyperliquid, Kraken, Lighter, OKX (live-only) | Stopped recording leaves a gap. Only an independent recording can fill it. |
| Crystal, KURU2, Perpl, Drake (on-chain) | Backfilled from chain RPC; storage contracts are in the [market data spec](../../reference/market-data-spec/README.md). |
| Databento | Backfilled from its historical API. |

- **Kuru** is retired and no longer recorded. Its contract stays in the
  market data spec for the archived segments that still replay.
- **Backfills** are in [Data backfill](../data-backfill/README.md).

## Recording Contract

The rotating websocket recorders and Databento keep this contract.

- **On-chain venues** use the shared
  [on-chain recording engine](../../reference/market-data-spec/onchain-engine.md)
  instead.
- **HelloTrade** writes through its own archive writer. It does not yet
  finalize a crashed run's open file on start (run the
  [finalizer](repair.md)), and starts its first file at its first event.

Each rotating writer:

- **Records only its recorded instruments.** `MARKET_DATA_RECORDED_INSTRUMENTS`
  is the path of a JSON file of the venue's native IDs, such as
  `{"instruments": [{"product_id": "MON-USD"}]}`. The recorder resolves and
  names each market. There is no "all": the variable is required.
- **Refuses unknown entries.** An entry the venue does not list, or in a
  one-category recorder one of the other category, is a startup error.
- **Writes under `MARKET_DATA_ROOT/<venue>/...`** as Avro OCF event files.
  `DATA_DIR` is accepted only as a legacy fallback for the root.
- **Requires `MARKET_DATA_SEGMENT_SPOOL`** and announces each finalized file to
  it. `none` records without registering.
- **Locks its tree.** It takes `.writer.lock` on `MARKET_DATA_ROOT/<venue>`
  exclusively, so a second recorder or backfill fails at start. A
  one-category recorder (`BINANCE_CATEGORY`, `BYBIT_CATEGORY`, `OKX_CATEGORY`:
  `spot` or `perp`; Databento's `DATABENTO_DATASET`, under the dataset's
  namespace directory) locks the venue shared and `<venue>/<category>`
  exclusively (the perp directory is `usdm` on Binance, `linear` on Bybit,
  and `swap` on OKX), so spot and perp, or two datasets, run side by side.
- **Exits when the venue closes its websocket**, so the service manager
  restarts it. Binance, Bybit, and OKX run one unit per category, and
  Databento one per dataset.
- **Queues rows on bounded writer threads** before publishing to the live
  stream. Rotation is queued too, so the thread that reads and publishes
  never waits for a segment to be compressed; a failed write or rotation
  stops the recorder at its next row or rotation tick. Shutdown and clean
  exits wait for queued rows.
- **Names files by window.** Active files are `STARTNS.avro`; finalized ones
  `STARTNS_STOPNS.avro`, where `STOPNS` is the window end or, for a run's last
  file, when the recorder stopped.
- **Rotates at even `SEGMENT_SECONDS` boundaries** (default 900: `:00`, `:15`,
  `:30`, `:45`). The first file starts at the recording start, so it can be
  shorter.
- **Finalizes open files on SIGINT or SIGTERM.** systemd stops recorder units
  with SIGINT.
- **Never resumes an earlier run's file.** After a restart mid-window, the
  gap shows in the names.
- **Finalizes crash leftovers at start:** any `STARTNS.avro` an earlier run of
  the same market left open, named for its last readable row. A torn last
  block is dropped; a file with no readable rows is removed.

So during a healthy recording the only `STARTNS.avro` files are the ones open
for writing, and the [finalizer](repair.md) is not part of the normal path.
All timestamps are UTC epoch nanoseconds.

## Shared Environment

Export these in the shell that starts the recorder:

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

- **`SEGMENT_SECONDS`** defaults to 900, the production setting. Production
  services still set it explicitly.
- **`MARKET_DATA_SEGMENT_SPOOL`** is required; set it to `none` for a run that
  should not be registered, such as a smoke test.
- **`MARKET_DATA_RECORDED_INSTRUMENTS`** is required and per recorder: set it
  on each unit, never in a shared environment file. Generated units take it
  from each recorder's `instruments`; see
  [Deployment](../deployment.md#recorded-instruments).
- **`RUN_SECONDS`** bounds a smoke test. Omit it for persistent recordings.
- **`AVRO_CODEC`** defaults to `zstandard`. Every recorder accepts
  `zstandard`, `zstd`, `deflate`, and `null`.

### Config refresh

Recorders with config-refresh support check the recorded instruments file's
mtime every 60 seconds and parse a changed file in the background.

- **Tune it** with `MARKET_DATA_CONFIG_REFRESH_SECONDS` or
  `CONFIG_REFRESH_SECONDS`; `0` disables refresh.
- **Adding an entry needs no restart:** refresh subscribes the new markets and
  opens their recorders.
- **A restart is still needed** to point `MARKET_DATA_RECORDED_INSTRUMENTS` at
  another file, remove markets, or change websocket or depth settings.

### Compression level

`AVRO_ZSTD_LEVEL` sets the zstandard level, 1 to 22. Unset uses zstd's
default, 3; setting it with any other codec is a startup error.

- **Level 19** writes about 20% fewer bytes than the default on exchange order
  books, for roughly ten times the compression CPU (about 0.2 of a core
  across every recorder in the busiest window measured).
- **Production compacts instead:** with
  [segment compaction](../deployment.md#segment-compaction) on, recorders
  write at a fast level and a separate low-priority service recompresses
  each finalized segment to the archive level, so the cost never lands on a
  recorder.
- **It does not hold up the feed:** compression runs on each recorder's
  writer threads, never on the thread that reads the venue and publishes,
  and zstd reads back at the same speed whatever the level.
- **On-chain recorders write each closed window on a window writer thread.**
  They used to compress it on the thread that follows the chain, which
  silenced both live channels until it finished: at level 19, 16 s for a
  quiet KURU2 window (27 MB raw) and about 40 s for a busy one (60 MB), past
  the 30 s at which a strategy marks its feed stale and cancels its orders.
  See the on-chain engine's
  [Windows](../../reference/market-data-spec/onchain-engine.md#windows).
- **Writer threads run at nice 10.** Every market's writer compresses at once
  when a segment closes, which wants more CPUs than the host has. A lower
  nice keeps each recorder's reading and publishing ahead of its own
  compression; across processes, unit `CPUWeight`s decide (see
  [CPU weights](../deployment.md#cpu-weights)).

## Venues

The venue pages list repository defaults and overrides. They do not guarantee
that a public endpoint stays available.

No market config is checked in. Each recorder lists its markets in its
recorded instruments file and writes each market's definition into every
segment's header. Older segments name their market through their market
directory's sidecar, `legacy-market.json`; see
[market definitions](../../architecture/market-definitions.md#older-segments-sidecars).

| Venue | Binary | Recorded instruments list |
| --- | --- | --- |
| [Binance](binance.md) | `binance_recorder` | categories and symbols |
| [Bybit](bybit.md) | `bybit_recorder` | categories and symbols |
| [Coinbase](coinbase.md) | `coinbase_recorder` | product IDs |
| [Crystal](onchain.md) | `crystal_recorder` | market addresses |
| [Databento](databento.md) | `databento_recorder` | raw symbols |
| [Drake](onchain.md) | `drake_recorder` | market IDs |
| [HelloTrade](hellotrade.md) | `hellotrade_recorder` | symbols |
| [Hyperliquid](hyperliquid.md) | `hyperliquid_recorder` | coins |
| [Kraken](kraken.md) | `kraken_recorder` | pairs |
| [KURU2](onchain.md) | `kuru2_recorder` | market addresses |
| [Lighter](lighter.md) | `lighter_recorder` | market indexes |
| [OKX](okx.md) | `okx_recorder` | instrument IDs |
| [Perpl](onchain.md) | `perpl_recorder` | market IDs |

## Build And Smoke Test

Build the recorder binaries:

```sh
cargo build -p algo-mm-market-data-recorder --release --bins
cargo build -p algo-mm-market-data-backfill --release --bin finalize_market_data_files
```

Smoke-test one venue with a short recording:

```sh
echo '{"instruments": [{"coin": "MON"}]}' > /tmp/smoke-instruments.json
MARKET_DATA_ROOT=/tmp/market_data-smoke \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/smoke-instruments.json \
AVRO_CODEC=null \
RUN_SECONDS=60 \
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

- **The finalizer here is only an audit.** It should report nothing to
  recover, since the recorder finalizes its own files before exiting.
- **Keep `--unfinalized-only`:** without it the finalizer would rename every
  file to its last row.

## Supervision Checklist

For each live-only venue:

1. Decide the exact instruments to record, by the venue's native IDs. Do not
   check in a market config.
2. Build or deploy the corresponding recorder binary.
3. Configure a persistent process with `MARKET_DATA_ROOT`, `AVRO_CODEC`,
   `SEGMENT_SECONDS=900`, `MARKET_DATA_SEGMENT_SPOOL`,
   `MARKET_DATA_RECORDED_INSTRUMENTS`, and any venue-specific websocket or
   depth overrides.
4. Send stdout and stderr to durable logs.
5. Restart on crashes only, and monitor restarts as data-gap events.
6. Run one recorder per venue tree, or per category of it. The writer lock
   makes a second one fail at start.
7. Alert when no Avro file has grown recently for an expected live market.
8. Alert on active `STARTNS.avro` files older than the current UTC day unless
   a recorder still has them open.

For the on-chain venues, see the
[on-chain recording engine](../../reference/market-data-spec/onchain-engine.md):

- **Follow:** omit `END_BLOCK`. The recorder learns of finalized blocks from
  the websocket `monadNewHeads` subscription (polling the finalized block when
  it is unavailable), then fetches their logs over HTTP RPC.
- **Bounded backfill:** set `START_BLOCK` and `END_BLOCK` (inclusive, already
  finalized). It exits after writing the windows it closes. `END_BLOCK`
  without `START_BLOCK` is rejected.

## Replay Readiness

Before relying on a live-only recording for research or replay:

- Verify every expected market has at least one finalized Avro file.
- Verify active `STARTNS.avro` files are either open now or intentionally
  being recorded.
- Optionally run the finalizer with `--dry-run --unfinalized-only` and confirm
  it reports no unexpected recoveries. This is an audit, not a required step.
- Confirm the strategy and replay configs use the instrument IDs the recorder
  writes in its segments' `market_definition` headers.
