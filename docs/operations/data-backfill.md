# Data Backfill

How to backfill historical market data, generate checked-in fixtures, and
repair recorded history. A backfill writes the same segments a recorder
would, so replay, signal sampling, and simulation read it like live recording.

## Contents

- [Entry Points](#entry-points)
- [Common Flow](#common-flow)
- [Venue Summary](#venue-summary)
- [Fixture Data](#fixture-data)
  - [Kuru fixture example](#kuru-fixture-example)
- [Databento](#databento)
- [Drake](#drake)
- [Perpl](#perpl)
  - [Perpl closing orders and event versions](#perpl-closing-orders-and-event-versions)
- [Crystal](#crystal)
  - [Configuration](#configuration)
  - [Recording](#recording)
  - [Archive layout and resuming](#archive-layout-and-resuming)
  - [Replay and limits](#replay-and-limits)
  - [Implementation and validation](#implementation-and-validation)
- [References](#references)

## Entry Points

| Task | Entry point |
| --- | --- |
| Backfill Databento, Kuru, Perpl, or Drake | `scripts/market_data/backfill.py` |
| Backfill or record Crystal | `crystal_recorder`; see [Crystal](#crystal) |
| Generate checked-in fixtures | `scripts/market_data/fixture.py` |
| Refresh the catalog | `scripts/market_data/catalog.py` |
| Sync data to object storage | `scripts/market_data/sync.py` |

Recorder binaries live under `crates/market_data_recorder/src/bin` and
`crates/market_data_backfill/src/bin`. `backfill.py` does not accept
`--exchange crystal`; Crystal uses its own recorder.

## Common Flow

1. Write backfill data to an isolated staging root.
2. Use a separate checkpoint for chain backfills.
3. Finalize the output files.
4. Inspect replay and recording output.
5. Promote the verified files into `MARKET_DATA_ROOT`.
6. Update metadata and upload the finalized files.

`backfill.py` supervises staging, finalization, and promotion. Run its `plan`
command to inspect paths before `run`.

## Venue Summary

| Venue | Entry point | Range given by | Book seed for a bounded run |
| --- | --- | --- | --- |
| Databento | `backfill.py --exchange databento` | Timestamps | None (level data) |
| Kuru | `backfill.py --exchange kuru` | Blocks | See the storage contract in [SPEC.md](../../crates/market_data/SPEC.md#kuru-recorder-behavior) |
| Drake | `backfill.py --exchange drake` | Blocks | Newest archived book snapshot; chain walk fallback |
| Perpl | `backfill.py --exchange perpl` | Blocks | Chain walk at `START_BLOCK - 1` |
| Crystal | `crystal_recorder` with `END_BLOCK` | Blocks | Chain walk at `START_BLOCK - 1` |

Other on-chain venues, such as KURU2, backfill by running their recorder with
`END_BLOCK`. Live-only venues (Binance, Bybit, Coinbase, HelloTrade,
Hyperliquid, Lighter, OKX) cannot be backfilled.

## Fixture Data

`scripts/market_data/fixture.py` creates checked-in Kuru, Perpl, or Drake
fixtures (`--exchange kuru|perpl|drake`). For the requested window it writes
the last minute book snapshot strictly before `start` (the seed snapshot) and
every incremental event from there through `end + 60s`, in 15-minute
segments. It requires `--seed-checkpoint` or `--replay-start-block` to warm
the in-memory book; that warmup is not stored in the fixture.

### Kuru fixture example

```bash
PYTHONPATH=src python3 scripts/market_data/fixture.py plan \
  --exchange kuru \
  --start 2026-06-29T01:00:00Z \
  --end 2026-06-29T01:14:57.083282205Z \
  --market-data-root tests/fixtures/market_data \
  --replay-start-block 84300000 \
  --end-block 84362000 \
  --avro-codec null \
  --skip-catalog
```

- Change `plan` to `run` to generate the fixture.
- Writing starts at `seed_snapshot_ns` minus `--start-padding-seconds`
  (default 10), so replay can position the seed snapshot in the event stream.

## Databento

- **Range:** timestamps. No block, RPC, or checkpoint options.
- **Data:** historical `MBP-1` and `Trades` for the configured symbols, in the
  live recording schema.
- **Environment:** `DATABENTO_API_KEY` (required);
  `DATABENTO_BACKFILL_CHUNK_SECONDS` bounds one API request window;
  `DATABENTO_BACKFILL_REQUEST_PAD_SECONDS` pads API requests before events
  are filtered back to the exact requested event-time window.

```bash
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange databento \
  --start 2026-09-18T14:30:00Z \
  --end 2026-09-18T14:31:00Z \
  --market-data-root /data/market_data \
  --config crates/market_data/config/databento-market-data.json \
  --segment-seconds 900
```

## Drake

- Each book is seeded from the newest archived book snapshot at or before the
  requested start, which holds every resting order.
- A market with nothing archived falls back to a depth-limited chain walk at
  `START_BLOCK - 1` (`getTopNBuyOrders`, `getTopNSellOrders`), default top 200
  levels a side. Set `DRAKE_SNAPSHOT_DEPTH` to change it, or `0` to start
  from an empty book.

## Perpl

A bounded run (`START_BLOCK` with `END_BLOCK`) seeds its book by walking the
contract at `START_BLOCK - 1`, so it needs nothing recorded before it and
independent block ranges can run in parallel. Start each run at the first
block of a window and end it at the last block of a window, so the files join
without gaps.

How the walk works:

- It enumerates occupied price levels with `getNextPriceAboveWithOrders`,
  pages each level's FIFO queue with `getOrdersAtPriceLevel`, and checks the
  order count against `getOrderIdIndex`. A walk that does not reproduce that
  count fails rather than seeding a short book.
- Orders past their expiry block still rest on chain, so the seed prunes them
  the way the end of a block does.
- It costs about two `eth_call`s per occupied price level, once per chunk.
- It names the block by number, not hash. That is sound because the recorder
  reads only finalized blocks; the walk refuses a block past the finalized
  head.

RPC requirements:

- **An archive RPC is required.** `rpc.monad.xyz` holds about six days of
  state, so it can only walk recent blocks.
- The Perpl instance was deployed at block **54,773,010**; an archive RPC can
  walk any Perpl window.

Log lines to expect:

- A chunk whose seed block is before the deploy block seeds empty, which is
  what the book was. Expect it only for the first chunk of a full
  regeneration:

  ```
  PERPL: the exchange is not deployed at block <n>; seeding every market with
  the empty book it had there
  ```

- A failed walk falls back to the archive, which makes the run sequential
  again. Treat this as a failure of the parallel plan, not a warning:

  ```
  PERPL: walking the book at block <n> failed, falling back to the archive: ...
  ```

Live recording (no `END_BLOCK`) also walks, at the block its newest archived
book snapshot names, so a restart heals a wrong book instead of carrying it
forward. A recorder with no `RPC_URL`, or whose newest snapshot predates
`snapshotBlockNumber`, reads the archived book instead.

Validation, by ignored tests run against a live RPC:

```bash
PERPL_RPC_HTTP_URL=<archive rpc> \
  cargo test -p algo-mm-market-data perpl::seed -- --ignored --nocapture
```

- `a_walked_book_plus_its_logs_is_the_later_walk` asserts that a walk plus
  every later block's logs equals an independent later walk, the premise
  parallel backfill rests on. Set `PERPL_SEED_TEST_BLOCK` to run it over
  historical state:

  ```bash
  PERPL_RPC_HTTP_URL=<archive rpc> PERPL_SEED_TEST_BLOCK=79515828 \
    cargo test -p algo-mm-market-data perpl::seed::tests::a_walked_book \
    -- --ignored --nocapture
  ```

- Because the walk reads the contract rather than the archive, it also audits
  recorded data: its book at a block should match the book snapshot the
  recorder wrote there.

### Perpl closing orders and event versions

- Recording must request both `PositionClosed` and `OrderBatchCompleted`
  logs. A `PositionClosed` log one or two positions before
  `MakerOrderFilled` removes the whole closing maker order, matching the
  [Perpl SDK](https://github.com/PerplFoundation/dex-sdk/blob/5b5be46a3349d719fbb59a08cf3955194bc8dfd8/crates/sdk/src/state/exchange.rs#L2167).
- The decoder accepts both V1 and V2 request/maker/taker logs, so a range can
  cross the upgrade (`tests.test_perpl_book_signal_sampling`).
- Order-event files with placement expiry and `OrderExpired` records cannot
  be appended to an old-schema container; use a separate data root. The
  reader supports both, and old checkpoints load with an empty expired-order
  map.
- To rebuild history that lost events or expired-order metadata, record from
  raw chain logs into a separate `MARKET_DATA_ROOT` with a fresh checkpoint
  (never one that already lost them), set `MARKET_DATA_SEGMENT_SPOOL=none`
  and unset `MARKET_DATA_NATS_URL`, `NATS_URL`, and `NATS_ADDR`, and use
  `WRITE_START_NS` to omit output before the needed date. Replace event and
  snapshot segments together, update object storage and Postgres metadata,
  and recompute hourly stats.

## Crystal

Experimental: read-only RPC recording and historical replay for
`CRYSTAL.<symbol>`. Needs an RPC with historical `eth_call` pinned by block
hash (EIP-1898) and `eth_getLogs`.

### Configuration

- `crates/market_data/config/crystal-market-data.json` holds MON/USDC. For
  other markets, confirm addresses, token decimals, and scale factor from the
  deployed contracts.
- `distance` limits the ticks searched on each side; `max_levels` limits book
  depth. Buckets use `interval=1` to preserve individual prices.
- Keep `distance` below the current bid tick index: the contract subtracts it
  without an overflow check.

### Recording

- Book snapshots walk the on-chain order queues, so backfills need state for
  historical blocks.
- Crystal runs on the shared
  [on-chain recorder engine](../../crates/market_data/SPEC.md#on-chain-recording-engine).
- `BATCH_BLOCKS` (default 100) only sets the `eth_getLogs` request size.

Bounded backfill:

```sh
CRYSTAL_MARKET_DATA_CONFIG=crates/market_data/config/crystal-market-data.json \
RPC_URL=https://your-monad-rpc \
MARKET_DATA_ROOT=/absolute/path/market_data \
START_BLOCK=100000 END_BLOCK=199999 \
cargo run --release -p algo-mm-market-data-recorder --bin crystal_recorder
```

- `END_BLOCK` is inclusive and must already be finalized.
- A bounded run never publishes to the live stream.
- `MARKET_DATA_SEGMENT_SPOOL` is required. Set it to `none` (and register the
  files afterwards) if the per-file uploader would be too slow.
- For parallel runs, start each at the first block of a window and end it at
  the last block of a window.
- The RPC client retries HTTP 429, 5xx, and transport faults with backoff,
  logged as `rpc <method>: ...; retrying in ...`. Other 4xx and JSON-RPC
  errors fail immediately.
- A bounded run that dies restarts from `START_BLOCK`, so prefer follow mode
  for catching up a long range.

Live recording (follow mode):

- Omit `END_BLOCK`, and set `RPC_WEBSOCKET_URL` (or `CRYSTAL_RPC_WS_URL`) so
  each block is recorded as soon as it is finalized.
- There is no checkpoint file. Recording resumes by walking the chain at the
  block of the archive's newest book snapshot, keeps the current window in
  memory, and publishes it when the window closes.
- The live stream (`md.crystal.<symbol>.default`) starts once it has caught
  up.
- `START_BLOCK` (default: the finalized head) applies only when nothing is
  archived yet; otherwise recording resumes from the archive, even when that
  is behind `START_BLOCK`.

### Archive layout and resuming

- Files are stored under `crystal/incremental/<market_address>/YYYY/MM/DD/`
  and `crystal/snapshot/<market_address>/YYYY/MM/DD/`; see the
  [Crystal recorder spec](../../crates/market_data/SPEC.md#crystal-recorder-behavior).
- Publication does not overwrite existing files. A failed write can leave a
  hidden `.partial` file; inspect it before removing it and retrying.
- Spool ingestion maps the market address to `CRYSTAL.<symbol>` through the
  checked-in config.

### Replay and limits

- Use `CRYSTAL.MONUSDC` (or another configured symbol) with the existing
  historical reader, signal sampling, or simulator. Replay uses
  `market_data_config`, then `CRYSTAL_MARKET_DATA_CONFIG`, then the checked-in
  config.
- Replay is order-by-order: it seeds from the newest book snapshot at or
  before the start, then applies archived `OrdersUpdated` and `Fill` events
  after that snapshot's block in chain order.
- Stored bid sizes are quote units; replay converts them to base units.
- Each `Fill` is one maker fill and replays as a trade against that order.
  The aggregate `Trade` log is dropped, so volume is not counted twice.
- Only CLOB orders are tracked: AMM depth is absent.

### Implementation and validation

- ABI: [Crystal-Contracts at 0c0ecd7](https://github.com/CrystalExch/Crystal-Contracts/tree/0c0ecd74f87e479a6b9087e5a434aa59092c38b4);
  [methods reference](https://docs.crystal.exchange/developer-resources/smart-contract-methods/crystal).
- Monad mainnet router `0x508254c838B2e936B0631440c5C6E3AB3a4a98BD`; MON/USDC
  market `0x39fAE95717cfD4bdA22317F1c124660A166b6BEc`.
- Tests: `crates/market_data/src/crystal/tests.rs` (ABI decoding, archive and
  replay round trip, driven by `tests/fixtures/crystal_event_book.json`),
  `tests.test_crystal_signal_sampling`, and
  `tests.test_crystal_event_signal_sampling`.

## References

- [Live recording setup](../../crates/market_data/RECORDER_SETUP.md):
  recorder settings and the finalizer and repair tools.
- [Market data storage spec](../../crates/market_data/SPEC.md): on-chain
  recorder storage contracts.
- [Live deployment design](../architecture/live-deployment-design.md#historical-jobs):
  how backfills fit the archive lifecycle.
