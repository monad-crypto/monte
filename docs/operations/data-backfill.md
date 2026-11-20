# Data Backfill

How to backfill historical market data, generate checked-in fixtures, and
repair recorded history. A backfill writes the same segments a recorder
would, so replay, signal sampling, and simulation read it like live recording.

## Contents

- [Entry Points](#entry-points)
- [Common Flow](#common-flow)
- [Venue Summary](#venue-summary)
- [Fixture Data](#fixture-data)
  - [Kuru fixture example (retired venue)](#kuru-fixture-example-retired-venue)
- [Databento](#databento)
- [Drake](#drake)
- [Perpl](#perpl)
  - [Perpl parallel backfill from an on-chain book walk](#perpl-parallel-backfill-from-an-on-chain-book-walk)
  - [Perpl closing-order repair](#perpl-closing-order-repair)
  - [Perpl V1/V2, expiry, and queue repair](#perpl-v1v2-expiry-and-queue-repair)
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

Every recorder, backfilling or not, requires `MARKET_DATA_RECORDED_INSTRUMENTS`:
the path of a JSON file listing the markets to record. Every recorder lists
native IDs: Databento `{"instruments": [{"raw_symbol": "SPY"}]}`, Perpl and
Drake `{"instruments": [{"market_id": 10}]}`, Kuru, KURU2, and Crystal
`{"instruments": [{"market_address": "0x..."}]}`. No recorder reads a market
config, so `backfill.py` takes none; `backpopulate_missing_kuru_data.py`
reads the same file to choose the markets it checks.
There is no "all". `backfill.py` passes its own environment through to the
recorder, so set it there.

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

Kuru (the first protocol) is retired: nothing records or trades it, and KURU2
replaced it on the same markets. Its row and fixture example stay below
because the checked-in Kuru fixtures still reproduce from them.

| Venue | Entry point | Range given by | Book seed for a bounded run | Repair procedures |
| --- | --- | --- | --- | --- |
| Databento | `backfill.py --exchange databento` | Timestamps | None (level data) | None |
| Kuru (retired) | `backfill.py --exchange kuru` | Blocks | See the storage contract in [SPEC.md](../../crates/market_data/SPEC.md#kuru-recorder-behavior) | None |
| Drake | `backfill.py --exchange drake` | Blocks | Newest archived book snapshot; chain walk fallback | None |
| Perpl | `backfill.py --exchange perpl` | Blocks | Chain walk at `START_BLOCK - 1` | Closing orders; V1/V2 and expiry |
| Crystal | `crystal_recorder` with `END_BLOCK` | Blocks | Chain walk at `START_BLOCK - 1` | None |

Other on-chain venues, such as KURU2, backfill by running their recorder with
`END_BLOCK`. Live-only venues (Binance, Bybit, Coinbase, HelloTrade,
Hyperliquid, Kraken, Lighter, OKX) cannot be backfilled: stopped recording
leaves a gap that only an independent recording can fill. See
[Live recording setup](../../crates/market_data/RECORDER_SETUP.md).

## Fixture Data

Use `scripts/market_data/fixture.py` to create checked-in Kuru, Perpl, or
Drake market-data fixtures for replay, Signal Viewer, or strategy-simulation
tests. It takes the requested test window and writes:

- the last minute book snapshot strictly before the requested start (the seed
  snapshot);
- all incremental events from that seed snapshot through a small post-window
  pad.

Replay warmup comes from the seed checkpoint or replay start block; the full
warmup horizon is not persisted in the fixture. By default the recipe:

- stores from the seed snapshot minute before `start` through `end + 60s`.
- sets `SEGMENT_SECONDS=900`, so generated files use 15-minute segments.
- requires `--seed-checkpoint` or `--replay-start-block`, avoiding cold books.
- supports `--exchange kuru`, `--exchange perpl`, and `--exchange drake`.

### Kuru fixture example (retired venue)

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
- Choose a replay start block or seed checkpoint early enough to warm the
  in-memory book before the seed snapshot is written.
- Writing starts at `seed_snapshot_ns` minus `--start-padding-seconds`
  (default 10), so order-book replay has the incremental tail it needs to
  position the snapshot in the event stream.
- The command reports the requested start/end separately from the persisted
  `seed_snapshot_ns`, `WRITE_START_NS`, and `WRITE_END_NS` it passes to the
  recorder.

## Databento

- **Range:** timestamps. No block, RPC, or checkpoint options.
- **Data:** historical `MBP-1` and `Trades` for the raw symbols the recorded
  instruments file lists, in the same Avro event schema as live recording,
  with the same `market_definition` header, then the shared finalize,
  promote, catalog, and upload flow. It reads no market config; the dataset is `DATABENTO_DATASET` (default
  `EQUS.MINI`).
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
  --segment-seconds 900
```

## Drake

- Each book is first recovered from the archive: the newest book snapshot at
  or before the requested start, which holds every resting order.
- Only a market the archive has nothing for falls back to a chain walk, a
  historical `eth_call` at `START_BLOCK - 1` using `getTopNBuyOrders` and
  `getTopNSellOrders`.
- The walk is depth-limited, which is why it is the fallback: the default is
  the top 200 price levels per side. Set `DRAKE_SNAPSHOT_DEPTH` to change it,
  or to `0` to skip the walk and start from an empty book.

## Perpl

Bounded runs seed from a chain walk, so ranges can run in parallel. Repair
depends on what was lost:

- [Closing-order repair](#perpl-closing-order-repair): stale orders left
  behind when closing context logs were omitted.
- [V1/V2, expiry, and queue repair](#perpl-v1v2-expiry-and-queue-repair):
  missing event versions or expired-order metadata.

### Perpl parallel backfill from an on-chain book walk

A bounded Perpl backfill (`START_BLOCK` with `END_BLOCK`) seeds its book by
walking the contract at `START_BLOCK - 1`, so it needs nothing recorded before
it and independent block ranges can be recorded at the same time. As with
Crystal, start each run at the first block of a window and end it at the last
block of a window, so the files join without gaps.

How the walk works:

- It enumerates occupied price levels with `getNextPriceAboveWithOrders`,
  pages each level's FIFO queue with `getOrdersAtPriceLevel`, and checks the
  order count against `getOrderIdIndex`. A walk that does not reproduce that
  count fails rather than seeding a short book.
- Orders past their expiry block still rest on chain, so the seed prunes them
  the way the end of a block does.
- Cost, measured against mainnet: about two `eth_call`s per occupied price
  level. BTC, the deepest market, took 546 calls and 25s serially on the
  public RPC; smaller markets take 60-95 calls each. This is a startup cost
  paid once per parallel chunk.

Why the block is named by number, not hash:

- The walk needs `eth_call` state at `START_BLOCK - 1` and names that block by
  number. That is sound because the recorder only reads finalized blocks
  (follow mode records up to `finalized_after`; a bounded run asserts its
  `END_BLOCK` is finalized), and a finalized number names one block. The walk
  checks that invariant itself and refuses a block past the finalized head.
- Pinning by block hash (EIP-1898) would add nothing: the hash comes from the
  same node the call goes to, so it closes only a reorg between reading the
  header and making the call, which finality already rules out.
- It would cost reach, because nodes index hashes for far less time than they
  keep state: `rpc-mainnet.monadinfra.com` indexes about 56 days of hashes but
  serves state for all of Perpl's history.

RPC requirements:

- **An archive RPC is still required.** `rpc.monad.xyz` holds roughly 1.6M
  blocks of state, about six days, so it can only walk recent blocks.
- The Perpl instance was deployed at block **54,773,010** (2026-02-11). An
  archive RPC serves state from before that through the head, so any Perpl
  window can be walked.

Log lines to expect:

- A chunk whose seed block is before the deploy block logs the following and
  seeds empty, which is what the book actually was. Expect it for the first
  chunk of a full regeneration and nowhere else.

  ```
  PERPL: the exchange is not deployed at block <n>; seeding every market with
  the empty book it had there
  ```

- On `rpc.monad.xyz`, a walk older than about six days fails and falls back to
  the archive, which makes the run sequential again. Treat this line as a
  failure of the parallel plan, not a warning:

  ```
  PERPL: walking the book at block <n> failed, falling back to the archive: ...
  ```

Live recording (no `END_BLOCK`):

- It also walks, at the block its newest archived book snapshot names. Only
  the resume *point* comes from the archive, because only the archive knows
  which blocks are already recorded; walking at the head would skip
  everything between there and where recording stopped.
- The book at that point is read from the chain, so a restart heals a wrong
  book instead of carrying it forward. Re-seeding from the snapshot's own
  orders is how the makers a failed settlement removed survived every restart
  from May 2026 until they were found.
- A recorder with no `RPC_URL` state to walk, or one whose newest snapshot
  predates `snapshotBlockNumber` and so names no block, reads the archived
  book as before.

Validation, by four ignored tests run against a live RPC:

```bash
PERPL_RPC_HTTP_URL=<archive rpc> \
  cargo test -p algo-mm-market-data perpl::seed -- --ignored --nocapture
```

- `walking_the_chain_reproduces_the_books_order_count`: a walk matches
  `getOrderIdIndex` and the pruned book is uncrossed.
- `an_unfinalized_block_is_refused`: the invariant that lets a block be named
  by number.
- `a_market_listed_later_seeds_empty_without_failing_the_walk`: a market not
  yet listed at the block seeds empty.
- `a_walked_book_plus_its_logs_is_the_later_walk`: walks at one block, applies
  every later block through the recorder's own reducer, and asserts the
  result equals an independent walk at the later block. That equality is the
  premise parallel backfill rests on. Set `PERPL_SEED_TEST_BLOCK` to run it
  over historical state, which is what a backfill of old data walks:

  ```bash
  PERPL_RPC_HTTP_URL=<archive rpc> PERPL_SEED_TEST_BLOCK=79515828 \
    cargo test -p algo-mm-market-data perpl::seed::tests::a_walked_book \
    -- --ignored --nocapture
  ```

Because the walk reads the contract rather than the archive, it also audits
recorded data: its book at a block should match the book snapshot the
recorder wrote there. The walk at block 79,515,828 gives a BTC best bid of
60937.0 and best ask of 60942.4, which is what
`perpl_btcausdp_bbo_2026-06-06_140846_140855.csv` holds for that block.

### Perpl closing-order repair

How closing orders are handled:

- Perpl recording must request both `PositionClosed` and `OrderBatchCompleted`
  logs.
- For a closing maker order, a `PositionClosed` log one or two log positions
  before `MakerOrderFilled` means the full order is removed (the gap allows a
  fee recycle log). Keep the actual trade quantity; set the remaining order
  quantity to zero. This matches the
  [Perpl SDK](https://github.com/PerplFoundation/dex-sdk/blob/5b5be46a3349d719fbb59a08cf3955194bc8dfd8/crates/sdk/src/state/exchange.rs#L2167).
- Older recording filters omitted these context logs. Their event files, book
  snapshots, and checkpoints can retain stale closing orders and produce
  negative spreads. The recorder fix prevents new cases but does not repair
  stored state.

To repair that history:

1. Run the corrected recorder in a separate root with a separate checkpoint.
   Replay from the first contract logs, or from a verified clean checkpoint.
   Use `WRITE_START_NS` to omit output before the required date, while keeping
   the earlier events for book initialization.
2. Set `MARKET_DATA_SEGMENT_SPOOL=none`, and unset `MARKET_DATA_NATS_URL`,
   `NATS_URL`, and `NATS_ADDR` for the repair. Do not publish the test run as
   live data.
3. Compare the closing fills, trade quantities, book snapshots, and replay
   output. Use `tests.test_perpl_position_closed_signal_sampling` for the
   known regression cases.
4. Back up the old files. Replace affected event and snapshot segments
   together. Remove superseded segment references and update object storage
   and Postgres metadata to match the replacement files.
5. Bring the repaired checkpoint up to the live recording boundary, then
   switch the recorder to that state. Do not restart from the old,
   contaminated state.
6. Recompute hourly statistics from the repaired files. Check spread values
   and trade totals before treating the dashboard data as repaired.

Keep both stdout and stderr in the repair log. A failed run must keep its
checkpoint and the full error text so it can resume from the last completed
block range.

### Perpl V1/V2, expiry, and queue repair

- The acquisition filter and decoder accept both V1 and V2
  request/maker/taker logs, with no date switch, so historical ranges can
  cross the upgrade. Recorded mainnet logs of both formats and an offline
  RPC-to-Avro-to-replay recording cover this
  (`tests.test_perpl_book_signal_sampling`).
- Existing Avro files remain readable. Legacy placement expiry is recovered
  from request context where available.
- Missing V2 events, previously discarded expired-order metadata, and exact
  expiry times in empty blocks cannot be restored from those files alone.
  Rebuild affected history from raw chain logs using a separate
  `MARKET_DATA_ROOT` and fresh checkpoint, starting early enough to
  reconstruct the orders present at the requested interval. Do not seed that
  rebuild with a checkpoint that already lost expired orders or missed V2
  events.
- New order-event files include placement expiry and synthetic `OrderExpired`
  records. Resuming an old container with the new schema is rejected
  explicitly; use a separate data root instead of appending incompatible
  records to its header. The reader supports both old and new containers.
- New checkpoints retain expired metadata; old checkpoints deserialize with an
  empty expired-order map.

## Crystal

Experimental: read-only RPC recording and historical replay for
`CRYSTAL.<symbol>`. Needs an RPC with historical `eth_call` pinned by block
hash (EIP-1898) and `eth_getLogs`.

### Configuration

- The recorded instruments file lists market addresses; the recorder reads
  each market's token decimals and scale factor from the router and writes
  them into every segment's header. MON/USDC
  (`0x39fAE95717cfD4bdA22317F1c124660A166b6BEc`) has 18 base decimals, 6
  quote decimals, and scale factor `1000000000000000000000`.
- `CRYSTAL_DISTANCE` limits the ticks searched on each side;
  `CRYSTAL_MAX_LEVELS` limits book depth. Buckets use `interval=1` to preserve individual prices.
- The current contract subtracts distance from the bid tick without an
  overflow check, so keep distance below the current bid tick index. The
  decoder rejects a nonzero best bid with no bid levels.

### Recording

- The router receives all calls and log filters. Book snapshots walk the
  on-chain order queues, so backfills need state for historical blocks.
- Crystal runs on the shared
  [on-chain recorder engine](../../crates/market_data/SPEC.md#on-chain-recording-engine):
  one incremental and one snapshot file per market per UTC-aligned
  `SEGMENT_SECONDS` window (default 900) in both modes, with a book snapshot
  every minute.
- `BATCH_BLOCKS` (default 100; the RPC rejects much larger `eth_getLogs`
  spans) only sets the request size.

Bounded backfill:

```sh
echo '{"instruments": [{"market_address": "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc"}]}' \
  > /tmp/crystal-instruments.json
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/crystal-instruments.json \
RPC_URL=https://your-monad-rpc \
MARKET_DATA_ROOT=/absolute/path/market_data \
START_BLOCK=100000 END_BLOCK=199999 \
cargo run --release -p algo-mm-market-data-recorder --bin crystal_recorder
```

- `END_BLOCK` is inclusive and must already be finalized.
- A bounded run never publishes to the live stream.
- `MARKET_DATA_SEGMENT_SPOOL` is required. Set it to `none` (and register the
  files afterwards) if the per-file uploader would be too slow; leaving it
  unset is an error.
- To split a long backfill into parallel runs whose files join without gaps,
  start each run at the first block of a window and end it at the last block
  of a window.
- The RPC client retries what a provider recovers from on its own: HTTP 429,
  any 5xx, and transport faults, backing off from 250ms to 32s over nine
  attempts with jitter, logged as `rpc <method>: ...; retrying in ...`. A 4xx
  or a JSON-RPC error (`block range too large`, bad params) is not retried,
  because it would fail the same way forever.
- A bounded run that still dies restarts from `START_BLOCK` rather than
  resuming, so prefer follow mode when catching up a long range.

Live recording (follow mode):

- Omit `END_BLOCK`, and set `RPC_WEBSOCKET_URL` (or `CRYSTAL_RPC_WS_URL`) so
  each block is recorded as soon as it is finalized (about 0.65s after
  proposal).
- There is no checkpoint file. Recording resumes by walking the chain at the
  block of the archive's newest book snapshot, keeps the current window in
  memory, and publishes it when the window closes.
- The live stream (`md.crystal.<symbol>.default`, for example
  `md.crystal.monusdc.default`) starts once it has caught up.
- `START_BLOCK` (default: the finalized head) applies only when nothing is
  archived yet; otherwise recording resumes from the archive, even when that
  is behind `START_BLOCK`.

### Archive layout and resuming

- Files are stored under `crystal/incremental/<market_address>/YYYY/MM/DD/`
  and `crystal/snapshot/<market_address>/YYYY/MM/DD/`; see the
  [Crystal recorder spec](../../crates/market_data/SPEC.md#crystal-recorder-behavior).
- Publication does not overwrite existing files. A failed write can leave a
  hidden `.partial` file; inspect it before removing it and retrying.
- With `MARKET_DATA_SEGMENT_SPOOL` set, each published file is announced to
  the segment spool. Spool ingestion names the market from each segment's
  `market_definition` header and registers
  `incremental` and `snapshot` segments for upload.

### Replay and limits

- Use `CRYSTAL.MONUSDC` (or another recorded instrument) with the existing
  historical reader, signal sampling, or simulator. Replay reads the market
  from its segments' headers, else its market directory's sidecar.
- Replay is order-by-order. It seeds each market's per-order book from the
  newest book snapshot at or before the requested start, then applies the
  archived `OrdersUpdated` and `Fill` events after that snapshot's block in
  chain order (`block_number`, then `log_index`), reading each log from only
  the first file that contains it.
- Stored bid sizes are quote units; replay converts them to base units.
- Each `Fill` is one maker fill and replays as a trade against that order.
  The aggregate `Trade` log is dropped, so volume is not counted twice.
- Only CLOB orders are tracked: AMM depth is absent.

### Implementation and validation

- The implementation uses the singleton router ABI in
  [Crystal-Contracts at 0c0ecd7](https://github.com/CrystalExch/Crystal-Contracts/tree/0c0ecd74f87e479a6b9087e5a434aa59092c38b4)
  and the
  [methods reference](https://docs.crystal.exchange/developer-resources/smart-contract-methods/crystal).
- The configured Monad mainnet router is
  `0x508254c838B2e936B0631440c5C6E3AB3a4a98BD`. Its `getMarketByTokens`
  lookup returns MON/USDC market `0x39fAE95717cfD4bdA22317F1c124660A166b6BEc`.
- Read-only RPC checks confirmed chain ID 143, deployed router code, the
  market scale factor, and token decimals. At block 106363482 the block-hash
  book snapshot call and log query succeeded; the book had no resting orders
  and that block had no MON/USDC trade events. The raw response is in
  `tests/fixtures/crystal_monusdc_live_block.json`.

Test coverage:

- Synthetic ABI decoding and a 210-block archive/replay round trip in
  `crates/market_data/src/crystal/tests.rs`.
- A recorded mainnet empty-book response in
  `tests/fixtures/crystal_monusdc_live_block.json`.
- A 2,085-block mainnet archive around the first MON/USDC trade, sampled into
  601 rows by `tests.test_crystal_signal_sampling`.
- A busy ten-minute mainnet archive (1,954 placements, 1,951 cancellations,
  and 51 fills) sampled into 809 rows by
  `tests.test_crystal_event_signal_sampling`.
- A synthetic event fixture, `tests/fixtures/crystal_event_book.json`,
  covering decreases, replacements, deferred order updates, and deep
  liquidity moving into view. It is the oracle for the event decoder's Rust
  tests.

## References

- [Live recording setup](../../crates/market_data/RECORDER_SETUP.md):
  recorder settings and the finalizer and repair tools.
- [Market data storage spec](../../crates/market_data/SPEC.md): on-chain
  recorder storage contracts.
- [Live deployment design](../architecture/live-deployment-design.md#historical-jobs):
  how backfills fit the archive lifecycle.
