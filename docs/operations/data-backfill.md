# Data Backfill

Backfill writes normalized historical market data so replay, signal sampling, and
strategy simulation can consume the same format as live recording.

## Contents

- [Entry Points](#entry-points)
- [Common Flow](#common-flow)
- [Fixture Data](#fixture-data)
  - [Kuru fixture example](#kuru-fixture-example)
- [Databento](#databento)
- [Drake](#drake)
- [Perpl](#perpl)
  - [Perpl closing-order repair](#perpl-closing-order-repair)
  - [Perpl parallel backfill from an on-chain book walk](#perpl-parallel-backfill-from-an-on-chain-book-walk)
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
| Backfill or recording Crystal | `crystal_recorder`; see [Crystal](#crystal) |
| Generate checked-in fixtures | `scripts/market_data/fixture.py` |
| Refresh the catalog | `scripts/market_data/catalog.py` |
| Sync data to object storage | `scripts/market_data/sync.py` |

Recorder binaries live under `crates/market_data_recorder/src/bin` and
`crates/market_data_backfill/src/bin`. Crystal uses its dedicated recorder;
`backfill.py` does not accept `--exchange crystal`.

## Common Flow

1. Write backfill data to an isolated staging root.
2. Use a separate checkpoint for chain backfills.
3. Finalize the output files.
4. Inspect replay and recording output.
5. Promote the verified files into `MARKET_DATA_ROOT`.
6. Update metadata and upload the finalized files.

The backfill supervisor manages staging, finalization, and promotion.
Use its `plan` command to inspect paths before `run`.

## Fixture Data

Use `scripts/market_data/fixture.py` when creating checked-in Kuru, Perpl, or Drake
market-data fixtures for replay, Signal Viewer, or strategy-simulation tests.
The fixture command takes the requested test window, writes the last minute
snapshot strictly before the requested start, then writes all incremental events
after that seed snapshot through a small post-window pad. Replay warmup is
handled by the seed checkpoint or replay start block; the full warmup horizon is
not persisted into the checked-in fixture.

By default, the fixture recipe:

- stores from the seed snapshot minute before `start` through `end + 60s`
- sets `SEGMENT_SECONDS=900` so generated files use 15-minute segments
- requires `--seed-checkpoint` or `--replay-start-block`, avoiding cold books
- supports `--exchange kuru`, `--exchange perpl`, and `--exchange drake`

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

Change `plan` to `run` to generate the fixture. Choose a replay start block or
seed checkpoint that is early enough to warm the in-memory book before the seed
snapshot is written. Fixture generation writes from `seed_snapshot_ns` minus
`--start-padding-seconds`, which defaults to 10 seconds so order-book replay has
the incremental tail needed to position the snapshot in the event stream. The
command reports the requested start/end separately from the persisted
`seed_snapshot_ns`, `WRITE_START_NS`, and `WRITE_END_NS` passed to the recorder.

## Databento

Databento backfill is timestamp-based. It does not use block, RPC, or checkpoint
options. The recorder pulls historical `MBP-1` and `Trades` for the configured
symbols, writes the same Avro event schema as live recording, and then uses the
shared finalize, promote, catalog, and upload flow.

Example:

```bash
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange databento \
  --start 2026-09-18T14:30:00Z \
  --end 2026-09-18T14:31:00Z \
  --market-data-root /data/market_data \
  --config crates/market_data/config/databento-market-data.json \
  --segment-seconds 900
```

The Databento recorder requires `DATABENTO_API_KEY`. It also accepts
`DATABENTO_BACKFILL_CHUNK_SECONDS` to bound one API request window and
`DATABENTO_BACKFILL_REQUEST_PAD_SECONDS` to pad API requests before filtering
events back to the exact requested event-time window.

## Drake

For Drake, a backfill first tries to recover each book from the archive: the
newest snapshot at or before the requested start, which holds every resting
order. Only a market the archive has nothing for falls back to a chain walk,
a historical `eth_call` at `START_BLOCK - 1` using `getTopNBuyOrders` and
`getTopNSellOrders`. That walk is depth-limited, which is why it is the
fallback: the default is the top 200 price levels per side; set
`DRAKE_SNAPSHOT_DEPTH` to adjust it, or to `0` to skip the walk entirely and
start from an empty book.

## Perpl

Perpl repair procedures depend on which events or state were lost:

- [Closing-order repair](#perpl-closing-order-repair): stale orders left behind
  when closing context logs were omitted.
- [V1/V2, expiry, and queue repair](#perpl-v1v2-expiry-and-queue-repair): missing
  event versions or expired-order metadata.
- [Parallel backfill from an on-chain book walk](#perpl-parallel-backfill-from-an-on-chain-book-walk):
  recording independent block ranges at the same time.

### Perpl closing-order repair

Perpl recording must request both `PositionClosed` and `OrderBatchCompleted` logs.
For a closing maker order, a `PositionClosed` log one or two log positions before
`MakerOrderFilled` means that the full order is removed. The gap allows a fee
recycle log. Keep the actual trade quantity; set the remaining order quantity to
zero. This matches the [Perpl SDK](https://github.com/PerplFoundation/dex-sdk/blob/5b5be46a3349d719fbb59a08cf3955194bc8dfd8/crates/sdk/src/state/exchange.rs#L2167).

Older recording filters omitted these context logs. Their event files, snapshots,
and checkpoints can retain stale closing orders and produce negative spreads.
A recorder update prevents new instances but does not repair stored state.

To repair that history:

1. Run the corrected recorder in a separate root with a separate checkpoint.
   Replay from the first contract logs, or from a verified clean checkpoint.
   Use `WRITE_START_NS` to omit output before the required date, while keeping
   the earlier events for book initialization.
2. Set `MARKET_DATA_SEGMENT_SPOOL=none`, and unset `MARKET_DATA_NATS_URL`,
   `NATS_URL`, and `NATS_ADDR` for the repair. Do not publish the test run as
   live data.
3. Compare the closing fills, trade quantities, snapshots, and replay output.
   Use `tests.test_perpl_position_closed_signal_sampling` for the known regression cases.
4. Back up the old files. Replace affected event and snapshot segments together.
   Remove superseded segment references and update object storage and Postgres
   metadata to match the replacement files.
5. Bring the repaired checkpoint up to the live recording boundary, then switch
   the recorder to that state. Do not restart from the old, contaminated state.
6. Recompute hourly statistics from the repaired files. Check spread values and
   trade totals before treating the dashboard data as repaired.

Keep both stdout and stderr in the repair log. A failed run must retain its
checkpoint and the full error text so that it can resume from the last completed
block range.

### Perpl parallel backfill from an on-chain book walk

A bounded Perpl backfill (`START_BLOCK` with `END_BLOCK`) seeds its book by
walking the contract at `START_BLOCK - 1`, so it needs nothing recorded before
it. Independent block ranges can therefore be recorded at the same time. As
with Crystal, start each run at the first block of a window and end it at the
last block of a window, so the files join without gaps.

The walk enumerates occupied price levels with `getNextPriceAboveWithOrders`,
pages each level's FIFO queue with `getOrdersAtPriceLevel`, and checks the
order count against `getOrderIdIndex`. A walk that does not reproduce that
count fails rather than seeding a short book. Orders past their expiry block
still rest on chain, so the seed prunes them the way the end of a block does.

The walk needs `eth_call` state at `START_BLOCK - 1`, and names that block by
number. That is sound because the recorder only ever reads finalized blocks —
follow mode records up to `finalized_after`, a bounded run asserts its
`END_BLOCK` is finalized — and a finalized number names one block. The walk
checks that invariant itself and refuses a block past the finalized head.

Pinning by block hash (EIP-1898) would not add anything, because the hash
comes from the same node the call goes to: it closes only a reorg between
reading the header and making the call, which finality already rules out. It
would cost reach, because nodes index hashes for far less time than they keep
state — `rpc-mainnet.monadinfra.com` indexes about 56 days of hashes but
serves state for all of Perpl's history.

**An archive RPC is still required.** `rpc.monad.xyz` holds roughly 1.6M
blocks of state, about six days, so it can only walk recent blocks. The Perpl
instance was deployed at block **54,773,010** (2026-02-11); an archive RPC
serves state from before that through the head, so any Perpl window can be
walked.

A chunk whose seed block is before the deploy block logs

```
PERPL: the exchange is not deployed at block <n>; seeding every market with
the empty book it had there
```

and seeds empty, which is what the book actually was. Expect that line for
the first chunk of a full regeneration and nowhere else.

On `rpc.monad.xyz` a walk older than about six days fails and falls back to
the archive:

```
PERPL: walking the book at block <n> failed, falling back to the archive: ...
```

which makes the run sequential again. Treat that line as a failure of the
parallel plan, not a warning.

Live recording (no `END_BLOCK`) walks too, at the block its newest archived
snapshot names. Only the resume *point* comes from the archive, because only
the archive knows which blocks are already recorded — walking at the head
would skip everything between there and where recording stopped. The book at
that point is read from the chain, so a restart heals a wrong book instead of
carrying it forward; re-seeding from the snapshot's own orders is how the
makers a failed settlement removed survived every restart from May 2026 until
they were found.

A recorder with no `RPC_URL` state to walk, or one whose newest snapshot
predates `snapshotBlockNumber` and so names no block, reads the archived book
as before.

Cost, measured against mainnet: one walk is about two `eth_call`s per occupied
price level. BTC, the deepest market, took 546 calls and 25s serially on the
public RPC; the smaller markets take 60-95 calls each. That is a per-run
startup cost, paid once per parallel chunk.

The walk is validated live by three ignored tests:

```bash
PERPL_RPC_HTTP_URL=<archive rpc> \
  cargo test -p algo-mm-market-data perpl::seed -- --ignored --nocapture
```

`walking_the_chain_reproduces_the_books_order_count` checks a walk against
`getOrderIdIndex` and that the pruned book is uncrossed.
`an_unfinalized_block_is_refused` checks the invariant that lets a block be
named by number. `a_walked_book_plus_its_logs_is_the_later_walk` walks at one
block, applies
every block after it through the recorder's own reducer, and asserts the
result equals an independent walk at the later block. That equality is the
premise parallel backfill rests on. Set `PERPL_SEED_TEST_BLOCK` to run it
over historical state rather than near the head, which is what a backfill of
old data walks:

```bash
PERPL_RPC_HTTP_URL=<archive rpc> PERPL_SEED_TEST_BLOCK=79515828 \
  cargo test -p algo-mm-market-data perpl::seed::tests::a_walked_book \
  -- --ignored --nocapture
```

Because the walk reads the contract rather than the archive, it also audits
recorded data: the book it returns at a block should match the snapshot the
recorder wrote there. The walk at block 79,515,828 gives a BTC best bid of
60937.0 and best ask of 60942.4, which is what
`perpl_btcausdp_bbo_2026-06-06_140846_140855.csv` holds for that block.

### Perpl V1/V2, expiry, and queue repair

The acquisition filter and decoder accept both V1 and V2 request/maker/taker
logs, without a date switch. Historical ranges can cross the upgrade. Recorded
mainnet logs of both formats and an offline RPC-to-Avro-to-replay recording cover
this compatibility (`tests.test_perpl_book_signal_sampling`).

Existing Avro files remain readable. Legacy placement expiry is recovered from
request context where available, but missing V2 events, previously discarded
expired-order metadata, and exact expiry times in empty blocks cannot be restored
from those files alone. Rebuild affected history from raw chain logs using a
separate `MARKET_DATA_ROOT` and fresh checkpoint, starting early enough to reconstruct
the orders present at the requested interval. Do not seed that rebuild with a
checkpoint that already lost expired orders or missed V2 events.

New order-event files include placement expiry and synthetic `OrderExpired`
records. Resuming an old container with the new schema is rejected explicitly;
use a separate data root instead of appending incompatible records to its header.
The reader supports both old and new containers. New checkpoints retain expired
metadata; old checkpoints deserialize with an empty expired-order map.

## Crystal

Crystal support is experimental. It provides read-only RPC recording and historical
replay for `CRYSTAL.<symbol>`.

### Configuration

`crates/market_data/config/crystal-market-data.json` is the checked-in config.
It contains the verified MON/USDC addresses, 18 base decimals, 6 quote decimals,
and scale factor `1000000000000000000000`. For other markets, confirm addresses,
token decimals, and scale factor from the deployed contracts.

`distance` limits the number of ticks searched on each side. `max_levels` limits
book depth. Buckets use `interval=1` to preserve individual prices. The current
contract subtracts distance from the bid tick without an overflow check. Keep
distance below the current bid tick index. The decoder rejects a nonzero best
bid with no bid levels.

### Recording

Use an RPC service with historical `eth_call` pinned by block hash (EIP-1898) and
`eth_getLogs`. The router receives all calls and log filters. Snapshots walk the
on-chain order queues, so backfills need state for historical blocks.

Crystal runs on the shared
[on-chain recorder engine](../../crates/market_data/SPEC.md#on-chain-recording-engine):
one incremental and one snapshot file per market per UTC-aligned
`SEGMENT_SECONDS` window (default 900) in both modes, with a book snapshot every
minute. `BATCH_BLOCKS` (default 100; the RPC rejects much larger `eth_getLogs`
spans) only sets the request size.

Bounded backfill:

```sh
CRYSTAL_MARKET_DATA_CONFIG=crates/market_data/config/crystal-market-data.json \
RPC_URL=https://your-monad-rpc \
MARKET_DATA_ROOT=/absolute/path/market_data \
START_BLOCK=100000 END_BLOCK=199999 \
cargo run --release -p algo-mm-market-data-recorder --bin crystal_recorder
```

The RPC client retries what a provider recovers from on its own: HTTP 429 and
any 5xx, plus transport faults, backing off from 250ms to 32s over nine
attempts with jitter. Retries are logged as `rpc <method>: ...; retrying in
...`. A 4xx or a JSON-RPC error (`block range too large`, bad params) is not
retried, because it would fail the same way forever. A bounded run that still
dies restarts from `START_BLOCK` rather than resuming, so prefer follow mode
when catching up a long range.

`END_BLOCK` is inclusive and must already be finalized. A bounded run seeds its
book with an on-chain walk at the block before `START_BLOCK`, never publishes to
the live feed, and does not read or write the follow-mode checkpoint, so set
`MARKET_DATA_SEGMENT_SPOOL=none` and register the files afterwards if the
per-file uploader would be too slow. The variable is required, so `none` is how
a run says it means to go unregistered; leaving it unset is an error. To split a long backfill into parallel runs
whose files join without gaps, start each run at the first block of a window and
end it at the last block of a window.

Live recording: omit `END_BLOCK`, and set `RPC_WEBSOCKET_URL`
(or `CRYSTAL_RPC_WS_URL`) so each block is recorded as soon as it is finalized
(about 0.65s after proposal). Recording resumes from `crystal/checkpoint/engine.json`,
keeps the current window in memory, and publishes it when the window closes;
the live feed (`md.crystal.<symbol>.default`, for example
`md.crystal.monusdc.default`) starts once it has caught up.
`START_BLOCK` applies only when there is no checkpoint, or when it is later than
the checkpoint, in which case recording restarts there with a new seed.

### Archive layout and resuming

Files are stored under `crystal/incremental/<market_address>/YYYY/MM/DD/` and
`crystal/snapshot/<market_address>/YYYY/MM/DD/`; see the
[Crystal recorder spec](../../crates/market_data/SPEC.md#crystal-recorder-behavior).
Publication does not overwrite existing files. A failed write can leave a hidden
`.partial` file. Inspect that file before removing it and retrying.

With `MARKET_DATA_SEGMENT_SPOOL` set, each published file is announced to the
segment spool. Spool ingestion maps the market address to `CRYSTAL.<symbol>`
through the checked-in config and registers `incremental` and `snapshot` segments
for upload.

### Replay and limits

Use `CRYSTAL.MONUSDC` (or another configured symbol) with the existing historical
reader, signal sampling, or simulator. Replay uses `market_data_config`, then
`CRYSTAL_MARKET_DATA_CONFIG`, then the checked-in config.

Replay checks the archived router, market, decimals, scale, and depth settings
against the supplied config. It rejects block gaps, overlapping records, time
regressions, duplicate trades, and mismatched log identities. It groups equal
timestamps into one packet. It emits a block's trades before its closing book
snapshot, so the closing snapshot is not exposed before those trades.

Book snapshots contain resting CLOB liquidity only, bounded by distance and
depth. Bid quantities are converted from quote units to base units. Synthetic
AMM levels, order IDs, queue positions, and intrablock book changes are absent.

Trade events contain aggregate taker transfers. Replay price is quote transfer
divided by base transfer, after token scaling. This includes fees and can include
AMM execution. It is not an individual fill price. `Fill` events are not also
emitted as trades, to prevent duplicate volume. Do not use this feed for research
that requires individual execution prices or exact intrablock book state.

### Implementation and validation

The implementation uses the singleton router ABI in
[Crystal-Contracts at 0c0ecd7](https://github.com/CrystalExch/Crystal-Contracts/tree/0c0ecd74f87e479a6b9087e5a434aa59092c38b4) and the
[methods reference](https://docs.crystal.exchange/developer-resources/smart-contract-methods/crystal).
The configured Monad mainnet router is
`0x508254c838B2e936B0631440c5C6E3AB3a4a98BD`.
Its `getMarketByTokens` lookup returns MON/USDC market
`0x39fAE95717cfD4bdA22317F1c124660A166b6BEc`. Read-only RPC checks confirmed
chain ID 143, deployed router code, the market scale factor, and token decimals.
At block 106363482, the block-hash snapshot call and log query succeeded. The
snapshot had no resting orders, and that block had no MON/USDC trade events.
The raw response is in `tests/fixtures/crystal_monusdc_live_block.json`.

The test coverage includes:

- Synthetic ABI decoding and a 210-block archive/replay round trip in
  `crates/market_data/src/crystal/tests.rs`.
- A recorded mainnet empty-book response in
  `tests/fixtures/crystal_monusdc_live_block.json`.
- A 2,085-block mainnet archive around the first MON/USDC trade, sampled into
  601 rows by `tests.test_crystal_signal_sampling`.
- A busy ten-minute mainnet archive (1,954 placements, 1,951 cancellations, and
  51 fills) sampled into 809 rows by `tests.test_crystal_event_signal_sampling`.
- A synthetic event fixture, `tests/fixtures/crystal_event_book.json`, covering
  decreases, replacements, deferred order updates, and deep liquidity moving
  into view. It is the oracle for the event decoder's Rust tests.

## References

For on-chain feeds, see the backfill notes in
[Live Deployment Design](../architecture/live-deployment-design.md).
