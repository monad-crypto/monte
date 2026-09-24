# Data Backfill

Backfill writes normalized historical market data so replay, SignalDump, and
strategy simulation can consume the same format as live capture.

## Contents

- [Entry Points](#entry-points)
- [Common Flow](#common-flow)
- [Fixture Data](#fixture-data)
  - [Kuru fixture example](#kuru-fixture-example)
- [Databento](#databento)
- [Drake](#drake)
- [Perpl](#perpl)
  - [Perpl closing-order repair](#perpl-closing-order-repair)
  - [Perpl V1/V2, expiry, and queue repair](#perpl-v1v2-expiry-and-queue-repair)
- [Crystal](#crystal)
  - [Configuration](#configuration)
  - [Capture](#capture)
  - [Archive layout and resuming](#archive-layout-and-resuming)
  - [Replay and limits](#replay-and-limits)
  - [Implementation and validation](#implementation-and-validation)
- [References](#references)

## Entry Points

| Task | Entry point |
| --- | --- |
| Backfill Databento, Kuru, Perpl, or Drake | `scripts/market_data/backfill.py` |
| Backfill or capture Crystal | `crystal_market_data_writer`; see [Crystal](#crystal) |
| Generate checked-in fixtures | `scripts/market_data/fixture.py` |
| Refresh the catalog | `scripts/market_data/catalog.py` |
| Sync data to object storage | `scripts/market_data/sync.py` |

Writer binaries live under `crates/market_data_archive/src/bin` and
`crates/market_data_backfill/src/bin`. Crystal uses its dedicated writer;
`backfill.py` does not accept `--exchange crystal`.

## Common Flow

1. Write backfill data to an isolated staging root.
2. Use a separate checkpoint for chain backfills.
3. Finalize the output files.
4. Inspect replay and capture output.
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
`seed_snapshot_ns`, `WRITE_START_NS`, and `WRITE_END_NS` passed to the writer.

## Databento

Databento backfill is timestamp-based. It does not use block, RPC, or checkpoint
options. The writer pulls historical `MBP-1` and `Trades` for the configured
symbols, writes the same Avro event schema as live capture, and then uses the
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

The Databento writer requires `DATABENTO_API_KEY`. It also accepts
`DATABENTO_BACKFILL_CHUNK_SECONDS` to bound one API request window and
`DATABENTO_BACKFILL_REQUEST_PAD_SECONDS` to pad API requests before filtering
events back to the exact requested event-time window.

## Drake

For Drake, historical backfill seeds empty order books with historical
`eth_call` at `START_BLOCK - 1` using `getTopNBuyOrders` and
`getTopNSellOrders`. The default depth is the top 200 price levels per side;
set `DRAKE_SNAPSHOT_DEPTH` to adjust it, or to `0` to skip the RPC seed.

## Perpl

Perpl repair procedures depend on which events or state were lost:

- [Closing-order repair](#perpl-closing-order-repair): stale orders left behind
  when closing context logs were omitted.
- [V1/V2, expiry, and queue repair](#perpl-v1v2-expiry-and-queue-repair): missing
  event versions or expired-order metadata.

### Perpl closing-order repair

Perpl capture must request both `PositionClosed` and `OrderBatchCompleted` logs.
For a closing maker order, a `PositionClosed` log one or two log positions before
`MakerOrderFilled` means that the full order is removed. The gap allows a fee
recycle log. Keep the actual trade quantity; set the remaining order quantity to
zero. This matches the [Perpl SDK](https://github.com/PerplFoundation/dex-sdk/blob/5b5be46a3349d719fbb59a08cf3955194bc8dfd8/crates/sdk/src/state/exchange.rs#L2167).

Older capture filters omitted these context logs. Their event files, snapshots,
and checkpoints can retain stale closing orders and produce negative spreads.
A writer update prevents new instances but does not repair stored state.

To repair that history:

1. Run the corrected writer in a separate root with a separate checkpoint.
   Replay from the first contract logs, or from a verified clean checkpoint.
   Use `WRITE_START_NS` to omit output before the required date, while keeping
   the earlier events for book initialization.
2. Unset `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_NATS_URL`, `NATS_URL`, and
   `NATS_ADDR` for the repair. Do not publish the test run as live data.
3. Compare the closing fills, trade quantities, snapshots, and replay output.
   Use `tests.test_perpl_position_closed_capture` for the known regression cases.
4. Back up the old files. Replace affected event and snapshot segments together.
   Remove superseded segment references and update object storage and Postgres
   metadata to match the replacement files.
5. Bring the repaired checkpoint up to the live capture boundary, then switch
   the writer to that state. Do not restart from the old, contaminated state.
6. Recompute hourly statistics from the repaired files. Check spread values and
   trade totals before treating the dashboard data as repaired.

Keep both stdout and stderr in the repair log. A failed run must retain its
checkpoint and the full error text so that it can resume from the last completed
block range.

### Perpl V1/V2, expiry, and queue repair

The acquisition filter and decoder accept both V1 and V2 request/maker/taker
logs, without a date switch. Historical ranges can cross the upgrade. Recorded
mainnet logs of both formats and an offline RPC-to-Avro-to-replay capture cover
this compatibility (`tests.test_perpl_book_capture`).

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

Crystal support is experimental. It provides read-only RPC capture and historical
replay for `CRYSTAL.<symbol>`. The separate
[order-entry adapter](shadow-live.md#crystal-order-entry) supports post-only orders, IOC,
cancellation, and replacement through the execution interface.

### Configuration

Copy `crates/market_data/config/crystal-market-data.json.example` to a local JSON
file. The example contains the verified MON/USDC addresses, 18 base decimals,
6 quote decimals, and scale factor `1000000000000000000000`. For other markets,
confirm addresses, token decimals, and scale factor from the deployed contracts.

`distance` limits the number of ticks searched on each side. `max_levels` limits
book depth. Buckets use `interval=1` to preserve individual prices. The current
contract subtracts distance from the bid tick without an overflow check. Keep
distance below the current bid tick index. The decoder rejects a nonzero best
bid with no bid levels.

### Capture

Use an RPC service with historical `eth_call`, `eth_getLogs` by block hash, and
EIP-1898 block-hash call support. The router receives all calls and log filters.
For historical backfill, set `CLICKHOUSE_URL` in the environment to read block
headers and `OrdersUpdated`, `Fill`, and `Trade` logs in bulk. The writer seeds
all resting price levels once at `START_BLOCK - 1`, then reconstructs closing
books from events. Realtime capture and historical runs without `CLICKHOUSE_URL`
use the same reconstruction, reading incremental logs from RPC instead.

```sh
CRYSTAL_MARKET_DATA_CONFIG=/absolute/path/crystal.json \
CRYSTAL_RPC_HTTP_URL=https://your-monad-rpc \
MARKET_DATA_ROOT=/absolute/path/market_data \
START_BLOCK=100000 END_BLOCK=100999 FOLLOW=false \
cargo run --release -p algo-mm-market-data-archive --bin crystal_market_data_writer
```

Replace the sample block numbers. `END_BLOCK` is inclusive. To continue with new
blocks, set `FOLLOW=true` and omit `END_BLOCK`. Optional settings:

- `CONFIRMATIONS`: default 10; blocks must be this far behind the RPC head.
- `BATCH_BLOCKS`: default 100, maximum 10000.
- `CRYSTAL_BOOK_VERIFY_BLOCKS`: RPC event capture only; default 1000, must be
  positive. Check the reconstructed book against RPC at the first batch boundary
  after this many blocks, and at `END_BLOCK` when specified.

The ClickHouse path applies only to bounded historical runs (`END_BLOCK` set
and `FOLLOW=false`). All event capture requires `START_BLOCK > 0` and historical
RPC support for the seed and validation calls. The seed uses unrestricted-depth
`getPriceLevels` calls on both sides; a truncated snapshot would lose deeper
liquidity that can later become visible. Market tick rules are read from the
market contract at the same block hash.

`OrdersUpdated` supplies placement, cancellation, and decrease quantities.
`Fill` supplies the exact resting quantity consumed, in quote units for bids
and base units for asks. Order updates can be emitted after fills within the
same call, so deltas are combined before publishing each block's closing book.
`Trade` remains the only source of replay trades, avoiding duplicate volume.

For ClickHouse backfills, before publishing each batch, the reconstructed
closing book must match an RPC snapshot pinned to the batch's final block hash.
Missing blocks, invalid log identities, negative liquidity, crossed books, changed indexed hashes, or
an RPC mismatch stop the run before that batch is published. `BATCH_BLOCKS`
controls this validation interval as well as file size; 2000 is a useful
historical setting. Seed and validation calls use `requireCanonical=true`.

#### Realtime capture

Set `FOLLOW=true` and omit `END_BLOCK` to poll confirmed blocks continuously.
Realtime always reads headers and logs from RPC, even when `CLICKHOUSE_URL` is
set. The default `CRYSTAL_BOOK_SOURCE=events` takes one full-depth seed per
market at `START_BLOCK - 1`, then applies `OrdersUpdated` and `Fill` events to
that in-memory book. The seed is pinned to that historical block, not the latest
RPC book. Each restart takes a new seed at its requested starting boundary.

```sh
CRYSTAL_MARKET_DATA_CONFIG=/absolute/path/crystal.json \
CRYSTAL_RPC_HTTP_URL=https://your-monad-rpc \
MARKET_DATA_ROOT=/absolute/path/market_data \
START_BLOCK=101000 FOLLOW=true CRYSTAL_BOOK_VERIFY_BLOCKS=1000 \
cargo run --release -p algo-mm-market-data-archive --bin crystal_market_data_writer
```

Unset `END_BLOCK` in the environment for an unbounded run. Choose `START_BLOCK`
as the block after the last complete archive batch. A fresh capture also requires
an explicit starting block; the writer does not choose the current head for you.

Periodic bounded RPC snapshots validate the reconstructed book; they do not
replace it or reseed it. Validation follows `CRYSTAL_BOOK_VERIFY_BLOCKS`,
independently of small polling batches near the head. A mismatch stops capture
before publishing the current batch. Previously published batches since the
last successful check may need investigation. Parent hashes and timestamps
must remain continuous across batches, and block hashes are rechecked before
publication. A chain change stops capture; it does not automatically rewind.

Set `CRYSTAL_BOOK_SOURCE=snapshots` for an RPC snapshot at every block instead.
This fallback supports both realtime and historical capture. Only the
ClickHouse snapshot fallback uses `CRYSTAL_SNAPSHOT_CONCURRENCY` (default 16,
range 1–128).

All capture modes retain the existing archive format: a closing book and
aggregate Trade logs per block, ordered by block and split at UTC day
boundaries. Event reconstruction generates these book records locally; it does
not fetch a book snapshot for every block. The writer does not repair archives
after a later chain reorganization.

### Archive layout and resuming

Files are stored under `crystal/SYMBOL/YYYY/MM/DD/start_ns_stop_ns.avro`. They
include the market configuration and router address used for capture. Publication
does not overwrite existing files. A failed write can leave a hidden `.partial`
file. Inspect that file before removing it and retrying the batch.

There is no automatic checkpoint. Resume from the block after the last complete
archived batch. With multiple markets, check each market before restart;
publication is per market. Block timestamps have the source header's precision.
Very small batches can have the same timestamp range and filename. The writer
fails on a collision. Use larger batches for capture.

### Replay and limits

Use `CRYSTAL.MONUSDC` (or another configured symbol) with the existing historical
reader, signal dump, or simulator. Pass the config through `market_data_config`
or `CRYSTAL_MARKET_DATA_CONFIG`. The Python market-data catalog recognizes these
files as the `events` channel.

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
- A 1,989-block mainnet archive with populated books and a real trade, sampled
  into 601 rows by `tests.test_crystal_data_capture`.
- A 223-row synthetic capture covering placements, cancellations, decreases,
  replacements, partial/full fills, deferred order updates, and deep liquidity
  moving into view (`tests.test_crystal_event_capture`). Its pre-change book
  snapshots are also the oracle for the event decoder's Rust tests.
- ClickHouse header continuity and log identity checks in
  `crates/market_data/src/crystal/history.rs`.

## References

For on-chain feeds, see the backfill notes in
[Live Deployment Design](../architecture/live-deployment-design.md).
