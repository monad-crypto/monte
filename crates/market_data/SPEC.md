# Market Data Storage and Replay Specification

This document is the durable implementation contract for the
`algo-mm-market-data` crate: Avro storage layouts, replay semantics, and the
exchange parser/normalization behavior used by the
`algo-mm-market-data-archive` and `algo-mm-market-data-backfill` binaries.
Operational setup for live-only websocket capture is kept in
[LIVE_CAPTURE_SETUP.md](LIVE_CAPTURE_SETUP.md).

Quantity conversion is controlled by
[`config/instrument-metadata.json`](config/instrument-metadata.json), keyed by
canonical instrument. Archives and publisher envelopes retain decoded venue
quantities. Historical replay and live consumers convert book and trade
quantities into underlying units before delivering engine packets; prices and raw
wire fields are preserved. One multiplier applies to all of history. See
[instrument metadata](../../docs/reference/instrument-metadata.md) for the schema,
override configuration, contract values, and stats backfills.

Related documents:

- Live-only writer setup and output path summaries for Binance, Bybit, Lighter,
  OKX, Hyperliquid, and Coinbase live in
  [LIVE_CAPTURE_SETUP.md](LIVE_CAPTURE_SETUP.md).
- Kuru and Perpl sections below describe the chain/RPC writer behavior
  implemented by `algo-mm-market-data-backfill` binaries using schemas and
  helpers from this crate.

## Contents

- [Hyperliquid Public Market Data](#hyperliquid-public-market-data)
- [Coinbase Advanced Trade Public Market Data](#coinbase-advanced-trade-public-market-data)
- [Replay Contract](#replay-contract)
- [Timestamp Basis](#timestamp-basis)
  - [Clock field per venue](#clock-field-per-venue)
- [Kuru Market Data Writer Behavior](#kuru-market-data-writer-behavior)
  - [Purpose](#purpose)
  - [Scope](#scope)
  - [Event Source](#event-source)
  - [Avro Files](#avro-files)
  - [Incremental Event Schema](#incremental-event-schema)
  - [Snapshot Schema](#snapshot-schema)
  - [Live Order Book](#live-order-book)
  - [Snapshot Emission](#snapshot-emission)
  - [File Rotation](#file-rotation)
  - [Persistence and Resume](#persistence-and-resume)
  - [Reorg Handling](#reorg-handling)
  - [Configuration](#configuration)
  - [Consumer Contract](#consumer-contract)
- [Perpl Market Data Writer Behavior](#perpl-market-data-writer-behavior)
  - [Purpose](#purpose-1)
  - [Event Source](#event-source-1)
  - [Avro Files](#avro-files-1)
  - [Order Event Schema](#order-event-schema)
  - [Snapshot Schema](#snapshot-schema-1)
  - [File Rotation](#file-rotation-1)
  - [Persistence and Resume](#persistence-and-resume-1)
  - [Configuration](#configuration-1)
- [Crystal Market Data Writer Behavior](#crystal-market-data-writer-behavior)
  - [Purpose](#purpose-2)
  - [Event Source](#event-source-2)
  - [Avro Files](#avro-files-2)
  - [Snapshots and Seeding](#snapshots-and-seeding)
  - [Persistence and Resume](#persistence-and-resume-2)
  - [Configuration](#configuration-2)
  - [Consumer Contract](#consumer-contract-1)
- [KURU2 Market Data Writer Behavior](#kuru2-market-data-writer-behavior)
  - [Purpose](#purpose-3)
  - [Event Source](#event-source-3)
  - [Avro Files](#avro-files-3)
  - [Seeding and Verification](#seeding-and-verification-1)
  - [Configuration](#configuration-3)
  - [Consumer Contract](#consumer-contract-2)

## Hyperliquid Public Market Data

Hyperliquid support captures public websocket market data for aggregate L2
books and trades. The writer subscribes to all three public feeds for each
configured coin:

- `l2Book`
- `bbo`
- `trades`

The on-disk event stream is written as Avro OCF files under:

```text
data/
  hyperliquid/
    events/
      <coin>/
        YYYY/
          MM/
            DD/
              <segment_start_ns>.avro
              <segment_start_ns>_<segment_end_ns>.avro
```

The authoritative schema is
[schemas/hyperliquid_market_event.avsc](schemas/hyperliquid_market_event.avsc).

Live websocket capture opens the first file with `<segment_start_ns>` equal to
the capture start timestamp. When `SEGMENT_SECONDS` is configured, the writer
cuts over at even interval boundaries measured from the Unix epoch, such as
`:00`, `:15`, `:30` for `SEGMENT_SECONDS=900`, while keeping the websocket
connection open. The first file after process start can therefore be shorter
than the configured interval. Without `SEGMENT_SECONDS`, it cuts over at UTC day
boundaries. Files are created as `<segment_start_ns>.avro`; when a file is
closed, the writer reads the Avro rows and renames it to
`<segment_start_ns>_<segment_end_ns>.avro`, clipped at the writer's stop for
the last file of a run.

`l2Book` rows are full aggregate book snapshots for the levels Hyperliquid
publishes. `bbo` rows are top-of-book corrections between `l2Book` snapshots.
Replay applies each `bbo` atomically to the latest aggregate-book baseline: it
sets the reported best bid/ask levels and removes any stale levels that would
otherwise be better than the reported BBO. This keeps top-of-book signals
consistent between `l2Book` snapshots, but it does not create order-by-order
depth; Hyperliquid's public feed exposes aggregate level size and order count,
not public order ids or per-order quantities.

Trade rows are public trade prints from the `trades` feed. Hyperliquid trade
side codes are normalized as `B`/`Buy` -> `Buy` and `A`/`Sell` -> `Sell`.

## Coinbase Advanced Trade Public Market Data

Coinbase capture uses the Advanced Trade Market Data endpoint.
This is the endpoint selected by the checked-in writer.
The writer subscribes to:

- `level2`
- `market_trades`
- `heartbeats`

The on-disk event stream is written as Avro OCF files under:

```text
data/
  coinbase/
    events/
      <product_id>/
        YYYY/
          MM/
            DD/
              <segment_start_ns>.avro
              <segment_start_ns>_<segment_end_ns>.avro
```

The authoritative schema is
[schemas/coinbase_market_event.avsc](schemas/coinbase_market_event.avsc).

Live websocket capture follows the same segment naming contract as Hyperliquid:
the first segment starts at capture start, configured `SEGMENT_SECONDS` segments
close on even interval boundaries, and closed files are finalized from
`START.avro` to `START_STOP.avro` naming the interval the file covers (see
[Timestamp Basis](#timestamp-basis)).

`snapshot` rows replace the full aggregate L2 book. `l2update` rows apply
Coinbase's `side`/`price_level`/`new_quantity` price-level updates, where
`new_quantity` is the new aggregate quantity at that price and zero removes the
level. Coinbase public `level2` data does not expose order ids or per-order
quantities, so replay uses one synthetic order per aggregate price level when
feeding the common book API.

`Trade` rows are public trade prints from the `market_trades` feed. Coinbase
documents the market-trade `side` field as the maker side, and the
archive preserves that source side.
Replay converts maker side to aggressor side before engine processing.
The live publisher also emits aggressor side.

## Replay Contract

Historical replay is split into two layers:

- `HistoricalMarketDataReader` reads the normalized Avro files for one
  instrument and converts exchange-specific rows into normalized
  `MarketDataPacket` values. A `MarketDataPacket` is a collection of
  `MarketDataUpdate`s that share a single timestamp. Each parser uses one-step
  lookahead in the Avro stream to bundle consecutive same-timestamp rows into
  one packet, so downstream consumers see all updates for a given timestamp as
  an atomic unit and run end-of-packet signal logic once per packet.
- `HistoricalReplayRun` owns a run's feed list and time window, then merges the
  per-feed packet streams before handing packets to `MarketDataEngine`.

Readers preserve record order within each loaded feed window.
CSV SignalDump loads one-minute windows, which can change order across window boundaries.
See [Capture input memory](../../docs/core-workflow/profiling.md#capture-input-memory). When a run includes multiple feeds,
`HistoricalReplayRun` performs the only cross-feed merge: it repeatedly selects
the lowest-timestamp stream head, using the configured feed order to break ties.
This keeps multi-feed historical runs deterministic without changing the
authoritative order of events inside a feed.

## Timestamp Basis

Replay stamps every market-data row with the time the data was received, and
live stamps it the same way, so a strategy sees one ordering in production and
in research. There is one exception: **on-chain venues** (Crystal, Kuru,
KURU2, Perpl, Drake) use the timestamp of the block that contains the event.

The exception is per venue, not per mode: it holds in live as well as replay.
On-chain history is mostly back-generated from the chain rather than captured
live, so for most of it there is no meaningful receive time at all, only
whenever the backfill happened to run. The block is the ordering the chain
itself gives, and it is the only clock a backfilled range and a live feed can
agree on.

Everywhere else, receive time is what a live strategy actually had: exchange
clocks lag, round to the millisecond, and occasionally jump, so ordering by
them puts events in an order no live system ever saw. Live delivers each
packet whenever it arrives, which is that same clock.

### Clock field per venue

| Venue | Clock field | Also archived |
| --- | --- | --- |
| Binance, Bybit, Coinbase, Hyperliquid, Lighter, OKX | `receivedTimestampNs` | `timestampNs`, the exchange's event time |
| Databento | `tsRecvNs` | `tsEventNs` |
| HelloTrade | `timestampNs` | `sourceTimestampNs` |
| Crystal, Kuru, KURU2, Perpl, Drake | `timestampNs`, the block time | — |
| On-chain snapshot streams | `snapshotTimestampNs`, the block time | — |

Two things the field names do not say. Receive time is the capture writer's
own clock for the websocket venues, but for Databento it is `ts_recv` as the
DBN message carries it, which is Databento's gateway rather than our host.
And HelloTrade is off-chain and stores receive time, but under `timestampNs`
rather than `receivedTimestampNs`, the name the on-chain venues use for block
time; its files carry a `timestamp_basis` metadata key saying which it is.

That basis decides three things together, and they have to agree:

- which timestamp a row is filtered and ordered by on replay,
- which one groups rows into a packet, so a packet is one source message
  rather than an arbitrary collection sharing a rounded exchange timestamp,
- which one segments archive files, so a file's name describes the interval
  of the clock replay searches by.

Archive files are named for the interval they cover, not for the rows in
them: `<window_start_ns>_<window_end_ns>`, clipped at the run's start for its
first file and at the writer's stop for its last. A file never claims coverage
it does not have, and consecutive files leave no gap.

Archives written before that was true are named from their last row, and
off-chain ones are named on a clock replay no longer searches by, so a row
inside a replay range can sit in a file whose name falls outside it. File
discovery therefore searches one second either side of the requested range
and leaves it to each reader's own row filter to decide what is in range.
A second is far wider than the worst gap observed in practice, which is
around 200ms.

## Kuru Market Data Writer Behavior

### Purpose

The Kuru writer behavior is implemented by `algo-mm-market-data-backfill`
entrypoints, as a plugin for the shared on-chain capture engine (see
[On-chain Capture Engine](#on-chain-capture-engine)). It:

1. Reads Kuru order book events from Monad JSON-RPC logs.
2. Writes an append-only order-by-order market event feed to disk.
3. Maintains a live in-memory order book. Kuru has no on-chain book to walk,
   so a run with no checkpoint starts empty and fills in from events.
4. Writes full order-by-order book snapshots at one-minute granularity.
5. Re-reads `MARKET_DATA_CONFIG` while running, so markets can be added or
   removed without a restart.

The on-disk format is Avro Object Container Files. Row-level fields that are
constant for an entire file are omitted from the datastore and carried by file
partitioning plus Avro OCF metadata.

### Scope

The Rust program is responsible for:

- Fetching Kuru market logs from an Ethereum-compatible RPC source.
- Decoding `Trade`, `OrderCreated`, and `OrderCanceled` events.
- Applying those events in deterministic chain order.
- Maintaining the current live order book per market.
- Persisting every accepted event to an incremental Avro OCF feed.
- Persisting a complete derived book snapshot once per minute in Avro OCF.
- Resuming from the last processed position without duplicating output.

The writer has two modes. If `END_BLOCK` is set, it is a bounded historical
backfill run and exits after finalizing files through that block. If
`END_BLOCK` is not set, it is a live capture process: it resumes from its
checkpoint, catches up to the latest finalized block, follows `monadNewHeads`
(see [Finalized Block Tracking](#finalized-block-tracking)), and keeps running.
`START_BLOCK` is only valid together with `END_BLOCK`.

In live mode, Avro row appends are queued onto bounded background writer
threads so RPC/websocket ingestion and book reduction do not block on Avro file
I/O. Flush, checkpoint, rotation, and shutdown paths wait for queued appends
before recording file state or finalizing files.

The Rust program is not responsible for:

- Matching orders locally.
- Recovering missing chain events.
  The parser can infer stale-order removals from later prices.
- Writing the redundant batch `OrdersCanceled` event into the default
  incremental feed.

### Event Source

Required event classes:

- `Trade(uint40,address,bool,uint256,uint96,address,address,uint96)`
- `OrderCreated(uint40,address,uint96,uint32,bool)`
- `OrderCanceled(uint40,address,uint32,uint96,bool)`
- `FlipOrderCreated(uint40,uint40,address,uint96,uint32,uint32,bool)`
- `FlippedOrderCreated(uint40,uint40,address,uint96,uint32,uint32,bool)`

`OrdersCanceled(uint40[],address)` may be decoded for diagnostics or consistency
checks, but it should not be persisted in the default incremental feed because
it duplicates the per-order cancellations.

`FlipOrderCreated` and `FlippedOrderCreated` must be normalized to
`OrderCreated` feed rows. The live book order is represented by `orderId`,
`owner`, `size`, `price`, and `isBuy`; `flippedId` and `flippedPrice` describe
the paired flip behavior.
The row preserves these values as `flippedId`, `flippedPriceRaw`, and `flippedPrice`.
`sourceEventType` preserves the original event name.

Events must be processed in canonical chain order:

1. `block_number`
2. `transaction_index`
3. `log_index`

This ordering is canonical for both book mutation and feed output.

### Avro Files

Implemented path layout:

```text
data/
  kuru/
    incremental/
      <market_address>/
        YYYY/
          MM/
            DD/
              <window_start_ns>.avro
              <window_start_ns>_<window_end_ns>.avro
    snapshot/
      <market_address>/
        YYYY/
          MM/
            DD/
              <window_start_ns>.avro
              <window_start_ns>_<window_end_ns>.avro
    checkpoints/
      <writer_run_id>.checkpoint.json
```

Where:

- `<market_address>` is lowercase hex with `0x` prefix
- `YYYY/MM/DD` is derived from the 3-hour window start in UTC
- `<window_start_ns>` is the inclusive 3-hour window start in Unix epoch nanoseconds
- Files are created as `<window_start_ns>.avro`; when a file stops being
  written, the writer reads the Avro rows and renames it to
  `<window_start_ns>_<window_end_ns>.avro`, clipped at the writer's stop for
  the last file of a run
- `<writer_run_id>` identifies the writer run or configured market set

The authoritative Avro schemas are:

- [schemas/kuru_market_event.avsc](schemas/kuru_market_event.avsc)
- [schemas/kuru_orderbook_snapshot.avsc](schemas/kuru_orderbook_snapshot.avsc)

Rows omit fields that are constant for an entire per-market file:

- `schema`
- `marketSymbol`
- `marketAddress`
- `source`

Those values should be conveyed by file partitioning and Avro OCF metadata.

OCF metadata keys:

- `dataset_kind`: `incremental` or `snapshot`
- `market_symbol`: for example `MON/USDC`
- `market_address_hex`: lowercase hex address with `0x` prefix
- `schema_version`: for example `v1`
- `window_start_ns`: inclusive UTC window start in epoch nanoseconds
- `window_end_ns`: exclusive UTC window end in epoch nanoseconds

### Incremental Event Schema

Each incremental row uses:

- one top-level `eventType` enum
- common block/log/timestamp fields
- one event-specific payload union

#### Common Fields

| Field | Type | Notes |
| --- | --- | --- |
| `eventType` | Avro enum | Valid codes are `OrderCreated=1`, `OrderCanceled=2`, `Trade=3`. The schema reserves `0` as `Reserved0`. |
| `sourceEventType` | Avro enum | Original Kuru contract event before normalization: `OrderCreated`, `FlipOrderCreated`, `FlippedOrderCreated`, `OrderCanceled`, or `Trade`. |
| `blockNumber` | `long` | Block number. |
| `transactionIndex` | `long` | Transaction index within the block. |
| `logIndex` | `long` | Log index within the block, across all transactions. This is not the index within the transaction. |
| `timestampNs` | `long` | Unix epoch nanoseconds in UTC. |
| `transactionHash` | `fixed(32)` | 32-byte transaction hash. |
| `payload` | Avro union | One of `OrderCreatedPayload`, `OrderCanceledPayload`, or `TradePayload`. |

#### Event Type Encoding

The Avro schema uses reserved-zero enums so the binary enum indexes match the
requested numeric values:

- `EventType.Reserved0 = 0`
- `EventType.OrderCreated = 1`
- `EventType.OrderCanceled = 2`
- `EventType.Trade = 3`

The same pattern is used for side:

- `Side.Reserved0 = 0`
- `Side.Buy = 1`
- `Side.Sell = 2`

`Reserved0` must never be written in valid persisted rows.

#### OrderCreated Payload

| Field | Type | Notes |
| --- | --- | --- |
| `orderId` | `long` | Order id as a number. |
| `owner` | `fixed(20)` | 20-byte owner address. |
| `side` | Avro enum | `Buy=1`, `Sell=2`. |
| `priceRaw` | `long` | Raw uint32 price. |
| `price` | decimal(scale=6) | Display price formatted with `pricePrecision`. |
| `sizeRaw` | fixed decimal | Raw uint96 size. |
| `size` | decimal(scale=6) | Display size formatted with `sizePrecision`. |
| `flippedId` | `long` | Paired flip order id for `FlipOrderCreated` or `FlippedOrderCreated`; zero for regular `OrderCreated`. |
| `flippedPriceRaw` | `long` | Raw paired flip price for `FlipOrderCreated` or `FlippedOrderCreated`; zero for regular `OrderCreated`. |
| `flippedPrice` | decimal(scale=6) | Display paired flip price formatted with `pricePrecision`; zero for regular `OrderCreated`. |

#### OrderCanceled Payload

`OrderCanceledPayload` stores `orderId`, `owner`, `side`, `priceRaw`, `price`,
`sizeRaw`, and `size`.
It does not contain the creation payload's flip-pair fields.

#### Trade Payload

| Field | Type | Notes |
| --- | --- | --- |
| `orderId` | `long` | Maker order id as a number. |
| `side` | Avro enum | Taker/aggressor side from the source `isBuy` field, `Buy=1` or `Sell=2`. Do not use this field as the resting maker side when reducing the book. |
| `maker` | `fixed(20)` | 20-byte maker address. |
| `taker` | `fixed(20)` | 20-byte taker address. |
| `priceRaw` | fixed decimal | Raw uint256 trade price. |
| `price` | decimal(scale=6) | Display price derived from 18-decimal trade price formatting. |
| `filledSizeRaw` | fixed decimal | Raw uint96 filled size. |
| `filledSize` | decimal(scale=6) | Display filled size formatted with `sizePrecision`. |
| `remainingSizeRaw` | fixed decimal | Raw uint96 remaining maker size. |
| `remainingSize` | decimal(scale=6) | Display remaining size formatted with `sizePrecision`. |
| `notional` | decimal(scale=6) | Display notional. |

`origin` is intentionally omitted from the datastore.

#### Numeric Representation

The datastore should not use JSON strings for numeric values.

Representation rules:

- `orderId` is a numeric `long`.
- raw uint32 values use Avro `long`.
- raw uint96 and uint256 values use Avro decimal logical types with `scale=0`.
- display values use Avro decimal logical types with `scale=6`.

Fixed-width raw types are used where practical:

- uint96 values use `fixed(13)` decimal
- uint256 values use `fixed(33)` decimal

This keeps the datastore compact while preserving exact numeric values.

### Snapshot Schema

The snapshot feed contains the full derived order book once per minute with
order-by-order granularity.

Each row contains:

| Field | Type | Notes |
| --- | --- | --- |
| `snapshotTimestampNs` | `long` | Unix epoch nanoseconds for the minute boundary. |
| `lastBlockNumber` | `["null","long"]` | Last included block number. |
| `lastTransactionHash` | `["null", fixed(32)]` | Last included transaction hash. |
| `lastLogIndex` | `["null","long"]` | Last included log index. |
| `bids` | `array<BookOrder>` | Individual bid orders sorted by descending `priceRaw`, then ascending `orderId`. |
| `asks` | `array<BookOrder>` | Individual ask orders sorted by ascending `priceRaw`, then ascending `orderId`. |

Each `BookOrder` contains:

| Field | Type | Notes |
| --- | --- | --- |
| `orderId` | `long` | Resting order id. |
| `owner` | `fixed(20)` | 20-byte owner address. |
| `priceRaw` | `long` | Raw uint32 price. |
| `price` | decimal(scale=6) | Display price formatted with `pricePrecision`. |
| `sizeRaw` | fixed decimal | Raw uint96 resting order size. |
| `size` | decimal(scale=6) | Display resting order size. |

As with incremental files, per-market constants should live in the file path and
OCF metadata rather than each row.

### Live Order Book

The live book is maintained independently per market.

Each active order is keyed by `(market_address, order_id)`. Active order state
should contain enough information to:

- remove or replace orders by id
- update maker remaining size on `Trade`
- aggregate sizes by `(side, price)`
- emit minute snapshots in canonical order

At minimum that state should include:

- `order_id`
- `owner`
- `side`
- `price_raw`
- `price`
- `size_raw`
- `size`
- `last_block_number`
- `last_transaction_hash`
- `last_log_index`
- `last_timestamp_ns`

#### Applying Events

Before a trade or order creation, remove resting orders that conflict with its price.
Use strict comparisons.
See [Removal of stale Kuru orders](../../docs/architecture/market-update-types.md#removal-of-stale-kuru-orders).

When an `OrderCreated` event is received:

1. Validate required fields.
2. Insert or replace the active order keyed by `(market_address, order_id)`.
3. Update the affected level.
4. Write one incremental `OrderCreated` row.

When a `Trade` event is received:

1. Validate required fields.
2. Look up the maker order by `(market_address, order_id)`.
3. If found, preserve the active order side and price, then update its
   remaining size from `remainingSizeRaw`. The trade payload `side` is the
   taker/aggressor side, not the resting maker side.
4. If the remaining size becomes zero, remove the order from the live book.
5. Update the affected level.
6. Write one incremental `Trade` row.

If a trade references an unknown maker order, the program should still write the
trade row and log the anomaly.

When an `OrderCanceled` event is received:

1. Validate required fields.
2. Look up the active order by `(market_address, order_id)`.
3. If found, remove it from the active order map.
4. Update or remove the affected level.
5. Write one incremental `OrderCanceled` row.

If a cancellation references an unknown order, the program should still write
the cancellation row and log the anomaly.

### Snapshot Emission

Snapshots are emitted on UTC minute boundaries.

A snapshot represents book state after all events processed up to that minute
boundary. If no events are received during a minute, the program should still
write a snapshot so downstream consumers have a regular time series.

### File Rotation

By default, both feed writers rotate files on fixed 3-hour UTC windows aligned
to `00:00`.

Valid windows are:

- `00:00:00Z` to `03:00:00Z`
- `03:00:00Z` to `06:00:00Z`
- `06:00:00Z` to `09:00:00Z`
- `09:00:00Z` to `12:00:00Z`
- `12:00:00Z` to `15:00:00Z`
- `15:00:00Z` to `18:00:00Z`
- `18:00:00Z` to `21:00:00Z`
- `21:00:00Z` to `24:00:00Z`

Assignment rules:

- incremental rows are written to the file whose window contains the event
  `timestampNs`
- snapshot rows are written to the file whose window contains
  `snapshotTimestampNs`

Writers must close the current file and open the next window file when the
window changes. File creation must be idempotent, and appends must preserve
valid Avro OCF output.

This 3-hour partitioning is the intended backfill unit.

When `SEGMENT_SECONDS` is set, that duration replaces the default 3-hour window
and files are aligned to even Unix-epoch segment boundaries.

Late events whose timestamps belong to an earlier 3-hour window are written to
that earlier window file. Book mutation still follows canonical event order.

### Persistence and Resume

The Rust program stores a checkpoint after records are flushed. The checkpoint
contains:

- last processed block number
- last processed transaction index
- last processed log index
- last processed transaction hash
- last snapshot minute emitted per market
- active order state per market
- current Avro file append state per market and dataset, including sync markers

On startup, the program:

1. loads the checkpoint if present
2. reconstructs or reloads the live book state
3. resumes event ingestion from the checkpoint position
4. skips any event at or before the checkpoint position

State reconstruction may come from replaying incremental files or from loading a
persisted book state file. Replay must apply the same canonical ordering and
mutation rules as live ingestion.

Checkpoint writes should be atomic: write to a temporary file, flush it, then
rename it into place.

The checkpoint is a writer-level resume file, not a market data partition. A
single writer process may be responsible for multiple markets, so one
`checkpoint_path` should contain the global ingestion cursor plus the per-market
state needed to resume every configured market. Do not put a market address in
the checkpoint path unless the writer run is intentionally scoped to that one
market.

### Reorg Handling

The writer processes only finalized blocks, so archived and published events
cannot be reorganized away; `CONFIRMATIONS` is ignored.
The writer can retain source block hashes in checkpoint position metadata.
It does not implement automatic checkpoint-hash validation and rewind.

### Finalized Block Tracking

Monad announces each block as `Proposed`, `Voted`, `Finalized` (about 0.65s
after proposal), and `Verified`. The shared tracker
([src/monad_blocks.rs](src/monad_blocks.rs)) subscribes to `monadNewHeads`, and
each `Finalized` notification lets a writer capture through that block with its
usual `eth_getLogs` requests. After a websocket drop it reconnects with backoff
and reads the finalized head over RPC, so missed notifications only delay
capture. Without a websocket URL, or on an endpoint without `monadNewHeads`, it
polls `eth_getBlockByNumber("finalized")`. The tracker also reports proposals
that a competing block replaced at the same height, which are logged as
abandoned. The Kuru, Crystal, and KURU2 writers use it.

After a chain reorganization, inspect affected files and checkpoint state.
Rebuild affected history from a verified boundary in an isolated data root.
Do not treat confirmation depth as automatic repair.

### Configuration

Market selection belongs in the checked-in canonical market data config file:
[config/kuru-market-data.json](config/kuru-market-data.json).

For Kuru:

```json
{
  "markets": [
    {
      "symbol": "MON/USDC",
      "address": "0x065c9d28e428a0db40191a54d33d5b7c71a9c394"
    },
    {
      "symbol": "WETH/USDC",
      "address": "0xa6aFD386135B7D41A6C40C525abC4A1019b0D132"
    }
  ]
}
```

Historical replay reads the checked-in canonical config file directly.

The market data config path is read from `MARKET_DATA_CONFIG` or
`KURU_MARKET_DATA_CONFIG`. Because `MARKET_DATA_CONFIG` is checked first,
supervised multi-writer deployments should avoid setting the generic variable
globally for Kuru. If no config path is set, the writer falls back to
`MARKET_SYMBOL` / `MARKET_ADDRESS`, then to the built-in MON/USDC default.

The environment variable name for the root market data folder is
`MARKET_DATA_ROOT`. `DATA_DIR` is accepted as a legacy fallback. Kuru data is
stored under `MARKET_DATA_ROOT/kuru`.

Runtime controls are not market selection and should be configured separately
from the checked-in market data config:

- `RPC_URL` / `HTTP_RPC_URL`: HTTP JSON-RPC endpoint override.
- `RPC_WEBSOCKET_URL` / `WS_RPC_URL`: websocket endpoint for `monadNewHeads`.
- `START_BLOCK`: first block for a bounded backfill, required with `END_BLOCK`.
  In live mode it is only the fallback when there is no checkpoint; omit it and
  capture starts at the finalized head.
- `END_BLOCK`: final block for a bounded backfill, and must already be
  finalized. When omitted, the writer runs in live mode from its checkpoint.
- `WRITE_START_NS`: optional inclusive persisted timestamp lower bound.
- `WRITE_END_NS`: optional exclusive persisted timestamp upper bound.
- `SEGMENT_SECONDS`: UTC-aligned window for incremental files and snapshots
  (default 900, as for every writer on the engine).
- `MARKET_DATA_CONFIG_REFRESH_SECONDS` / `CONFIG_REFRESH_SECONDS`: optional
  live-mode config-file mtime check interval. Defaults to 60 seconds; set to
  `0` to disable. Changed configs are parsed in a background task, and refresh
  adds newly configured markets to the running writer.
- `AVRO_CODEC`: Avro OCF codec.
- `CHECKPOINT_PATH`: override for the checkpoint path. The default is
  `MARKET_DATA_ROOT/kuru/checkpoints/kuru-market-data.checkpoint.json`.
- `RPC_TIMEOUT_SECS`: HTTP/websocket RPC timeout.
- `CLICKHOUSE_URL`: optional historical log source for bounded backfills.

All timestamps are UTC.

### Consumer Contract

Consumers can reconstruct book state by reading the incremental feed in
canonical order and applying:

- `OrderCreated` as insert or replace
- `Trade` as maker order size update or removal
- `OrderCanceled` as removal

Consumers can initialize faster by loading the latest snapshot at or before a
target time, then applying incremental records after that snapshot’s last event
position.

The snapshot feed is derived from the same in-memory book as the incremental
feed, so both feeds must agree at every snapshot boundary.

## Perpl Market Data Writer Behavior

### Purpose

The Perpl writer behavior is implemented by `algo-mm-market-data-backfill`
entrypoints. It:

1. Reads Perpl exchange events from Monad JSON-RPC logs.
2. Writes an append-only normalized order event feed to disk.
3. Maintains a derived order-by-order book per configured market.
4. Writes full order-by-order book snapshots at one-minute granularity.
5. Resumes from the last processed position without duplicating output.

Like Kuru, Perpl has two modes. If `END_BLOCK` is set, the writer performs a
bounded historical backfill and exits after finalizing files through that block.
If `END_BLOCK` is omitted, it resumes from its checkpoint, catches up to the
confirmed head, subscribes to websocket `newHeads`, and keeps running.
`START_BLOCK` is only valid together with `END_BLOCK`.

In live mode, Avro row appends are queued onto bounded background writer
threads so RPC/websocket ingestion and book reduction do not block on Avro file
I/O. Flush, checkpoint, rotation, and shutdown paths wait for queued appends
before recording file state or finalizing files.

### Event Source

Perpl market selection belongs in
[config/perpl-market-data.json](config/perpl-market-data.json). The config
contains the chain id, the exchange instance address, and the configured market
ids, symbols, price decimals, and size decimals.

The writer fetches logs for the configured exchange instance address and decodes
the Perpl exchange events needed to reconstruct the book and persisted event
feed:

- `OrderRequest` and `OrderRequestV2`
- `OrderPlaced`
- `OrderChanged`
- `OrderCancelled`
- `OrderCancelledByAuthority`
- `MakerOrderFilled` and `MakerOrderFilledV2`
- `TakerOrderFilled` and `TakerOrderFilledV2`
- `ClearingOrder`
- `OrderPostFailed`
- `UnableToCancelOrder`
- `MakerOrderSettlementFailed`
- `OrderBatchCompleted`
- `PositionClosed`

Events are processed in canonical chain order:

1. `block_number`
2. `transaction_index`
3. `log_index`

Within a transaction, `OrderRequest` context is used to normalize later order
events that do not carry the full market/order context on their own.

### Avro Files

Implemented path layout:

```text
data/
  perpl/
    order_events/
      <market_id>/
        YYYY/
          MM/
            DD/
              <window_start_ns>.avro
              <window_start_ns>_<window_end_ns>.avro
    orderbook_snapshots/
      <market_id>/
        YYYY/
          MM/
            DD/
              <window_start_ns>.avro
              <window_start_ns>_<window_end_ns>.avro
    checkpoints/
      perpl.checkpoint.json
```

Where:

- `<market_id>` is the numeric Perpl market id from the config.
- `YYYY/MM/DD` is derived from the window start in UTC.
- `<window_start_ns>` is the inclusive window start in Unix epoch nanoseconds.
- Files are created as `<window_start_ns>.avro`; when a file stops being
  written, the writer reads the Avro rows and renames it to
  `<window_start_ns>_<window_end_ns>.avro`, clipped at the writer's stop for
  the last file of a run.

The authoritative Avro schemas are:

- [schemas/perpl_order_event.avsc](schemas/perpl_order_event.avsc)
- [schemas/perpl_snapshot.avsc](schemas/perpl_snapshot.avsc)

OCF metadata keys:

- `dataset_kind`: `order_events` or `orderbook_snapshots`
- `exchange`: `perpl`
- `market_id`: numeric Perpl market id
- `symbol`: configured market symbol, for example `MONAUSDP`
- `instrument`: canonical replay instrument, for example `PERPL.MONAUSDP`
- `instance_address`: lowercase hex exchange instance address with `0x` prefix
- `schema_version`: for example `v1`
- `window_start_ns`: inclusive UTC window start in epoch nanoseconds
- `window_end_ns`: exclusive UTC window end in epoch nanoseconds

### Order Event Schema

Each order event row uses:

- one top-level `eventType` enum
- common block/log/timestamp fields
- `marketId` and `symbol`
- one event-specific payload union

The persisted event feed includes both book-mutating events and auxiliary order
lifecycle events. Consumers that only need order book state should apply
`OrderPlaced`, `OrderChanged`, `OrderCancelled`,
`OrderCancelledByAuthority`, `MakerOrderFilled`, relevant `ClearingOrder` rows,
`MakerOrderSettlementFailed`, and synthetic `OrderExpired` rows, then treat the other rows as diagnostics or
trade/position context.

`OrderPlaced` persists nullable `expiryBlock`. Legacy placements recover it from
preceding `OrderRequest` context in the same transaction. Auxiliary events still
advance the replay block clock. Old files without explicit expiry records remove
expired depth at the next known block; exact empty-block timing requires rebuilding.

The writer emits synthetic `OrderExpired` records after all real events in the
expiry block, including blocks with no market logs. Their transaction/log indices
are `i64::MAX`. Orders remain executable during their expiry block. Snapshots
before that block retain the order. Expired metadata is excluded from displayed
depth but retained in checkpoints so a later change can recover its side.

Every path reports an expiry as the `OrderExpired` source event type: live
capture, replay of a recorded `OrderExpired` row, and replay pruning of an old
file that has none. The label therefore does not depend on file vintage or on
whether a run is live or historical. Like the other removal types it carries
`order_qty_after` of zero, so consumers that only track depth need no change.
Note that `OrderExpired` is a new live `source_event_type` token, and the live
consumer rejects tokens it does not know: consumers must be rebuilt against this
schema before a writer that emits it is deployed.

Same-price quantity reductions retain FIFO priority; increases and price changes
lose priority. Snapshot, replay, live transport, and simulation preserve this queue
sequence. `ClearingRemainingOrderLockBeyondBalance` is context, not a depth removal.

### Snapshot Schema

The snapshot feed contains the full derived order book once per minute with
order-by-order granularity.

Each snapshot row contains:

- `snapshotTimestampNs`
- `marketId`
- `symbol`
- last included block/log position fields
- `bids`
- `asks`

Each bid/ask order includes `orderId`, `accountId`, `orderType`, raw and display
price, raw and display lot size, optional expiry block, queue sequence, and the
last block/log position that updated the order.

### File Rotation

Perpl uses the same rotation contract as Kuru. By default, files rotate on fixed
3-hour UTC windows aligned to `00:00`. When `SEGMENT_SECONDS` is set, that
duration replaces the default 3-hour window and files are aligned to even
Unix-epoch segment boundaries.

Order event rows are assigned by `timestampNs`; snapshot rows are assigned by
`snapshotTimestampNs`. Book mutation still follows canonical event order, even
when a persisted row's timestamp places it in an earlier window file.

### Persistence and Resume

The Perpl checkpoint contains:

- `next_block`
- per-market `last_snapshot_minute_ns`
- per-market `next_queue_sequence`
- per-market last processed position
- active and expired order metadata per market (expired metadata supports renewal)
- current order-event and snapshot file append state per market, including sync
  markers

Checkpoint writes are atomic: write to a temporary JSON file, flush it, then
rename it into place. The default checkpoint path is
`MARKET_DATA_ROOT/perpl/checkpoints/perpl.checkpoint.json`.

### Configuration

Market selection belongs in the checked-in canonical market data config file:
[config/perpl-market-data.json](config/perpl-market-data.json).

The market data config path is read from `PERPL_MARKET_DATA_CONFIG` or
`MARKET_DATA_CONFIG`. If no config path is set, the writer uses the built-in
default instance address and market list. The configured `instance_address` may
be overridden with `PERPL_INSTANCE_ADDRESS` or `INSTANCE_ADDRESS`.

The environment variable name for the root market data folder is
`MARKET_DATA_ROOT`. `DATA_DIR` is accepted as a legacy fallback. Perpl data is
stored under `MARKET_DATA_ROOT/perpl`.

Runtime controls are not market selection and should be configured separately
from the checked-in market data config:

- `RPC_URL` / `HTTP_RPC_URL`: HTTP JSON-RPC endpoint override.
- `RPC_WEBSOCKET_URL` / `WS_RPC_URL`: websocket endpoint override for live
  wakeups.
- `CONFIRMATIONS`: confirmation depth before logs are processed.
- `START_BLOCK`: first block for a bounded backfill; valid only with
  `END_BLOCK`.
- `END_BLOCK`: final block for a bounded backfill. When omitted, the writer
  runs in live mode from its checkpoint.
- `WRITE_START_NS`: optional inclusive persisted timestamp lower bound.
- `WRITE_END_NS`: optional exclusive persisted timestamp upper bound.
- `SEGMENT_SECONDS`: optional file rotation interval; defaults to 3-hour
  windows.
- `MARKET_DATA_CONFIG_REFRESH_SECONDS` / `CONFIG_REFRESH_SECONDS`: optional
  live-mode config-file mtime check interval. Defaults to 60 seconds; set to
  `0` to disable. Changed configs are parsed in a background task, and refresh
  adds newly configured markets to the running writer.
- `AVRO_CODEC`: Avro OCF codec.
- `CHECKPOINT_PATH`: override for the checkpoint path.
- `RPC_TIMEOUT_SECS`: HTTP/websocket RPC timeout.
- `RPC_LOG_BLOCK_SPAN`: maximum block span per RPC log request.
- `CLICKHOUSE_URL`: optional historical log source for bounded backfills.

All timestamps are UTC.

## On-chain Capture Engine

On-chain venues share one capture loop
([src/onchain/engine.rs](src/onchain/engine.rs)); each venue implements
`OnchainVenue` (log filters, applying a block's logs to its book, snapshots, an
optional chain seed and verification, and an optional market-list poll).
Crystal, Kuru, KURU2, Perpl, and Drake all use it.

- **Markets**: a venue may change its market list at runtime, for example from
  a config watcher, through `poll_markets`. Kuru and Drake do, so markets can
  be added or removed without restarting the writer. The engine asks between blocks,
  never inside one, and keys its per-market buffers by the market's archive
  directory rather than by position, so a list that grows or is reordered
  neither loses rows nor misfiles them. A market that joins partway through a
  window gets a partial first file, named from when it joined, like the first
  window of a run; it is announced on the live feed with a book snapshot. A
  market that leaves keeps its buffered rows until that window is published,
  then drops out.
- **Blocks**: follow mode captures through each finalized block (see
  [Finalized Block Tracking](#finalized-block-tracking)); bounded runs cover
  `[START_BLOCK, END_BLOCK]`, and `END_BLOCK` must be finalized. `END_BLOCK`
  alone decides the mode, the same for every venue: setting it makes the run a
  bounded backfill, omitting it follows. `FOLLOW` is accepted but only has to
  agree, so a value contradicting `END_BLOCK` is rejected rather than silently
  winning. `START_BLOCK` is required with `END_BLOCK`; in follow mode it is
  only the fallback for a first run with nothing archived, and capture starts at
  the finalized head when unset. Each run logs the mode it resolved to. Logs are
  fetched in `BATCH_BLOCKS` requests (default 100) and applied in chain order.
- **Windows**: one file per market per dataset per UTC-aligned
  `SEGMENT_SECONDS` window (default 900), in both modes. Rows are buffered and
  each window's files are published complete and immutable when the first block
  at or after the window end is processed. Files are named
  `<window_start_ns>_<window_end_ns>`, so consecutive files leave no gap; the
  first file of a run starts at its first block (or the window start when that
  block opens the window), and a bounded run's last file ends at `END_BLOCK`
  (or the window end when `END_BLOCK` is the window's last block). A window
  without events still gets an empty incremental file.
- **Snapshots**: one per market per minute, holding the book after the last
  block before the minute boundary and stamped on the minute; a seed snapshot
  opens each run. A venue that bounds which timestamps it persists, through
  `WRITE_START_NS` and `WRITE_END_NS`, may decline a snapshot outside them.
- **Resume**: there is no checkpoint file. A restart recovers the book from
  the archive the writer already wrote, through `OnchainVenue::seed`: the
  newest snapshot at or before the target, with at most the minute of blocks
  after it re-captured. The publish frontier comes from the window file names
  on disk, so a replayed window that was already published is rebuilt in memory
  and not rewritten. Crystal and Drake can also walk the chain when the archive
  has nothing for a market; Perpl cannot, and keeps only its expired-order
  metadata (`perpl/checkpoint/expired_orders.json`), which no snapshot carries.
  KURU2 cannot either, so its first run must start at market deployment.
- **Spool**: every published file is announced to `MARKET_DATA_SEGMENT_SPOOL`.
- **Live feed**: follow mode publishes normalized updates on
  `md.<exchange>.<symbol>.default` (subject tokens are lowercased, as for every
  writer; the envelope payload still carries them uppercased) once it has
  caught up, starting with a full
  book snapshot of every market, then per-block updates and a book snapshot
  every minute. Bounded runs never publish, and a restart's re-fetch of the open
  window is not republished.

## Crystal Market Data Writer Behavior

### Purpose

The Crystal writer behavior is implemented by the `crystal_market_data_writer`
entrypoint, a plugin for the shared on-chain capture engine (see
[On-chain Capture Engine](#on-chain-capture-engine)). It:

1. Reads Crystal exchange events from Monad JSON-RPC logs.
2. Keeps a per-order book with raw on-chain sizes, which feeds both the archive
   and the live feed.
3. Writes one incremental file and one snapshot file per market per UTC-aligned
   `SEGMENT_SECONDS` window, with a book snapshot every minute.
4. Seeds the book by walking the contract's on-chain FIFO order queues, and
   checks it against a walk once per window.
5. Resumes from a checkpoint without losing or duplicating events.

There are two modes. If `END_BLOCK` is set, the writer performs a bounded
historical backfill and exits after that block. Without it the writer resumes
from the checkpoint, catches up to the latest finalized block, captures each
block as soon as it is finalized, and publishes the live feed.

### Event Source

Market selection belongs in the Crystal market data config
(`CRYSTAL_MARKET_DATA_CONFIG`): the `router_address` and, per market, the
`symbol`, contract `address`, `base_decimals`, `quote_decimals`, `scale_factor`,
`distance`, and `max_levels`.

The writer fetches logs for the router address, filtered to each market, and
decodes the two order-by-order events (each carries the affected maker order id):

- `OrdersUpdated` — batched per transaction; each entry is an order place,
  cancel, or size decrease.
- `Fill` — one per maker order consumed by a taker; carries the maker order id,
  the remaining order size, and the fill quantity.

The aggregate `Trade` log is intentionally dropped; per-`Fill` trades carry the
same volume order-by-order. Events are processed in canonical chain order
(`block_number`, then `log_index`). Log requests are chunked to `BATCH_BLOCKS`
blocks because the RPC caps the `eth_getLogs` range.

### Avro Files

Implemented path layout:

```text
data/
  crystal/
    incremental/
      <market_address>/
        YYYY/MM/DD/
          <window_start_ns>_<window_end_ns>.avro
    snapshot/
      <market_address>/
        YYYY/MM/DD/
          <window_start_ns>_<window_end_ns>.avro
    checkpoint/
      engine.json
```

Where:

- `<market_address>` is the lowercase hex market contract address.
- Files follow the engine's window and naming rules: one file per dataset per
  window, consecutive names without gaps, and an empty incremental file for a
  window without events.
- Each snapshot file holds one snapshot per minute: the book after the last block
  before each minute boundary, stamped on the minute.

The authoritative Avro schemas are:

- [schemas/crystal_market_event.avsc](schemas/crystal_market_event.avsc)
- [schemas/crystal_orderbook_snapshot.avsc](schemas/crystal_orderbook_snapshot.avsc)

Sizes are stored as raw venue units (quote-denominated for bids, base-denominated
for asks); the replay layer converts to base units using the market decimals.
Order ids are the on-chain order pointer; cloid orders encode
`(cloid << 41) | userId`, matching the id field in the events. Snapshot orders are
listed by side, price, and queue position.

### Seeding and Verification

The book is seeded by walking each price level's on-chain FIFO queue
(`getPriceLevels` for occupied prices, then `getPriceLevel.fillNext` and each
order's `fillAfter` via `getOrder` / `getOrderByCloid`) at the block before
`START_BLOCK`. The walk asserts that per-order sizes sum to the contract's
aggregate at every level. Every call is pinned to the block hash and retried
with backoff (1s to 16s) when a node answers `Block requested not found`.

At each window boundary the in-memory book is compared with a fresh walk; any
difference is logged and the walk replaces the book, before the checkpoint that
carries it is written. On resume each configured market is matched to its
checkpointed book by address, so reordering markets is harmless and only a
market the checkpoint has no book for is walked; a market dropped from the
config has its book discarded. Replay seeds from the
latest snapshot at or before the requested start (for signal dumps, `init_ts`),
then applies incremental events after that snapshot's block, reading each
`(block_number, log_index)` log from only the first file that contains it.

### Configuration

The market data config path is read from `CRYSTAL_MARKET_DATA_CONFIG`. The
checked-in [config/crystal-market-data.json](config/crystal-market-data.json)
holds the verified MON/USDC market; replay and the segment catalog fall back to
it, mapping `<market_address>` to `CRYSTAL.<symbol>`. Crystal data is stored
under `MARKET_DATA_ROOT/crystal`.

Runtime controls, beyond the engine's (`START_BLOCK`, `END_BLOCK`, `FOLLOW`,
`SEGMENT_SECONDS`, `BATCH_BLOCKS`, `AVRO_CODEC`, `MARKET_DATA_SEGMENT_SPOOL`
(required; `none` to run unregistered on purpose),
`NATS_URL`):

- `CRYSTAL_RPC_HTTP_URL` / `RPC_URL`: HTTP JSON-RPC endpoint. Backfills need an
  archive endpoint that serves historical state for the seed walk.
- `CRYSTAL_RPC_WS_URL` / `RPC_WEBSOCKET_URL`: websocket endpoint for
  `monadNewHeads`.

The live feed publishes on `md.crystal.<symbol>.default`, for example
`md.crystal.monusdc.default`.

### Consumer Contract

Crystal replays as `SourceExchange::Crystal`. `OrdersUpdated` entries become order
add/cancel/decrease updates (generic `OrderBookUpdate`), and each `Fill` becomes a
combined trade-and-order update (`TradeOrderUpdate::Crystal`). Only CLOB orders are
event tracked, so any AMM depth is not represented.

## KURU2 Market Data Writer Behavior

### Purpose

The KURU2 writer behavior is implemented by the `kuru2_market_data_writer`
entrypoint, a plugin for the shared on-chain capture engine (see
[On-chain Capture Engine](#on-chain-capture-engine)). KURU2 is Kuru's
second-generation spot protocol on Monad mainnet (chain 143): separate
contracts, events, and archive from Kuru. The writer:

1. Reads each market's packed book and trade events from Monad JSON-RPC logs.
2. Keeps a per-order book with raw on-chain sizes, plus passive-band depth,
   which feeds both the archive and the live feed.
3. Writes one incremental file and one snapshot file per market per UTC-aligned
   `SEGMENT_SECONDS` window, with a book snapshot every minute.
4. Rebuilds the book from events alone, seeding from the archive's newest
   snapshot, and checks it against `getL2Book` once per window.

There are two modes. If `END_BLOCK` is set, the writer performs a bounded
historical backfill and exits after that block. Without it the writer seeds
from the archive, catches up to the latest finalized block, captures each block
as soon as it is finalized, and publishes the live feed.

### Event Source

Market selection belongs in the KURU2 market data config
(`KURU2_MARKET_DATA_CONFIG`): per market, the `symbol`, OrderBook proxy
`address`, `base_decimals`, `quote_decimals`, `price_precision`,
`size_precision` (a decimal string, since it is a `uint96`), `tick_size`, and
`passive_spread_ticks`. At startup the writer checks every market's scales
against the chain (`getMarketParams`, `quoteTokenDecimals`,
`baseSizeMultiplier`, `passiveSpreadTicks`) and refuses to start on a mismatch,
because a wrong scale would archive every price and size wrongly without any
other symptom.

The writer fetches logs for each market address and decodes three events. The
packed codec in `algo_mm_venues::kuru2::packed` is shared with order entry.

- `BookUpdatesPacked` — one record per order that rests (`BookLive`) or leaves
  the book without trading (`BookDelete`: cancel, replace, self-match cleanup),
  plus `OperationSentinel` records that only report an operation's outcome.
- `TradesPacked` — one record per maker fill, with the maker order's remaining
  size. An active record is the only record of a fill's depth change; a passive
  record is a fill against a passive band.
- `PassiveBandUpdated` — a passive band's new inventory, from which its
  displayed bid at `lowPrice` and ask `passiveSpreadTicks * tickSize` above it
  are recomputed as the contract does.

Records are processed in chain order (`block_number`, `transaction_index`,
`log_index`, then the record's index within its log). A bounded backfill reads
logs from the ClickHouse mirror when `CLICKHOUSE_URL` is set, which has no
`eth_getLogs` range cap.

### Avro Files

Implemented path layout:

```text
data/
  kuru2/
    incremental/
      <market_address>/
        YYYY/MM/DD/
          <window_start_ns>_<window_end_ns>.avro
    snapshot/
      <market_address>/
        YYYY/MM/DD/
          <window_start_ns>_<window_end_ns>.avro
```

Where:

- `<market_address>` is the lowercase hex OrderBook proxy address.
- Files follow the engine's window and naming rules: one file per dataset per
  window, consecutive names without gaps, and an empty incremental file for a
  window without events.
- Each incremental row is one decoded record, sentinels included, with its
  `recordIndex` within the log. Values are raw contract units, so a row
  round-trips to the record exactly.
- Each snapshot holds every resting order, listed by side, price, and queue
  position, and every passive band, after the last block before each minute
  boundary, stamped on the minute.

The authoritative Avro schemas are:

- [schemas/kuru2_market_event.avsc](schemas/kuru2_market_event.avsc)
- [schemas/kuru2_orderbook_snapshot.avsc](schemas/kuru2_orderbook_snapshot.avsc)

### Seeding and Verification

The contract has no per-order book view, so the book cannot be read from the
chain. A fresh archive must start at or before the markets' deployment, where
an empty book is correct: the markets were created at blocks
113639072–113639202 on 15 October 2026, and the production service uses
`START_BLOCK` 113639000. Every later run seeds from the newest archived
snapshot (for a bounded backfill, the newest at or before `START_BLOCK`) and
replays the blocks after it. A market with no snapshot in an otherwise seeded
archive starts empty, with a warning. With no snapshot at all, the writer
refuses a `START_BLOCK` after deployment (or none, which means the head),
since an empty book there would silently miss every resting order; set
`ALLOW_EMPTY_BOOK_START=true` to start empty on purpose. A replay of every event from deployment has matched `getL2Book`'s top
five levels exactly on MON, XAUt0, and EWYx.

Once per window, for blocks under ten minutes old, the top ten levels per side
are compared with `getL2Book` at that block. A difference is logged but cannot
be repaired from an aggregate view; a failed check never stops capture. The
book does not model `minSizeAfterBlock` stale-size caps, which the contract
applies without an event, so an order using one can overstate depth; the first
such order in each market is logged.

Replay seeds from the latest snapshot at or before the requested start, then
applies records after that snapshot's block, reading each
`(block_number, transaction_index, log_index)` log from only the first file
that contains it.

### Configuration

The market data config path is read from `KURU2_MARKET_DATA_CONFIG`, falling
back to `MARKET_DATA_CONFIG`. The checked-in
[config/kuru2-market-data.json](config/kuru2-market-data.json) holds the nine
USDC markets (MON, WETH, cbBTC, XAUt0, NVDAx, SPYx, QQQx, TSLAx, EWYx); replay
and the segment catalog fall back to it, mapping `<market_address>` to
`KURU2.<symbol>`, for example `KURU2.MONUSDC`. KURU2 data is stored under
`MARKET_DATA_ROOT/kuru2`.

Runtime controls, beyond the engine's (`START_BLOCK`, `END_BLOCK`, `FOLLOW`,
`SEGMENT_SECONDS`, `BATCH_BLOCKS`, `AVRO_CODEC`, `MARKET_DATA_SEGMENT_SPOOL`
(required; `none` to run unregistered on purpose),
`NATS_URL`):

- `KURU2_RPC_HTTP_URL` / `RPC_URL`: HTTP JSON-RPC endpoint; defaults to
  `https://rpc.monad.xyz`.
- `KURU2_RPC_WS_URL` / `RPC_WEBSOCKET_URL`: websocket endpoint for
  `monadNewHeads`.
- `CLICKHOUSE_URL`: optional log source for bounded backfills; empty opts out.

Keep `BATCH_BLOCKS` at or below 4096, the engine's block-header cache; a larger
batch skips the header prefetch. 2000 suits a backfill; production follows with
100.

The live feed publishes on `md.kuru2.<symbol>.default`, for example
`md.kuru2.monusdc.default`.

### Consumer Contract

KURU2 replays as `SourceExchange::Kuru2`. A live book record becomes an order
add and a non-live one an order removal (generic `OrderBookUpdate`, as for
Crystal). Each active trade record becomes a combined trade-and-order update
(`TradeOrderUpdate::Kuru2`) carrying the trade id, maker and taker account ids,
and the maker fee; a zero remainder removes the whole order, including any dust
the fill did not cover. A passive trade record is a public trade only, since
its band update already moved the book. Passive depth appears as synthetic
orders `passive-bid-<lowPrice>` and `passive-ask-<lowPrice>`, listed after the
active orders at their level in a snapshot. On the live feed the combined update
is a `Kuru2TradeOrder`, with raw sizes as decimal strings because a `uint96`
can exceed what a JSON number holds exactly.
