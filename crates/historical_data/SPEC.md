# Historical Market Data Writer Specification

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
              <segment_start_ns>_<last_timestamp_ns>.avro
```

The authoritative schema is
[schemas/hyperliquid_market_event.avsc](schemas/hyperliquid_market_event.avsc).

Live websocket capture opens the first file with `<segment_start_ns>` equal to
the capture start timestamp. It cuts over at UTC day boundaries, using the day
boundary as the next segment start. Files are created as
`<segment_start_ns>.avro`; when a file is closed, the writer reads the Avro rows
and renames it to `<segment_start_ns>_<last_timestamp_ns>.avro` when a final row
timestamp exists.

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

Coinbase support captures public Advanced Trade websocket market data. Coinbase
Exchange's unauthenticated `level2` websocket channel now rejects public
subscriptions, so this integration uses the Advanced Trade Market Data endpoint.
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
              <segment_start_ns>_<last_timestamp_ns>.avro
```

The authoritative schema is
[schemas/coinbase_market_event.avsc](schemas/coinbase_market_event.avsc).

Live websocket capture follows the same segment naming contract as Hyperliquid:
the first segment starts at capture start, later segments start at UTC day
boundaries, and closed files are finalized from `START.avro` to
`START_STOP.avro` using the last persisted event timestamp.

`snapshot` rows replace the full aggregate L2 book. `l2update` rows apply
Coinbase's `side`/`price_level`/`new_quantity` price-level updates, where
`new_quantity` is the new aggregate quantity at that price and zero removes the
level. Coinbase public `level2` data does not expose order ids or per-order
quantities, so replay uses one synthetic order per aggregate price level when
feeding the common book API.

`Trade` rows are public trade prints from the `market_trades` feed. Coinbase
documents the market-trade `side` field as the maker side, and the
persisted/replayed trade side keeps that source semantic.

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

The reader must preserve the order stored inside each Avro file and must not
sort packets within one feed. Files are expected to have already been written in
the correct exchange-specific order. When a run includes multiple feeds,
`HistoricalReplayRun` performs the only cross-feed merge: it repeatedly selects
the lowest-timestamp stream head, using the configured feed order to break ties.
This keeps multi-feed historical runs deterministic without changing the
authoritative order of events inside a feed.

# Kuru Historical Market Data Writer Specification

## Purpose

This crate contains the Kuru historical market data writer. It:

1. Reads Kuru order book events from Monad JSON-RPC logs.
2. Writes an append-only order-by-order market event feed to disk.
3. Maintains a live in-memory order book.
4. Writes full order-by-order book snapshots at one-minute granularity.

The on-disk format is Avro Object Container Files. The incremental event field
set should stay aligned with the current prototype, but row-level fields that
are constant for an entire file should be omitted from the datastore.

## Scope

The Rust program is responsible for:

- Fetching Kuru market logs from an Ethereum-compatible RPC source.
- Decoding `Trade`, `OrderCreated`, and `OrderCanceled` events.
- Applying those events in deterministic chain order.
- Maintaining the current live order book per market.
- Persisting every accepted event to an incremental Avro OCF feed.
- Persisting a complete derived book snapshot once per minute in Avro OCF.
- Resuming from the last processed position without duplicating output.

The writer is a historical backpopulation tool by default. `FOLLOW=true` can be
used to continue processing newly confirmed heads after catch-up, but production
live market data fanout belongs to the Market Data Publisher architecture.

The Rust program is not responsible for:

- Matching orders locally.
- Inferring events that are not represented on chain.
- Writing the redundant batch `OrdersCanceled` event into the default
  incremental feed.

## Event Source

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
the paired flip behavior and are not persisted in the normalized row.

Events must be processed in canonical chain order:

1. `block_number`
2. `transaction_index`
3. `log_index`

This ordering is canonical for both book mutation and feed output.

## Avro Files

Recommended path layout:

```text
data/
  kuru/
    incremental/
      <market_address>/
        YYYY/
          MM/
            DD/
              <window_start_ns>.avro
              <window_start_ns>_<last_timestamp_ns>.avro
    snapshot/
      <market_address>/
        YYYY/
          MM/
            DD/
              <window_start_ns>.avro
              <window_start_ns>_<last_timestamp_ns>.avro
    checkpoints/
      <writer_run_id>.checkpoint.json
```

Where:

- `<market_address>` is lowercase hex with `0x` prefix
- `YYYY/MM/DD` is derived from the 3-hour window start in UTC
- `<window_start_ns>` is the inclusive 3-hour window start in Unix epoch nanoseconds
- Files are created as `<window_start_ns>.avro`; when a file stops being
  written, the writer reads the Avro rows and renames it to
  `<window_start_ns>_<last_timestamp_ns>.avro` when a final row timestamp exists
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

Recommended OCF metadata keys:

- `dataset_kind`: `incremental` or `snapshot`
- `market_symbol`: for example `MON/USDC`
- `market_address_hex`: lowercase hex address with `0x` prefix
- `schema_version`: for example `v1`
- `window_start_ns`: inclusive UTC window start in epoch nanoseconds
- `window_end_ns`: exclusive UTC window end in epoch nanoseconds

## Incremental Event Schema

Each incremental row uses:

- one top-level `eventType` enum
- common block/log/timestamp fields
- one event-specific payload union

### Common Fields

| Field | Type | Notes |
| --- | --- | --- |
| `eventType` | Avro enum | Valid codes are `OrderCreated=1`, `OrderCanceled=2`, `Trade=3`. The schema reserves `0` as `Reserved0`. |
| `blockNumber` | `long` | Block number. |
| `transactionIndex` | `long` | Transaction index within the block. |
| `logIndex` | `long` | Log index within the block, across all transactions. This is not the index within the transaction. |
| `timestampNs` | `long` | Unix epoch nanoseconds in UTC. |
| `transactionHash` | `fixed(32)` | 32-byte transaction hash. |
| `payload` | Avro union | One of `OrderCreatedPayload`, `OrderCanceledPayload`, or `TradePayload`. |

### Event Type Encoding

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

### OrderCreated Payload

| Field | Type | Notes |
| --- | --- | --- |
| `orderId` | `long` | Order id as a number. |
| `owner` | `fixed(20)` | 20-byte owner address. |
| `side` | Avro enum | `Buy=1`, `Sell=2`. |
| `priceRaw` | `long` | Raw uint32 price. |
| `price` | decimal(scale=6) | Display price formatted with `pricePrecision`. |
| `sizeRaw` | fixed decimal | Raw uint96 size. |
| `size` | decimal(scale=6) | Display size formatted with `sizePrecision`. |

### OrderCanceled Payload

`OrderCanceledPayload` uses the same field set and types as
`OrderCreatedPayload`.

### Trade Payload

| Field | Type | Notes |
| --- | --- | --- |
| `orderId` | `long` | Maker order id as a number. |
| `side` | Avro enum | Maker order side, `Buy=1` or `Sell=2`. |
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

### Numeric Representation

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

## Snapshot Schema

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

## Live Order Book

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

### Applying Events

When an `OrderCreated` event is received:

1. Validate required fields.
2. Insert or replace the active order keyed by `(market_address, order_id)`.
3. Update the affected level.
4. Write one incremental `OrderCreated` row.

When a `Trade` event is received:

1. Validate required fields.
2. Look up the maker order by `(market_address, order_id)`.
3. If found, update its remaining size from `remainingSizeRaw`.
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

## Snapshot Emission

Snapshots are emitted on UTC minute boundaries.

A snapshot represents book state after all events processed up to that minute
boundary. If no events are received during a minute, the program should still
write a snapshot so downstream consumers have a regular time series.

## 3-Hour File Rotation

Both feed writers rotate files on fixed 3-hour UTC windows aligned to `00:00`.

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

Late events whose timestamps belong to an earlier 3-hour window are written to
that earlier window file. Book mutation still follows canonical event order.

## Persistence and Resume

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

## Reorg Handling

The program should support a configurable confirmation depth.

Recommended behavior:

- process only logs that are at least `N` confirmations deep
- store block hash in the checkpoint when available
- on resume, verify the checkpoint block hash still matches chain state
- if a mismatch is detected, rewind to the last known finalized checkpoint and
  replay from there

If the deployment accepts near-realtime unconfirmed logs, reorg handling must be
documented as best-effort and downstream consumers must tolerate corrections.

## Configuration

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

The environment variable name for the root market data folder remains
`MARKET_DATA_ROOT`. `DATA_DIR` is accepted as a legacy fallback. Kuru data is
stored under `MARKET_DATA_ROOT/kuru`.

Runtime controls such as `CONFIRMATIONS`, `FOLLOW`, `AVRO_CODEC`, and
`CHECKPOINT_PATH` are not market selection and should be configured separately
from the checked-in market data config.

All timestamps are UTC.

## Consumer Contract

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
