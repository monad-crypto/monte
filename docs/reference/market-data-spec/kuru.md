# Kuru

The segment format of Kuru (venue `KURU1`, archived as `KURU`), Kuru's first
spot protocol on Monad, for anyone reading or replaying its archive. Read
[On-chain Recording Engine](onchain-engine.md) first for windows, snapshots,
and OCF metadata.

**Kuru is retired.** Its recorder no longer runs, and [KURU2](kuru2.md)
replaced it on the same markets. Its archived segments still replay, so this
page keeps only what reading them needs.

## Contents

- [Avro Files](#avro-files)
- [Events](#events)
- [Incremental Event Schema](#incremental-event-schema)
- [Snapshot Schema](#snapshot-schema)
- [Applying Events](#applying-events)
- [Market Names](#market-names)
- [Consumer Contract](#consumer-contract)

## Avro Files

```text
data/
  kuru/
    incremental/
      <market_address>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
    snapshot/
      <market_address>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
```

- **`<market_address>`** is lowercase hex with a `0x` prefix.
- **`YYYY/MM/DD`** is the segment start in UTC.
- **Schemas:**
  [kuru_market_event.avsc](../../../crates/market_data/schemas/kuru_market_event.avsc)
  and
  [kuru_orderbook_snapshot.avsc](../../../crates/market_data/schemas/kuru_orderbook_snapshot.avsc).
- **Per-file constants are not on rows:** `schema`, `marketSymbol`,
  `marketAddress`, and `source` come from the path and the
  [OCF metadata](onchain-engine.md#ocf-metadata) (`exchange` is `KURU`).

## Events

- **Three row types:** `OrderCreated`, `OrderCanceled`, and `Trade`, in chain
  order (block number, transaction index, log index). That order governs both
  the book and the feed.
- **Flip orders are normalized.** `FlipOrderCreated` and
  `FlippedOrderCreated` become `OrderCreated` rows. The resting order is
  `orderId`, `owner`, `size`, `price`, and `isBuy`; the paired flip is kept as
  `flippedId`, `flippedPriceRaw`, and `flippedPrice`. `sourceEventType` keeps
  the original event name.
- **Batch cancels are not archived.** `OrdersCanceled` duplicates the
  per-order `OrderCanceled` events.

## Incremental Event Schema

Each row has one `eventType`, common block and log fields, and one payload.

### Common Fields

| Field | Type | Notes |
| --- | --- | --- |
| `eventType` | Avro enum | `OrderCreated=1`, `OrderCanceled=2`, `Trade=3`. |
| `sourceEventType` | Avro enum | The original contract event: `OrderCreated`, `FlipOrderCreated`, `FlippedOrderCreated`, `OrderCanceled`, or `Trade`. |
| `blockNumber` | `long` | Block number. |
| `transactionIndex` | `long` | Transaction index within the block. |
| `logIndex` | `long` | Log index within the block, across all transactions, not within the transaction. |
| `timestampNs` | `long` | Unix epoch nanoseconds, UTC. |
| `transactionHash` | `fixed(32)` | 32-byte transaction hash. |
| `payload` | Avro union | `OrderCreatedPayload`, `OrderCanceledPayload`, or `TradePayload`. |

### Enum Encoding

Enums reserve zero so binary indexes match the numeric codes:

- `EventType`: `Reserved0 = 0`, `OrderCreated = 1`, `OrderCanceled = 2`,
  `Trade = 3`.
- `Side`: `Reserved0 = 0`, `Buy = 1`, `Sell = 2`.
- `Reserved0` never appears in a valid row.

### OrderCreated Payload

| Field | Type | Notes |
| --- | --- | --- |
| `orderId` | `long` | Order id. |
| `owner` | `fixed(20)` | 20-byte owner address. |
| `side` | Avro enum | `Buy=1`, `Sell=2`. |
| `priceRaw` | `long` | Raw uint32 price. |
| `price` | decimal(scale=6) | Display price, formatted with `pricePrecision`. |
| `sizeRaw` | fixed decimal | Raw uint96 size. |
| `size` | decimal(scale=6) | Display size, formatted with `sizePrecision`. |
| `flippedId` | `long` | Paired flip order id; zero for a regular `OrderCreated`. |
| `flippedPriceRaw` | `long` | Raw paired flip price; zero for a regular `OrderCreated`. |
| `flippedPrice` | decimal(scale=6) | Display paired flip price; zero for a regular `OrderCreated`. |

### OrderCanceled Payload

`orderId`, `owner`, `side`, `priceRaw`, `price`, `sizeRaw`, and `size`,
without the flip-pair fields.

### Trade Payload

| Field | Type | Notes |
| --- | --- | --- |
| `orderId` | `long` | Maker order id. |
| `side` | Avro enum | Taker side, from the source `isBuy`. Not the resting maker side: do not use it to reduce the book. |
| `maker` | `fixed(20)` | 20-byte maker address. |
| `taker` | `fixed(20)` | 20-byte taker address. |
| `priceRaw` | fixed decimal | Raw uint256 trade price. |
| `price` | decimal(scale=6) | Display price, from 18-decimal formatting. |
| `filledSizeRaw` | fixed decimal | Raw uint96 filled size. |
| `filledSize` | decimal(scale=6) | Display filled size. |
| `remainingSizeRaw` | fixed decimal | Raw uint96 remaining maker size. |
| `remainingSize` | decimal(scale=6) | Display remaining size. |
| `notional` | decimal(scale=6) | Display notional. |

The source event's `origin` is not archived.

### Numeric Representation

No numeric value is a JSON string.

| Value | Avro type |
| --- | --- |
| `orderId` | `long` |
| Raw uint32 | `long` |
| Raw uint96 | decimal, `scale=0`, `fixed(13)` |
| Raw uint256 | decimal, `scale=0`, `fixed(33)` |
| Display values | decimal, `scale=6` |

## Snapshot Schema

The full order-by-order book once per minute.

| Field | Type | Notes |
| --- | --- | --- |
| `snapshotTimestampNs` | `long` | The minute boundary, Unix epoch nanoseconds. |
| `snapshotBlockNumber` | `["null","long"]` | Block the snapshot is valid as of. Null in files written before the field existed. |
| `lastBlockNumber` | `["null","long"]` | Last included block. |
| `lastTransactionHash` | `["null", fixed(32)]` | Last included transaction hash. |
| `lastLogIndex` | `["null","long"]` | Last included log index. |
| `bids` | `array<BookOrder>` | Bid orders by descending `priceRaw`, then ascending `orderId`. |
| `asks` | `array<BookOrder>` | Ask orders by ascending `priceRaw`, then ascending `orderId`. |

Each `BookOrder` has `orderId` (`long`), `owner` (`fixed(20)`), `priceRaw`
(raw uint32 `long`), `price` (decimal, scale 6), `sizeRaw` (raw uint96
resting size), and `size` (decimal, scale 6).

## Applying Events

Orders are keyed by `(market_address, order_id)`.

- **Before a trade or order creation**, remove resting orders that conflict
  with its price, using strict comparisons. See
  [Removal of stale orders and levels](../../architecture/market-update-types.md#removal-of-stale-orders-and-levels).
- **`OrderCreated`:** insert or replace the order, then update its level.
- **`Trade`:** find the maker order, keep its side and price, and set its
  remaining size from `remainingSizeRaw`; at zero, remove it. The payload
  `side` is the taker's, not the maker's.
- **`OrderCanceled`:** remove the order and update or remove its level.
- **Unknown orders:** a trade or cancel naming an order not on the book was
  still archived; the recorder logged it as an anomaly.

## Market Names

- **The rule** is KURU2's, in `crates/venues/src/kuru/definition.rs`: base
  token symbol, quote token symbol, with the zero base token named `MON`
  (`KURU.MONUSDC`, `KURU.XAUT0USDC`). Those archived names read as
  `KURU1.MONUSDC` and `KURU1.XAUT0USDC`.
- **Replay reads the name** from each segment's `market_definition` header,
  or, for the five markets recorded before the header existed, from the
  market directory's sidecar; see
  [market definitions](../../architecture/market-definitions.md#older-segments-sidecars).

## Consumer Contract

- **Rebuild the book** by reading the incremental feed in chain order and
  applying `OrderCreated` as insert or replace, `Trade` as a maker size update
  or removal, and `OrderCanceled` as removal.
- **Start faster** from the latest snapshot at or before the target time,
  applying incremental rows after that snapshot's last event position.
- **The two feeds agree** at every snapshot boundary: both come from the same
  in-memory book.
