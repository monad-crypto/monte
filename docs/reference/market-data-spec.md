# Market Data Storage and Replay Specification

This document is the durable implementation contract for the
`algo-mm-market-data` crate: Avro storage layouts, replay semantics, and the
exchange parser/normalization behavior used by the
`algo-mm-market-data-recorder` and `algo-mm-market-data-backfill` binaries.
Operational setup for live-only websocket recording is kept in
[Recorder Setup](../operations/recorder-setup.md).

Quantity conversion is controlled by
[`config/instrument-metadata.json`](../../crates/market_data/config/instrument-metadata.json), keyed by
canonical instrument. Archives and publisher envelopes retain decoded venue
quantities. Historical replay and live consumers convert book and trade
quantities into underlying units before delivering engine packets; prices and raw
wire fields are preserved. One multiplier applies to all of history. See
[instrument metadata](instrument-metadata.md) for the schema,
override configuration, contract values, and stats backfills.

Related documents:

- Live-only recorder setup and output path summaries for Binance, Bybit, Kraken,
  Lighter, OKX, Hyperliquid, and Coinbase live in
  [Recorder Setup](../operations/recorder-setup.md).
- Kuru and Perpl sections below describe the chain/RPC recorder behavior
  implemented by `algo-mm-market-data-recorder` binaries using schemas and
  helpers from this crate.

## Contents

- [Hyperliquid Public Market Data](#hyperliquid-public-market-data)
- [Coinbase Advanced Trade Public Market Data](#coinbase-advanced-trade-public-market-data)
- [Kraken Spot Public Market Data](#kraken-spot-public-market-data)
- [Replay Contract](#replay-contract)
- [Timestamp Basis](#timestamp-basis)
  - [Clock field per venue](#clock-field-per-venue)
- [Kuru Recorder Behavior](#kuru-recorder-behavior)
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
  - [Finalized Block Tracking](#finalized-block-tracking)
  - [Configuration](#configuration)
  - [Consumer Contract](#consumer-contract)
- [Perpl Recorder Behavior](#perpl-recorder-behavior)
  - [Purpose](#purpose-1)
  - [Event Source](#event-source-1)
  - [Avro Files](#avro-files-1)
  - [Order Event Schema](#order-event-schema)
  - [Snapshot Schema](#snapshot-schema-1)
  - [File Rotation](#file-rotation-1)
  - [Persistence and Resume](#persistence-and-resume-1)
  - [Configuration](#configuration-1)
- [On-chain Recording Engine](#on-chain-recording-engine)
- [Crystal Recorder Behavior](#crystal-recorder-behavior)
  - [Purpose](#purpose-2)
  - [Event Source](#event-source-2)
  - [Avro Files](#avro-files-2)
  - [Seeding and Verification](#seeding-and-verification)
  - [Configuration](#configuration-2)
  - [Consumer Contract](#consumer-contract-1)
- [KURU2 Recorder Behavior](#kuru2-recorder-behavior)
  - [Purpose](#purpose-3)
  - [Event Source](#event-source-3)
  - [Avro Files](#avro-files-3)
  - [Seeding and Verification](#seeding-and-verification-1)
  - [Configuration](#configuration-3)
  - [Consumer Contract](#consumer-contract-2)

## Hyperliquid Public Market Data

Hyperliquid support records public websocket market data for aggregate L2
books and trades. The recorder subscribes to all three public feeds for each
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
[schemas/hyperliquid_market_event.avsc](../../crates/market_data/schemas/hyperliquid_market_event.avsc).

Live websocket recording opens the first file with `<segment_start_ns>` equal to
the recording start timestamp. The recorder cuts over at even `SEGMENT_SECONDS`
boundaries (default 900) measured from the Unix epoch, such as `:00`, `:15`,
`:30`, while keeping the websocket connection open. The first file after
process start can therefore be shorter than the interval. Files are created as
`<segment_start_ns>.avro`; when a file is closed, the recorder renames it to
`<segment_start_ns>_<segment_end_ns>.avro`, ending at the window boundary, or at
the recorder's stop for the last file of a run.

`l2Book` rows are full aggregate book snapshots for the levels Hyperliquid
publishes. `bbo` rows are top-of-book corrections between `l2Book` snapshots.
Hyperliquid pushes `l2Book` on a fixed timer of about 5.4 seconds, the same
for every subscribed coin, while `bbo` arrives about every 130 ms (medians
from a production BTC segment on 2026-10-28: 168 `l2Book` rows and 4,328
`bbo` rows in 15 minutes). Levels below the best bid and ask can therefore be
up to about 5.5 seconds old; use Hyperliquid for top of book and trades, not
for depth.
Replay applies each `bbo` atomically to the latest aggregate-book baseline: it
sets the reported best bid/ask levels and removes any stale levels that would
otherwise be better than the reported BBO. This keeps top-of-book signals
consistent between `l2Book` snapshots, but it does not create order-by-order
depth; Hyperliquid's public feed exposes aggregate level size and order count,
not public order ids or per-order quantities.

Trade rows are public trade prints from the `trades` feed. Hyperliquid trade
side codes are normalized as `B`/`Buy` -> `Buy` and `A`/`Sell` -> `Sell`.

## Coinbase Advanced Trade Public Market Data

Coinbase recording uses the Advanced Trade Market Data endpoint.
This is the endpoint selected by the checked-in recorder.
The recorder subscribes to:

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
[schemas/coinbase_market_event.avsc](../../crates/market_data/schemas/coinbase_market_event.avsc).

Live websocket recording follows the same segment naming contract as Hyperliquid:
the first segment starts at recording start, configured `SEGMENT_SECONDS` segments
close on even interval boundaries, and closed files are finalized from
`START.avro` to `START_STOP.avro` naming the interval the file covers (see
[Timestamp Basis](#timestamp-basis)).

`snapshot` rows replace the full aggregate L2 book. `l2update` rows apply
Coinbase's `side`/`price_level`/`new_quantity` price-level updates, where
`new_quantity` is the new aggregate quantity at that price and zero removes the
level. Coinbase public `level2` data does not expose order ids or per-order
quantities, so replay gives each price level one unnamed aggregate order, as
the live stream does.

`Trade` rows are public trade prints from the `market_trades` feed. Coinbase
documents the market-trade `side` field as the maker side, and the
archive preserves that source side.
Replay converts maker side to aggressor side before engine processing.
The live publisher also emits aggressor side.

## Kraken Spot Public Market Data

Kraken recording uses the public spot websocket v2 endpoint,
`wss://ws.kraken.com/v2`, from `kraken_recorder`, for the pairs its recorded
instruments file lists (see [Recorder Setup](../operations/recorder-setup.md#kraken)).
Kraken's websocket v2 spells Bitcoin `BTC`, so the instrument is
`KRAKEN.BTCUSD` and the archive directory `BTC-USD`; its REST `AssetPairs`
still reports the same pair as `XBT/USD`, which the instrument metadata check
maps. It subscribes to:

- `book` at depth 1000 (`KRAKEN_BOOK_DEPTH` or the config's `book_depth`
  selects 10, 25, 100, 500 or 1000), with a snapshot;
- `trade` without its snapshot of recent trades, which a reconnect would
  otherwise archive a second time.

The on-disk event stream is written as Avro OCF files under:

```text
data/
  kraken/
    events/
      <pair with - for />/          e.g. USDC-USD
        YYYY/
          MM/
            DD/
              <segment_start_ns>.avro
              <segment_start_ns>_<segment_end_ns>.avro
```

The authoritative schema is
[schemas/kraken_market_event.avsc](../../crates/market_data/schemas/kraken_market_event.avsc). The
instrument is `KRAKEN.<symbol>`, `KRAKEN.USDCUSD`.

Kraken numbers no spot book message, so its checksum is the only check that
none was lost. Every book message carries a CRC32 of the ten best asks from
the lowest, then the ten best bids from the highest, each as its price then
its quantity as sent, without the decimal point and leading zeros. The recorder
keeps the book and checks it against that checksum after each message, reading
prices and quantities from the JSON text rather than through a float so the
digits are Kraken's. Each pair's precisions are Kraken's `pair_decimals` and
`lot_decimals`, which the recorder reads from `AssetPairs` at startup and
writes into each segment's `market_definition`; the recorder rejects a value
with more decimals.

- A `Snapshot` row is Kraken's snapshot on subscribe, once it verifies.
- An `L2Update` row is an update that verified: its levels as sent, the new
  aggregate quantity at each price with zero removing the level, then a
  removal for each level that fell outside the subscribed depth, which Kraken
  does not send. USDC/USD rests a few hundred levels and never reaches the
  subscription, so this adds nothing there; BTC/USD and ETH/USD rest at the
  full 1000 a side, where about a third of the messages bring a level in and
  leave the recorder to drop the one it displaced.
- An update that fails its checksum is not archived or published. The
  recorder resubscribes the book and ignores its updates until the new
  snapshot, which resets it. Three mismatches with no verified update between
  them end the recorder with an error.
- Every minute the recorder also writes a `Snapshot` row imaging its verified
  book, stamped with the time it was written, which replay seeds from.
- `Trade` rows carry the taker's side, Kraken's trade id as `tradeId` and
  `sourceSequence`, and its `ordType`. Kraken documents a trade's price as the
  average price of the trade, and one message may batch trades from different
  taker orders.

A Close frame, a request Kraken rejects, or 15 seconds with no message (Kraken
sends a heartbeat every second) ends the recorder with an error, so the
service restarts it; the restart splits the window where data is missing.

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
CSV signal sampling loads one-minute windows, which can change order across window boundaries.
See [Signal sampling input memory](../core-workflow/profiling.md#signal-sampling-input-memory). When a run includes multiple feeds,
`HistoricalReplayRun` performs the only cross-feed merge: it repeatedly selects
the lowest-timestamp stream head, using the configured feed order to break ties.
This keeps multi-feed historical runs deterministic without changing the
authoritative order of events inside a feed.

## Timestamp Basis

This section is the archive-side detail: which field each venue stores, and
how files are segmented and read. For the behavior a strategy sees, laid out
as on-chain versus off-chain across replay and live, see
[Timestamps](../concepts/timestamps.md).

Replay stamps every market-data row with the time the data was received, and
live stamps it the same way, so a strategy sees one ordering in production and
in research. Receive time is what a live strategy actually had: exchange
clocks lag, round to the millisecond, and occasionally jump, so ordering by
them puts events in an order no live system ever saw. Live delivers each
packet whenever it arrives, which is that same clock.

**On-chain venues** (Crystal, Kuru, KURU2, Perpl, Drake) receive time too,
where there is one. A recorder that is following the chain stamps each block
when it receives it, strictly increasing per run, and archives that on every
row of the block as `receivedTimestampNs`; it publishes the block live with the
same time. A block is received about 2 s after its whole-second block time,
since the recorder takes only finalized blocks, so on block time a Kuru packet
would sort ahead of CEX packets live trading saw before it.

Rows recorded while backfilling or catching up after a restart were never
received live, and keep `receivedTimestampNs` null. They replay on block time,
except that once a feed has replayed a receive time, a row without one is held
at or after it, so the feed never steps back. An archive recorded before the
field existed replays on block time exactly as before. See
`replay/receive_time.rs`.

### Clock field per venue

| Venue | Clock field | Also archived |
| --- | --- | --- |
| Binance, Bybit, Coinbase, Hyperliquid, Kraken, Lighter, OKX | `receivedTimestampNs` | `timestampNs`, the exchange's event time |
| Databento | `tsRecvNs` | `tsEventNs` |
| HelloTrade | `timestampNs` | `sourceTimestampNs` |
| Crystal, Kuru, KURU2, Perpl, Drake | `receivedTimestampNs` where not null, else `timestampNs`, the block time | `timestampNs` |
| On-chain snapshot streams | `snapshotTimestampNs`, the block time | — |

Two things the field names do not say. Receive time is the recorder's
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

On-chain venues are the exception to the last two. Their files stay segmented,
and their rows read and filtered, by block time: a restart re-records its open
window from the chain, which gives the same blocks but not the same receive
times. Replay restamps a feed's packets onto receive time after reading them,
splitting a packet whose rows came from blocks received apart (several blocks
share a whole-second block time) into one per block, as live sends them. A
block read for one replay window but received after it ends is carried into
the window it was received in rather than dropped.

Archive files are named for the interval they cover, not for the rows in
them: `<segment_start_ns>_<segment_end_ns>`, clipped at the run's start for its
first file and at the recorder's stop for its last. A file never claims coverage
it does not have, and consecutive files leave no gap.

Archives written before that was true are named from their last row, and
off-chain ones are named on a clock replay no longer searches by, so a row
inside a replay range can sit in a file whose name falls outside it. File
discovery therefore searches one second either side of the requested range
and leaves it to each reader's own row filter to decide what is in range.
A second is far wider than the worst gap observed in practice, which is
around 200ms.

## Kuru Recorder Behavior

Kuru is retired: this recorder no longer runs anywhere, and KURU2 replaced it
on the same markets (see [KURU2 Recorder Behavior](#kuru2-recorder-behavior)).
The contract below still governs the archived Kuru segments that replay today.

### Purpose

The Kuru recorder behavior is implemented by `algo-mm-market-data-recorder`
entrypoints, as a plugin for the shared on-chain recorder engine (see
[On-chain Recording Engine](#on-chain-recording-engine)). It:

1. Reads Kuru order book events from Monad JSON-RPC logs.
2. Writes an append-only order-by-order market event feed to disk.
3. Maintains a live in-memory order book. Kuru has no on-chain book to walk,
   so a run with nothing archived starts empty and fills in from events.
4. Writes full order-by-order book snapshots at one-minute granularity.
5. Re-reads its recorded instruments file while running, so markets can be added or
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

The recorder has two modes. If `END_BLOCK` is set, it is a bounded historical
backfill run and exits after finalizing files through that block. If
`END_BLOCK` is not set, it is a live recording process: it resumes from its
archive, catches up to the latest finalized block, follows `monadNewHeads`
(see [Finalized Block Tracking](#finalized-block-tracking)), and keeps running.
`START_BLOCK` is required with `END_BLOCK`; in live mode it is only the
fallback for a first run with nothing archived.

In both modes rows are buffered in memory and each window's files are published
complete when the window closes (see
[On-chain Recording Engine](#on-chain-recording-engine)).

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
              <segment_start_ns>_<segment_end_ns>.avro
    snapshot/
      <market_address>/
        YYYY/
          MM/
            DD/
              <segment_start_ns>_<segment_end_ns>.avro
```

Where:

- `<market_address>` is lowercase hex with `0x` prefix
- `YYYY/MM/DD` is derived from the segment start in UTC
- Files follow the engine's window and naming rules (see
  [On-chain Recording Engine](#on-chain-recording-engine)): each window's file
  is written complete as `<segment_start_ns>_<segment_end_ns>.avro`

The authoritative Avro schemas are:

- [schemas/kuru_market_event.avsc](../../crates/market_data/schemas/kuru_market_event.avsc)
- [schemas/kuru_orderbook_snapshot.avsc](../../crates/market_data/schemas/kuru_orderbook_snapshot.avsc)

Rows omit fields that are constant for an entire per-market file:

- `schema`
- `marketSymbol`
- `marketAddress`
- `source`

Those values should be conveyed by file partitioning and Avro OCF metadata.

OCF metadata keys (the same for every on-chain venue):

- `exchange`: `KURU`
- `instrument`: canonical instrument ID, for example `KURU.MONUSDC`
- `market`: the market's directory name, here the lowercase hex address
- `schema_version`: `v1`
- `window_start_ns`: inclusive file start in epoch nanoseconds
- `window_end_ns`: exclusive file end in epoch nanoseconds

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
| `snapshotBlockNumber` | `["null","long"]` | Block the snapshot is valid as of; resume replays from the block after it. Null in files written before the field existed. |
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
Use strict comparisons. Publish nothing for the removal: every consumer's feed
removes the same orders itself.
See [Removal of stale orders and levels](../architecture/market-update-types.md#removal-of-stale-orders-and-levels).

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

Files rotate on fixed UTC windows of `SEGMENT_SECONDS` (default 900, so `:00`,
`:15`, `:30`, `:45`), aligned to the Unix epoch. `SEGMENT_SECONDS` must be a
whole number of minutes that divides a day.

Assignment rules:

- incremental rows are written to the file whose window contains the event
  `timestampNs`
- snapshot rows are written to the file whose window contains
  `snapshotTimestampNs`

Each window's files are published once, complete, when the first block at or
after the window end is processed (see
[On-chain Recording Engine](#on-chain-recording-engine)).

This window is also the backfill unit.

### Persistence and Resume

There is no checkpoint file. On startup the recorder recovers each market's
book from its own archive: the newest snapshot at or before the target (for a
bounded backfill, the block before `START_BLOCK`), then replays from the block
after that snapshot's `snapshotBlockNumber`. Windows already on disk are
rebuilt in memory but not rewritten, judged per market and dataset. Each
market's book is read at its own newest snapshot: a run that stopped partway
through publishing a window leaves some markets a window ahead. Replay starts
after the furthest-behind market's block, and a market that is ahead has its
events held back until replay passes its own block, so no book sees a block
twice. The replay then writes the window for exactly the markets missing it.
Replay applies the same canonical ordering and mutation rules as live
ingestion.

### Reorg Handling

The recorder processes only finalized blocks, so archived and published events
cannot be reorganized away; `CONFIRMATIONS` is ignored.
It does not implement automatic reorg detection or rewind.

After a chain reorganization, inspect the affected files and rebuild that
history from a verified boundary in an isolated data root.

### Finalized Block Tracking

Monad announces each block as `Proposed`, `Voted`, `Finalized` (about 0.65s
after proposal), and `Verified`. The shared tracker
([src/monad_blocks.rs](../../crates/market_data/src/monad_blocks.rs)) subscribes to `monadNewHeads`, and
each `Finalized` notification lets a recorder record through that block with its
usual `eth_getLogs` requests. After a websocket drop it reconnects with backoff
and reads the finalized head over RPC, so missed notifications only delay
recording. Without a websocket URL, or on an endpoint without `monadNewHeads`, it
polls `eth_getBlockByNumber("finalized")`. The tracker also reports proposals
that a competing block replaced at the same height, which are logged as
abandoned. Every recorder on the
[On-chain Recording Engine](#on-chain-recording-engine) uses it.

### Configuration

The recorder reads no checked-in config. Its recorded instruments file lists
OrderBook addresses, `{"instruments": [{"market_address": "0x065c..."}]}`,
and the recorder resolves each from its `getMarketParams()` view (scales,
tick size, and both tokens' addresses and decimals) and the tokens'
`symbol()`, and names it by the rule in
`crates/venues/src/kuru/definition.rs`, KURU2's: base token symbol, quote
token symbol, with the zero base token named `MON` (`KURU.MONUSDC`,
`KURU.XAUT0USDC`). It refuses an address with no OrderBook, an address listed
twice, and two markets the rule gives one name. A bounded backfill resolves as
of `START_BLOCK`, or as of `END_BLOCK` for a market deployed after it. Every
segment's header carries the definition under `market_definition`. Replay
names a market from its segments' headers, else, for the five markets recorded
before the header existed, from its market directory's sidecar; see
[market definitions](../architecture/market-definitions.md#older-segments-sidecars).

The root market data folder, `MARKET_DATA_ROOT`, is required. Kuru data is
stored under `MARKET_DATA_ROOT/kuru`.

Runtime controls:

- `RPC_URL` / `HTTP_RPC_URL`: HTTP JSON-RPC endpoint override.
- `RPC_WEBSOCKET_URL` / `WS_RPC_URL`: websocket endpoint for `monadNewHeads`.
- `START_BLOCK`: first block for a bounded backfill, required with `END_BLOCK`.
  In live mode it is only the fallback when nothing is archived; omit it and
  recording starts at the finalized head.
- `END_BLOCK`: final block for a bounded backfill, and must already be
  finalized. When omitted, the recorder runs in live mode from its archive.
- `WRITE_START_NS`: optional inclusive persisted timestamp lower bound.
- `WRITE_END_NS`: optional exclusive persisted timestamp upper bound.
- `SEGMENT_SECONDS`: UTC-aligned window for incremental files and snapshots
  (default 900, as for every recorder on the engine).
- `MARKET_DATA_CONFIG_REFRESH_SECONDS` / `CONFIG_REFRESH_SECONDS`: optional
  live-mode check interval for the recorded instruments file's mtime.
  Defaults to 60 seconds; set to `0` to disable. A changed file is resolved
  again in a background task, and refresh adds newly listed markets to the
  running recorder.
- `BATCH_BLOCKS`: blocks per `eth_getLogs` request (default 100).
- `AVRO_CODEC`: Avro OCF codec.
- `AVRO_ZSTD_LEVEL`: optional zstandard level, 1 to 22 (default 3).
- `MARKET_DATA_SEGMENT_SPOOL`: required; `none` to run unregistered on purpose.
- `MARKET_DATA_RECORDED_INSTRUMENTS`: required; the path of a JSON file,
  `{"instruments": [{"market_address": "0x..."}]}`, listing OrderBook
  addresses.
- `RPC_TIMEOUT_SECS`: HTTP/websocket RPC timeout.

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

## Perpl Recorder Behavior

### Purpose

The Perpl recorder behavior is implemented by `algo-mm-market-data-recorder`
entrypoints. It:

1. Reads Perpl exchange events from Monad JSON-RPC logs.
2. Writes an append-only normalized order event feed to disk.
3. Maintains a derived order-by-order book per configured market.
4. Writes full order-by-order book snapshots at one-minute granularity.
5. Resumes from the last processed position without duplicating output.

Like Kuru, Perpl runs on the shared
[On-chain Recording Engine](#on-chain-recording-engine) and has two modes. If
`END_BLOCK` is set, the recorder performs a bounded historical backfill and
exits after publishing files through that block. If `END_BLOCK` is omitted, it
resumes (see [Persistence and Resume](#persistence-and-resume-1)), catches up to
the finalized head, follows `monadNewHeads` (see
[Finalized Block Tracking](#finalized-block-tracking)), and keeps running.
`START_BLOCK` is required with `END_BLOCK`.

### Event Source

Perpl market selection belongs in the recorded instruments file; see
[Configuration](#configuration-1).

The recorder fetches logs for the configured exchange instance address and decodes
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
              <segment_start_ns>_<segment_end_ns>.avro
    orderbook_snapshots/
      <market_id>/
        YYYY/
          MM/
            DD/
              <segment_start_ns>_<segment_end_ns>.avro
    checkpoint/
      expired_orders.json
```

Where:

- `<market_id>` is the numeric Perpl market id from the config.
- `YYYY/MM/DD` is derived from the segment start in UTC.
- Files follow the engine's window and naming rules: each window's file is
  written complete as `<segment_start_ns>_<segment_end_ns>.avro`.
- `expired_orders.json` holds expired-order metadata (see
  [Persistence and Resume](#persistence-and-resume-1)).

The authoritative Avro schemas are:

- [schemas/perpl_order_event.avsc](../../crates/market_data/schemas/perpl_order_event.avsc)
- [schemas/perpl_snapshot.avsc](../../crates/market_data/schemas/perpl_snapshot.avsc)

OCF metadata keys are the engine's, as for Kuru: `exchange` (`PERPL`),
`instrument` (for example `PERPL.MONAUSDP`), `market` (the numeric market id),
`schema_version`, `window_start_ns`, and `window_end_ns`.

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

The recorder emits synthetic `OrderExpired` records after all real events in the
expiry block, including blocks with no market logs. Their transaction/log indices
are `i64::MAX`. Orders remain executable during their expiry block. Snapshots
before that block retain the order. Expired metadata is excluded from displayed
depth but retained in `expired_orders.json` so a later change can recover its
side.

Every path reports an expiry as the `OrderExpired` source event type: live
recording, replay of a recorded `OrderExpired` row, and replay pruning of an old
file that has none. The label therefore does not depend on file vintage or on
whether a run is live or historical. Like the other removal types it carries
`order_qty_after` of zero, so consumers that only track depth need no change.
Note that `OrderExpired` is a new live `source_event_type` token, and the live
consumer rejects tokens it does not know: consumers must be rebuilt against this
schema before a recorder that emits it is deployed.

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

Perpl uses the same rotation contract as Kuru: fixed UTC windows of
`SEGMENT_SECONDS` (default 900), aligned to the Unix epoch.

Order event rows are assigned by `timestampNs`; snapshot rows are assigned by
`snapshotTimestampNs`.

### Persistence and Resume

There is no checkpoint of the book. By default (`PERPL_SEED_FROM_CHAIN`, on
unless set false) the recorder seeds by walking the contract's order book: a
bounded backfill at the block before `START_BLOCK`, and a live resume at the
block of the archive's newest snapshot. If the walk is off or fails, it seeds
from the archive's newest snapshot instead. A bounded backfill whose walk fails
and whose archive holds nothing refuses to start unless
`ALLOW_EMPTY_BOOK_START=true`.

The one piece of state the archive cannot rebuild is expired-order metadata (a
later change names an expired order without its side or type). It is written to
`MARKET_DATA_ROOT/perpl/checkpoint/expired_orders.json` after each window is
published and loaded into every seeded book.

### Configuration

Its recorded instruments file lists
market IDs, `{"instruments": [{"market_id": 10}]}`, and the recorder resolves
each one on the exchange (`getPerpetualInfo`, and `getExchangeInfo` for the
collateral) and names it by the rule in `crates/venues/src/perpl/definition.rs`:
`<BASE><COLLATERAL>P`, without a relisting's version (`SOL_v2` is
`PERPL.SOLAUSDP`). A paused perpetual is skipped with a warning, so an
asset's retired listing never takes the name of its live one and one paused
market never stops the others recording. Every segment's header carries the
definition under `market_definition`. The exchange is Perpl's mainnet
deployment unless `PERPL_INSTANCE_ADDRESS` or `INSTANCE_ADDRESS` overrides
it. Its segments recorded before the header existed name their market through their
market directory's sidecar, `legacy-market.json` (see
[market definitions](../architecture/market-definitions.md#older-segments-sidecars)),
which replay and the segment catalog read after the header.

The root market data folder, `MARKET_DATA_ROOT`, is required. Perpl data is
stored under `MARKET_DATA_ROOT/perpl`.

Runtime controls:

- `RPC_URL` / `HTTP_RPC_URL`: HTTP JSON-RPC endpoint override.
- `RPC_WEBSOCKET_URL` / `WS_RPC_URL`: websocket endpoint override for live
  wakeups.
- `CONFIRMATIONS`: ignored, and logged as ignored; the recorder follows
  finalized blocks.
- `START_BLOCK`: first block for a bounded backfill, required with `END_BLOCK`.
  In live mode it is only the fallback when nothing is archived.
- `END_BLOCK`: final block for a bounded backfill. When omitted, the recorder
  runs in live mode.
- `WRITE_START_NS`: optional inclusive persisted timestamp lower bound.
- `WRITE_END_NS`: optional exclusive persisted timestamp upper bound.
- `SEGMENT_SECONDS`: optional file rotation interval; defaults to 900.
- `BATCH_BLOCKS`: blocks per log request (default 100).
- `AVRO_CODEC`: Avro OCF codec.
- `AVRO_ZSTD_LEVEL`: optional zstandard level, 1 to 22 (default 3).
- `MARKET_DATA_SEGMENT_SPOOL`: required; `none` to run unregistered on purpose.
- `MARKET_DATA_RECORDED_INSTRUMENTS`: required; the path of a JSON file,
  `{"instruments": [...]}`, listing market IDs.
- `PERPL_SEED_FROM_CHAIN`: set `false` to seed from the archive only.
- `RPC_TIMEOUT_SECS`: HTTP/websocket RPC timeout.
- `CLICKHOUSE_URL`: optional historical log source for bounded backfills.

All timestamps are UTC.

## On-chain Recording Engine

On-chain venues share one recording loop
([src/onchain/engine.rs](../../crates/market_data/src/onchain/engine.rs)); each venue implements
`OnchainVenue` (log filters, applying a block's logs to its book, snapshots, an
optional chain seed and verification, and an optional market-list poll).
Crystal, Kuru, KURU2, Perpl, and Drake all use it.

- **Markets**: a venue may change its market list at runtime, for example from
  a config watcher, through `poll_markets`. Kuru and Drake do, so markets can
  be added or removed without restarting the recorder. The engine asks between blocks,
  never inside one, and keys its per-market buffers by the market's archive
  directory rather than by position, so a list that grows or is reordered
  neither loses rows nor misfiles them. A market that joins partway through a
  window gets a partial first file, named from when it joined, like the first
  window of a run; it is announced on the live stream with a book snapshot. A
  market that leaves keeps its buffered rows until that window is published,
  then drops out.
- **Blocks**: follow mode records through each finalized block (see
  [Finalized Block Tracking](#finalized-block-tracking)); bounded runs cover
  `[START_BLOCK, END_BLOCK]`, and `END_BLOCK` must be finalized. `END_BLOCK`
  alone decides the mode, the same for every venue: setting it makes the run a
  bounded backfill, omitting it follows. `FOLLOW` is accepted but only has to
  agree, so a value contradicting `END_BLOCK` is rejected rather than silently
  winning. `START_BLOCK` is required with `END_BLOCK`; in follow mode it is
  only the fallback for a first run with nothing archived, and recording starts at
  the finalized head when unset. Each run logs the mode it resolved to. Logs are
  fetched in `BATCH_BLOCKS` requests (default 100) and applied in chain order.
- **Windows**: one file per market per stream per UTC-aligned
  `SEGMENT_SECONDS` window (default 900), in both modes. Rows are buffered and
  each window's files are published complete and immutable when the first block
  at or after the window end is processed. Files are named
  `<segment_start_ns>_<segment_end_ns>`, so consecutive files leave no gap; the
  first file of a run starts at its first block (or the window start when that
  block opens the window). A bounded run writes only the windows it closes:
  when `END_BLOCK` falls partway through a window, that window is left
  unwritten, and the next run, live or bounded, records it whole from the
  snapshot before it. A window without events still gets an empty incremental
  file.
- **Snapshots**: one per market per minute, holding the book after the last
  block before the minute boundary and stamped on the minute; a seed snapshot
  opens each run. A venue that bounds which timestamps it persists, through
  `WRITE_START_NS` and `WRITE_END_NS`, may decline a snapshot outside them.
- **Resume**: there is no checkpoint file. A restart recovers the book through
  `OnchainVenue::seed`, usually from the archive the recorder already wrote:
  the newest snapshot at or before the target, with at most the minute of
  blocks after it re-recorded. The publish frontier comes from the window file names
  on disk, per market and dataset, so a replayed window that was already published is
  rebuilt in memory and not rewritten. A run that stopped partway through publishing a
  window, with some markets' files written and others not, has the missing files
  written on the replay. Markets recover independently: each from its own
  newest snapshot, read from the archive or, for Crystal and Perpl, walked on
  the chain at that snapshot's block. `Seed` reports the block each is valid
  as of; recording resumes after the oldest, and the engine passes every
  market still ahead of the current block to `apply_block` as held, so its
  events leave its book alone until recording passes its own block. Each held
  block must lie in a window that market has already published in both
  datasets, since its rows there are never built; an archive where that
  fails, which only editing it by hand leaves, is refused at startup.
  `verify` is skipped while any market is held, as a held book is ahead of
  the block being checked. A market with no snapshot at all joined later and
  starts empty at the resume block. An archive whose newest files end partway
  through a window, as bounded runs used to leave it, is refused at startup, since
  that window would be replayed and the rest of it never written; remove
  those files (and their segment index rows, if not uploaded yet) and the
  window is re-recorded as one file. Kuru and KURU2 seed only from the
  archive; KURU2's first run must therefore start at market deployment.
  Crystal always walks the chain, each market at its own newest snapshot
  block (or every market at the block before `START_BLOCK` for a backfill). Perpl walks the chain by
  default and falls back to the archive, and also keeps its expired-order
  metadata (`perpl/checkpoint/expired_orders.json`), which no snapshot carries.
  Drake walks the chain only for a backfill whose archive has nothing.
- **Spool**: every published file is announced to `MARKET_DATA_SEGMENT_SPOOL`.
- **Live stream**: follow mode publishes normalized updates on
  `md.<exchange>.<symbol>.default` (subject tokens are lowercased, as for every
  recorder; the envelope payload still carries them uppercased) once it has
  caught up, starting with a full
  book snapshot of every market, then per-block updates and a book snapshot
  every minute. Bounded runs never publish, and a restart's re-fetch of the open
  window is not republished.

## Crystal Recorder Behavior

### Purpose

The Crystal recorder behavior is implemented by the `crystal_recorder`
entrypoint, a plugin for the shared on-chain recorder engine (see
[On-chain Recording Engine](#on-chain-recording-engine)). It:

1. Reads Crystal exchange events from Monad JSON-RPC logs.
2. Keeps a per-order book with raw on-chain sizes, which feeds both the archive
   and the live stream.
3. Writes one incremental file and one snapshot file per market per UTC-aligned
   `SEGMENT_SECONDS` window, with a book snapshot every minute.
4. Seeds the book by walking the contract's on-chain FIFO order queues, and
   checks it against a walk once per window.
5. Resumes without losing or duplicating events, by walking each market's
   book at the block of its own newest archived snapshot.

There are two modes. If `END_BLOCK` is set, the recorder performs a bounded
historical backfill and exits after that block. Without it the recorder resumes
from the archive, catches up to the latest finalized block, records each
block as soon as it is finalized, and publishes the live stream.

### Event Source

The recorded instruments file selects markets by address; the recorder reads
each market's tokens and scale factor from the router (see
[Configuration](#configuration-2)).

The recorder fetches logs for the router address, filtered to each market, and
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
          <segment_start_ns>_<segment_end_ns>.avro
    snapshot/
      <market_address>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
```

Where:

- `<market_address>` is the lowercase hex market contract address.
- Files follow the engine's window and naming rules: one file per stream per
  window, consecutive names without gaps, and an empty incremental file for a
  window without events.
- Each snapshot file holds one snapshot per minute: the book after the last block
  before each minute boundary, stamped on the minute.

The authoritative Avro schemas are:

- [schemas/crystal_market_event.avsc](../../crates/market_data/schemas/crystal_market_event.avsc)
- [schemas/crystal_orderbook_snapshot.avsc](../../crates/market_data/schemas/crystal_orderbook_snapshot.avsc)

Sizes are stored as raw venue units (quote-denominated for bids, base-denominated
for asks); the replay layer converts to base units using the market decimals.
Order ids are the on-chain order pointer; cloid orders encode
`(cloid << 41) | userId`, matching the id field in the events. Snapshot orders are
listed by side, price, and queue position.

### Seeding and Verification

The book is seeded by walking each price level's on-chain FIFO queue
(`getPriceLevels` for occupied prices, then `getPriceLevel.fillNext` and each
order's `fillAfter` via `getOrder` / `getOrderByCloid`): for a bounded backfill
at the block before `START_BLOCK`, and on a live resume each market at the
block of its own newest archived snapshot, which the engine holds a market
that is ahead back through. With nothing archived, a live run starts empty. The walk asserts that per-order sizes sum to the contract's
aggregate at every level. Every call is pinned to the block hash and retried
with backoff (1s to 16s) when a node answers `Block requested not found`.

At each window boundary the in-memory book is compared with a fresh walk; any
difference is logged and the walk replaces the book before the window is
published, so the next window's first snapshot carries the repair. Replay
seeds from the
latest snapshot at or before the requested start (for signal sampling, `init_ts`),
then applies incremental events after that snapshot's block, reading each
`(block_number, log_index)` log from only the first file that contains it.

### Configuration

Its recorded instruments file lists
market addresses, `{"instruments": [{"market_address": "0x39fA..."}]}`, and
the recorder resolves each on the router (`getMarket`, the tokens' `symbol()`
and `decimals()`) and names it by the rule in
`crates/venues/src/crystal/definition.rs`: base token symbol, quote token
symbol, with the router's wrapped native token (`weth()`) named `MON`. Every
segment's header carries the definition under `market_definition`. The
router is Crystal's mainnet router unless `CRYSTAL_ROUTER_ADDRESS` overrides
it. Its segments recorded before the header existed name their market through their
market directory's sidecar, `legacy-market.json` (see
[market definitions](../architecture/market-definitions.md#older-segments-sidecars)),
which replay and the segment catalog read after the header. Crystal data is stored under
`MARKET_DATA_ROOT/crystal`.

Runtime controls, beyond the engine's (`START_BLOCK`, `END_BLOCK`, `FOLLOW`,
`SEGMENT_SECONDS`, `BATCH_BLOCKS`, `AVRO_CODEC`, `AVRO_ZSTD_LEVEL`,
`MARKET_DATA_SEGMENT_SPOOL`
(required; `none` to run unregistered on purpose),
`MARKET_DATA_RECORDED_INSTRUMENTS`
(required; the path of a JSON file listing market addresses),
`NATS_URL`):

- `CRYSTAL_DISTANCE`, `CRYSTAL_MAX_LEVELS`: how far the book walk reads, in
  ticks from the best price and in levels per side; both default to 100.
- `CRYSTAL_RPC_HTTP_URL` / `RPC_URL`: HTTP JSON-RPC endpoint. Backfills need an
  archive endpoint that serves historical state for the seed walk.
- `CRYSTAL_RPC_WS_URL` / `RPC_WEBSOCKET_URL`: websocket endpoint for
  `monadNewHeads`.
- `CLICKHOUSE_URL`: optional log source for bounded backfills; empty opts out.

The live stream publishes on `md.crystal.<symbol>.default`, for example
`md.crystal.monusdc.default`.

### Consumer Contract

Crystal replays as `SourceExchange::Crystal`. `OrdersUpdated` entries become order
add/cancel/decrease updates (generic `OrderBookUpdate`), and each `Fill` becomes a
combined trade-and-order update (`TradeOrderUpdate::Crystal`). Only CLOB orders are
event tracked, so any AMM depth is not represented.

## KURU2 Recorder Behavior

### Purpose

The KURU2 recorder behavior is implemented by the `kuru2_recorder`
entrypoint, a plugin for the shared on-chain recorder engine (see
[On-chain Recording Engine](#on-chain-recording-engine)). KURU2 is Kuru's
second-generation spot protocol on Monad mainnet (chain 143): separate
contracts, events, and archive from Kuru. The recorder:

1. Reads each market's packed book and trade events from Monad JSON-RPC logs.
2. Keeps a per-order book with raw on-chain sizes, plus passive-band depth,
   which feeds both the archive and the live stream.
3. Writes one incremental file and one snapshot file per market per UTC-aligned
   `SEGMENT_SECONDS` window, with a book snapshot every minute.
4. Rebuilds the book from events alone, seeding from the archive's newest
   snapshot, and checks it against `getL2Book` once per window.

There are two modes. If `END_BLOCK` is set, the recorder performs a bounded
historical backfill and exits after that block. Without it the recorder seeds
from the archive, catches up to the latest finalized block, records each block
as soon as it is finalized, and publishes the live stream.

### Event Source

The recorded instruments file selects markets by OrderBook address. At
startup the recorder reads every market's scales from the chain
(`getMarketParams`, `baseSizeMultiplier`, `passiveSpreadTicks`, and the
tokens' `decimals()`, checked against `quoteTokenDecimals`) rather than from a
config, and refuses a market whose `baseSizeMultiplier` and `size_precision`
do not make one base unit, because a wrong scale would archive every price and
size wrongly without any other symptom. `size_precision` is a decimal string
in the definition, since it is a `uint96`.

The recorder fetches logs for each market address and decodes three events. The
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
          <segment_start_ns>_<segment_end_ns>.avro
    snapshot/
      <market_address>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
```

Where:

- `<market_address>` is the lowercase hex OrderBook proxy address.
- Files follow the engine's window and naming rules: one file per stream per
  window, consecutive names without gaps, and an empty incremental file for a
  window without events.
- Each incremental row is one decoded record, sentinels included, with its
  `recordIndex` within the log. Values are raw contract units, so a row
  round-trips to the record exactly.
- Each snapshot holds every resting order, listed by side, price, and queue
  position, and every passive band, after the last block before each minute
  boundary, stamped on the minute.

The authoritative Avro schemas are:

- [schemas/kuru2_market_event.avsc](../../crates/market_data/schemas/kuru2_market_event.avsc)
- [schemas/kuru2_orderbook_snapshot.avsc](../../crates/market_data/schemas/kuru2_orderbook_snapshot.avsc)

### Seeding and Verification

The contract has no per-order book view, so the book cannot be read from the
chain. A fresh archive must start at or before the markets' deployment, where
an empty book is correct: the markets were created at blocks
113639072–113639202 on 15 October 2026, and the production service uses
`START_BLOCK` 113639000. ANTx came later, at block 123023539 on 17 November
2026; an archive started before then has no ANTx snapshot, so backfill that
market from its deployment before recording it live. Every later run seeds from the newest archived
snapshot (for a bounded backfill, the newest at or before `START_BLOCK`) and
replays the blocks after it. A market with no snapshot in an otherwise seeded
archive starts empty, with a warning. With no snapshot at all, the recorder
refuses a `START_BLOCK` after deployment (or none, which means the head),
since an empty book there would silently miss every resting order; set
`ALLOW_EMPTY_BOOK_START=true` to start empty on purpose. A replay of every event from deployment has matched `getL2Book`'s top
five levels exactly on MON, XAUt0, and EWYx.

Once per window, for blocks under ten minutes old, the top ten levels per side
are compared with `getL2Book` at that block. A difference is logged but cannot
be repaired from an aggregate view; a failed check never stops recording. The
book does not model `minSizeAfterBlock` stale-size caps, which the contract
applies without an event, so an order using one can overstate depth; the first
such order in each market is logged.

Replay seeds from the latest snapshot at or before the requested start, then
applies records after that snapshot's block, reading each
`(block_number, transaction_index, log_index)` log from only the first file
that contains it.

### Configuration

Its recorded instruments file lists
OrderBook addresses, `{"instruments": [{"market_address": "0xc9dE..."}]}`,
and the recorder resolves each from its views (`getMarketParams`,
`baseSizeMultiplier`, `passiveSpreadTicks`, `baseToken`, `quoteToken`, and the
tokens' `symbol()` and `decimals()`) and names it by the rule in
`crates/venues/src/kuru2/definition.rs`: base token symbol, quote token
symbol, with the zero base token named `MON` (`KURU2.MONUSDC`,
`KURU2.XAUT0USDC`). A bounded backfill resolves as of `START_BLOCK`, or as of
`END_BLOCK` for a market deployed after `START_BLOCK`, which is how a fresh
archive starting before deployment resolves its markets. Every segment's
header carries the definition under `market_definition`, including the tick
size and passive spread replay needs for passive bands. The ten USDC
markets recorded before the header existed (MON, WETH, cbBTC, XAUt0, NVDAx,
SPYx, QQQx, TSLAx, EWYx, ANTx) name theirs, with the units replay needs,
through their market directory's sidecar, `legacy-market.json` (see
[market definitions](../architecture/market-definitions.md#older-segments-sidecars)),
which replay and the segment catalog read after the header. KURU2 data is
stored under `MARKET_DATA_ROOT/kuru2`.

Runtime controls, beyond the engine's (`START_BLOCK`, `END_BLOCK`, `FOLLOW`,
`SEGMENT_SECONDS`, `BATCH_BLOCKS`, `AVRO_CODEC`, `AVRO_ZSTD_LEVEL`,
`MARKET_DATA_SEGMENT_SPOOL`
(required; `none` to run unregistered on purpose),
`MARKET_DATA_RECORDED_INSTRUMENTS`
(required; the path of a JSON file listing market addresses),
`NATS_URL`):

- `KURU2_RPC_HTTP_URL` / `RPC_URL`: HTTP JSON-RPC endpoint; defaults to
  `https://rpc.monad.xyz`.
- `KURU2_RPC_WS_URL` / `RPC_WEBSOCKET_URL`: websocket endpoint for
  `monadNewHeads`.
- `CLICKHOUSE_URL`: optional log source for bounded backfills; empty opts out.

Keep `BATCH_BLOCKS` at or below 4096, the engine's block-header cache; a larger
batch skips the header prefetch. 2000 suits a backfill; production follows with
100.

The live stream publishes on `md.kuru2.<symbol>.default`, for example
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
active orders at their level in a snapshot. On the live stream the combined update
is a `Kuru2TradeOrder`, with raw sizes as decimal strings because a `uint96`
can exceed what a JSON number holds exactly.
