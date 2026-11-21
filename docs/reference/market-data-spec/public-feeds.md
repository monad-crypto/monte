# Public Websocket Feeds

How the Hyperliquid, Coinbase, and Kraken recorders lay out their segments and
how replay normalizes their rows. Read the
[spec overview](README.md) first for the replay contract and clocks. Each
venue's recorder settings are in
[Recorder Setup](../../operations/recorder-setup/README.md).

## Contents

- [Shared Layout](#shared-layout)
- [Hyperliquid Public Market Data](#hyperliquid-public-market-data)
- [Coinbase Advanced Trade Public Market Data](#coinbase-advanced-trade-public-market-data)
- [Kraken Spot Public Market Data](#kraken-spot-public-market-data)

## Shared Layout

All three write one event stream as Avro OCF files:

```text
data/
  <venue>/
    events/
      <market>/            hyperliquid: <coin>; coinbase: <product_id>;
        YYYY/                kraken: <pair with - for />, e.g. USDC-USD
          MM/
            DD/
              <segment_start_ns>.avro
              <segment_start_ns>_<segment_end_ns>.avro
```

- **The first segment** of a run starts at the recording start.
- **Later segments** cut over at even `SEGMENT_SECONDS` boundaries (default
  900) from the Unix epoch, such as `:00`, `:15`, `:30`, without closing the
  websocket. So the first file after a start can be shorter than the interval.
- **Naming:** a file is created as `<segment_start_ns>.avro` and renamed to
  `<segment_start_ns>_<segment_end_ns>.avro` when closed, ending at the window
  boundary or, for a run's last file, at the recorder's stop. See
  [File names and discovery](README.md#file-names-and-discovery).

| Venue | Schema |
| --- | --- |
| Hyperliquid | [hyperliquid_market_event.avsc](../../../crates/market_data/schemas/hyperliquid_market_event.avsc) |
| Coinbase | [coinbase_market_event.avsc](../../../crates/market_data/schemas/coinbase_market_event.avsc) |
| Kraken | [kraken_market_event.avsc](../../../crates/market_data/schemas/kraken_market_event.avsc) |

## Hyperliquid Public Market Data

The recorder subscribes to three public feeds per configured coin: `l2Book`,
`bbo`, and `trades`.

- **`l2Book` rows** are full aggregate book snapshots for the levels
  Hyperliquid publishes.
- **`bbo` rows** are top-of-book corrections between `l2Book` snapshots.
- **Depth is stale.** `l2Book` arrives on a fixed timer of about 5.4 s, the
  same for every coin, while `bbo` arrives about every 130 ms (medians from a
  production BTC segment on 2026-10-28: 168 `l2Book` and 4,328 `bbo` rows in
  15 minutes). Levels below the best bid and ask can be up to about 5.5 s
  old: use Hyperliquid for top of book and trades, not depth.
- **Replay applies each `bbo` atomically** to the latest `l2Book` baseline: it
  sets the reported best levels and removes stale levels better than them.
  Top-of-book signals stay consistent between snapshots.
- **No order-by-order depth.** The public feed exposes aggregate level size
  and order count, not order ids or per-order quantities.
- **Trade rows** are prints from `trades`. Side codes normalize as
  `B`/`Buy` -> `Buy` and `A`/`Sell` -> `Sell`.

## Coinbase Advanced Trade Public Market Data

The recorder uses the Advanced Trade Market Data endpoint and subscribes to
`level2`, `market_trades`, and `heartbeats`.

- **`snapshot` rows** replace the full aggregate L2 book.
- **`l2update` rows** apply `side`/`price_level`/`new_quantity` updates:
  `new_quantity` is the new aggregate quantity at that price, and zero removes
  the level.
- **One unnamed order per level.** `level2` has no order ids or per-order
  quantities, so replay gives each price level one aggregate order, as the
  live stream does.
- **`Trade` rows** are prints from `market_trades`. Coinbase documents their
  `side` as the maker side, and the archive keeps it. Replay and the live
  publisher convert it to the aggressor side.

## Kraken Spot Public Market Data

`kraken_recorder` uses the public spot websocket v2 endpoint,
`wss://ws.kraken.com/v2`, for the pairs its recorded instruments file lists
(see [Recorder Setup](../../operations/recorder-setup/kraken.md)).

- **Naming:** the instrument is `KRAKEN.<symbol>`, such as `KRAKEN.USDCUSD`.
  Websocket v2 spells Bitcoin `BTC`, so the instrument is `KRAKEN.BTCUSD` and
  the directory `BTC-USD`; REST `AssetPairs` still says `XBT/USD`, which the
  instrument metadata check maps.
- **`book`** at depth 1000, with a snapshot. `KRAKEN_BOOK_DEPTH` or the
  config's `book_depth` selects 10, 25, 100, 500, or 1000.
- **`trade`** without its snapshot of recent trades, which a reconnect would
  otherwise archive twice.

### Checksum

Kraken numbers no spot book message, so its checksum is the only check that
none was lost.

- **What it covers:** a CRC32 of the ten best asks from the lowest, then the
  ten best bids from the highest, each as price then quantity as sent, without
  the decimal point and leading zeros.
- **How it is checked:** the recorder keeps the book and checks it after each
  message, reading prices and quantities from the JSON text rather than a
  float, so the digits are Kraken's.
- **Precisions** are the pair's `pair_decimals` and `lot_decimals`, read from
  `AssetPairs` at startup and written into each segment's
  `market_definition`. A value with more decimals is rejected.

### Rows

- **`Snapshot`:** Kraken's snapshot on subscribe, once it verifies.
- **`L2Update`:** an update that verified. Its levels as sent, each the new
  aggregate quantity at that price with zero removing it, then a removal for
  each level pushed outside the subscribed depth, which Kraken does not send.
  USDC/USD rests a few hundred levels, so this adds nothing there; BTC/USD and
  ETH/USD rest the full 1000 a side, and about a third of messages displace a
  level.
- **A failed checksum** is neither archived nor published. The recorder
  resubscribes and ignores updates until the new snapshot resets the book.
  Three mismatches with no verified update between them end the recorder with
  an error.
- **Minute snapshots:** every minute the recorder also writes a `Snapshot`
  imaging its verified book, stamped when written, which replay seeds from.
- **`Trade`:** the taker's side, Kraken's trade id as `tradeId` and
  `sourceSequence`, and its `ordType`. Kraken documents the price as the
  trade's average, and one message may batch trades from different taker
  orders.

### Disconnects

A Close frame, a request Kraken rejects, or 15 s with no message (Kraken sends
a heartbeat every second) ends the recorder with an error, so the service
restarts it. The restart splits the window where data is missing.
