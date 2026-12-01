# Hyperliquid Market Data

- **Hyperliquid publishes aggregate price levels, never orders.** We record
  main-dex perpetuals, builder-dex perpetuals, and spot pairs, from three
  public websocket feeds per coin: `l2Book`, `bbo`, and `trades`.
- **`l2Book` is a full image of the top 20 levels a side,** with level size
  and order count. 20 levels reach only about 2 bps on BTC, 8 on ETH, and 15
  to 19 on MON.
- **Depth is stale.** `l2Book` arrived about every 5.4 s on a production BTC
  segment, while `bbo` arrived about every 130 ms. Levels below the best bid
  and ask can be up to about 5.5 s old: use Hyperliquid for top of book and
  trades, not depth.
- **The top of book moves on every `bbo`,** live and in replay: both apply
  each one to the latest image, through one normalizer. See
  [Book and Trades](#book-and-trades).
- **The book leads its trades** by about a tenth of a millisecond, so the
  Engine does not apply trades to the book.
- **It is live-only.** A stopped recorder leaves a gap nothing can backfill.

Order entry: [Hyperliquid Order Entry](../order-entry/hyperliquid.md).
Shared recorder settings: [Live Recording Setup](../../operations/recorder-setup/README.md).
Venue docs: [Hyperliquid WebSocket subscriptions](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions).

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
- [Gaps and Validity](#gaps-and-validity)
- [Recording and Development](#recording-and-development)

## Instruments

- **Native ID:** the coin as Hyperliquid spells it: `MON` (main-dex perp),
  `xyz:ANT` (builder-dex perp), `@107` (spot pair).
- **Instrument ID:** from the naming rule in
  `crates/venues/src/hyperliquid/mod.rs`, never from the host, so every
  installation names a market the same way. The rule has no exceptions:

| Market | Name | Example |
| --- | --- | --- |
| Main-dex perp | `<BASE><COLLATERAL>P` | `MONUSDCP` |
| Builder-dex perp | under its dex | `XYZ.TSLAUSDCP`, so `HYPERLIQUID.XYZ.TSLAUSDCP` |
| Spot pair | `<BASE><QUOTE>` | `@107` is `HYPEUSDC` |

- **Builder dexes are namespaces.** Split an instrument ID on its first dot
  only: `TSLAUSDCP` alone can name a different market.
- **Renamed markets:** `xyz:ANT` and `xyz:GOLD`, recorded before the rule as
  `ANTUSDCP` and `GOLDUSDCP`, are now `XYZ.ANTUSDCP` and `XYZ.GOLDUSDCP`;
  their older segments' sidecars name them the same way.
- **Market definition:** each segment's header carries instrument, coin,
  kind, dex, base, quote, and size and price decimals under
  `market_definition`. Older segments name their market through their market
  directory's sidecar (`legacy-market.json`). Hyperliquid is the reference
  implementation of
  [Market Definitions](../../architecture/market-definitions.md).
- **Units:** quantities are base units, so no `instrument-metadata.json`
  entry is needed.
- **Only main-dex perps can be traded;** the others are recorded for
  research.

## Book and Trades

Book:

- **`l2Book` rows** are full aggregate book snapshots for the levels
  Hyperliquid publishes: the top 20 a side. On BTC they are whole dollars.
- **`bbo` rows** are top-of-book corrections between `l2Book` snapshots.
- **Cadence.** `l2Book` arrives on a fixed timer of about 5.4 s, the same
  for every coin, while `bbo` arrives about every 130 ms (medians from a
  production BTC segment on 2026-10-28: 168 `l2Book` and 4,328 `bbo` rows in
  15 minutes). [Venue Book Messages](../../architecture/venue-book-messages.md)
  counts about 4 book messages a second on ETH and 2 on MON (2026-10-24), and
  [Market Data](../../concepts/market-data.md#venue-feed-models) describes
  `l2Book` as a per-block image.
- **Each `bbo` is applied atomically** to the latest `l2Book` baseline: it
  sets the reported best levels and removes stale levels better than them,
  and the whole book goes out as a `BookSnapshot`. Top-of-book signals stay
  consistent between snapshots.
- **Live and replay build the same updates.** The recorder runs each message
  through the replay normalizer, on receive time, and publishes what it
  builds. A `bbo` that repeats the top publishes an envelope with no updates,
  which consumers parse to no packet; it still takes a publisher sequence
  number.
- **Before 2026-12-01 the live stream skipped `bbo`:** the recorder sent it as
  a status update with no prices, so a live book moved only on `l2Book`
  images, about every 5.4 s, while a replayed one moved on every `bbo`.
  Simulations of a strategy that ran live then see a fresher Hyperliquid
  book than the strategy did.
- **No order-by-order depth.** The public feed exposes aggregate level size
  and order count, not order ids or per-order quantities.
- **Every book message replays as a `BookSnapshot`,** so a feed is complete
  from the first image with no seeding step; see
  [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Depth cap:** the Engine keeps levels within `max_book_depth_bps` (200 bps
  by default) of the midpoint, which 20 levels never reach; see
  [How far a book reaches](../../architecture/venue-book-messages.md#how-far-a-book-reaches).

Trades:

- **Trade rows** are prints from `trades`, often several a message. Side
  codes normalize as `B`/`Buy` -> `Buy` and `A`/`Sell` -> `Sell`.
- **Any trade without a positive price and size** is dropped by the
  normalizer, as on every level venue; see
  [Trades](../../architecture/venue-book-messages.md#trades).

How trades relate to the book:

- **Book first.** Each block's image comes about a tenth of a millisecond
  before that block's trades, for all 205 matched BTC trades (2026-10-26).
- **So the Engine does not apply trades to the book:** the leading-trade
  pattern is less consistent here; see
  [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).
- **Simulation queue model:** images of 20 levels a side, book first, book
  lead 5 ms; see
  [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#hyperliquid).

Clock:

- **Replay runs on the recorder's receive time;** segments also cut on it,
  the clock a live strategy ran on. See
  [Timestamps](../../concepts/timestamps.md).

## Gaps and Validity

- **Live-only.** A stopped recorder leaves a gap; only an independent
  recording can fill it.
- **The recorder exits with an error** when the websocket closes or the
  venue sends a Close frame, so the service restarts it. A restart splits
  the window where data is missing.
- **A restart recovers the book at once,** since every `l2Book` is a full
  image; until the next one, the book is stale in depth as usual. A live
  recorder starts from an empty book, so a `bbo` before its first image
  publishes only the top levels, where replay keeps the deeper levels it had
  before the gap.
- **Feed validity:** a feed goes stale after 30 s without data. A `bbo` that
  changes nothing still takes a publisher sequence number and is published
  with no updates; see [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

- **Binary:** `hyperliquid_recorder`, run as
  `algo-mm-recorder-hyperliquid.service`. Code:
  `crates/market_data/src/hyperliquid.rs` (recorder and live publishing,
  tests in `hyperliquid_tests.rs`) and
  `crates/market_data/src/replay/hyperliquid.rs` (the normalizer replay and
  live publishing share, including the `bbo` application); naming and the market definition in
  `crates/venues/src/hyperliquid/mod.rs`.
- **Subscriptions:** `l2Book`, `bbo`, and `trades` for every recorded coin.
- **Recorded instruments:** the file lists coins as Hyperliquid spells them,
  and nothing else:

  ```json
  {
    "instruments": [
      { "coin": "MON" },
      { "coin": "xyz:ANT" },
      { "coin": "@107" }
    ]
  }
  ```

- **Lookup:** at startup and whenever the file changes, the recorder looks
  each coin up on the info API (`HYPERLIQUID_INFO_URL`, default
  `https://api.hyperliquid.xyz/info`) and refuses a coin the venue does not
  list.

| Variable | Default |
| --- | --- |
| `HYPERLIQUID_WS_URL` | `wss://api.hyperliquid.xyz/ws` |
| `HYPERLIQUID_INFO_URL` | `https://api.hyperliquid.xyz/info` |

- **Output:** one event stream per coin,

  ```text
  MARKET_DATA_ROOT/hyperliquid/events/<coin>/YYYY/MM/DD/START_STOP.avro
  ```

  using
  [hyperliquid_market_event.avsc](../../../crates/market_data/schemas/hyperliquid_market_event.avsc).
- **Segments:** the first segment of a run starts at the recording start.
  Later segments cut over at even `SEGMENT_SECONDS` boundaries (default 900)
  from the Unix epoch, such as `:00`, `:15`, `:30`, without closing the
  websocket, so the first file after a start can be shorter than the
  interval. A file is created as `<segment_start_ns>.avro` and renamed to
  `<segment_start_ns>_<segment_end_ns>.avro` when closed, ending at the
  window boundary or, for a run's last file, at the recorder's stop. See
  [File names and discovery](../../reference/market-data-spec/README.md#file-names-and-discovery).
- **Publish before archive:** each message is published to the live stream
  before its archive row is built, so the live stream does not wait on it.
- **Backfill:** none; Hyperliquid is live-only.
