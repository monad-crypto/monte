# Hyperliquid Market Data

- **Hyperliquid publishes aggregate price levels, never orders.** We record
  main-dex perpetuals, builder-dex perpetuals, and spot pairs, from three
  public websocket venue streams per coin: `l2`, `bbo`, and `trades`.
- **`l2` delivers the top 20 levels a side every ~540 ms** as an initial
  venue snapshot followed by incremental diffs (materialized by the recorder
  into `L2Book` rows). 20 levels reach only about 2 bps on BTC, 8 on ETH, and
  15 to 19 on MON.
- **Depth is ~540 ms, not per-block.** `bbo` moves on every block that changes
  the top (~80–130 ms on BTC), while deeper levels refresh on the `l2` diff
  cadence (~540 ms) and omit per-level order counts. Earlier recordings (before
  switching from legacy `l2Book` on 2026-12-09) had ~5.4 s depth cadence.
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

- **`l2` stream -> `L2Book` rows.** The recorder subscribes to Hyperliquid's
  `l2` channel (`{"type": "l2", "c": "<coin>"}`), which sends an initial
  20-level venue snapshot (`s`) followed by incremental diffs (`u` uncompressed
  or `c` base64-encoded raw DEFLATE, RFC 1951). The recorder maintains the raw
  `l2` book separately from `bbo` corrections (so index-based removals in `r`
  always match the prior `l2` message) and emits each update as a full `L2Book`
  row for both the live stream and Avro archive. On BTC, levels are whole
  dollars.
- **Duplicate/older `l2` states are ignored.** A subscription can send its initial snapshot and then the diff that already produced the same venue timestamp. Applying that diff twice corrupts positional removal indexes. Only strictly newer `l2` diffs advance the raw book; BBO timestamps remain independent.
- **`bbo` rows** are top-of-book corrections between `l2` updates.
- **Book data options (measured live against `api.hyperliquid.xyz` on 2026-12-09
  across `BTC`, `MON`, `@107`, and `xyz:NVDA`):**

  | Option | Used? | Levels / side | Cadence | Order counts (`n`) | Rate-limit cost | Notes |
  | --- | --- | --- | --- | --- | --- | --- |
  | **WS `l2`** (`{"type":"l2","c":...}`) | **Yes** | 20 | ~536–543 ms | Initial `s` venue snapshot only (`None` on diffs) | 1 WS sub / coin | Initial venue snapshot + diffs (`u` / raw-DEFLATE `c`); ~324 ms median age; works on main-dex, builder-dex, and spot. |
  | **WS `bbo`** (`{"type":"bbo","coin":...}`) | **Yes** | 1 (top) | Per-block on BBO change (~80–130 ms on BTC) | Yes | 1 WS sub / coin | Applied on top of the latest `L2Book` baseline so top of book moves every block. |
  | **Legacy WS `l2Book` (`fast: false`)** | No *(used before 2026-12-09)* | 20 | ~5–12 s (~5.4 s median in earlier recordings) | Yes | 1 WS sub / coin | Too stale for depth; replaced by WS `l2`. |
  | **Legacy WS `l2Book` (`fast: true`)** | No | 5 | ~536 ms | Yes | 1 WS sub / coin | Same cadence as WS `l2` but truncated to 5 levels/side. |
  | **REST `POST /info` `l2Book`** | No | 20 | ~500–600 ms (identical snapshots to WS `l2`) | Yes | Weight 2 / req out of 1,200/min/IP (shared with `/exchange`) | Polling at 500 ms costs 240 weight/min/coin (5 coins exhaust 100% of IP budget) and adds phase delay, HTTP RTT, and multi-second tail spikes (5.1 s on 2 of 40 calls). |
  | **Non-validating node / third-party L2/L4 stream** | No | Full / configurable | Per-block (~80 ms) | Yes (L4) | Self-hosted or paid | Required if a strategy needs per-block depth or >20 levels. |

- **Order counts (`numOrders`):** `l2` diffs (`WsL2Diff`) carry only price and
  size, not per-level order count `n`. The initial `s` venue snapshot preserves
  `numOrders`; diff-derived `L2Book` rows write `numOrders = -1`, which replay
  and live publishing decode as `order_count: None` so stale counts are never
  reported.
- **Each `bbo` is applied atomically** to the latest `L2Book` baseline: it
  sets the reported best levels and removes stale levels better than them. Once
  seeded by an `L2Book` row, `bbo` emits compact level updates
  (`MultiLevelBookUpdate` in replay, `BookDelta`s on the live stream); a `bbo`
  before the first `L2Book` emits a `BookSnapshot`. Top-of-book signals stay
  consistent between `l2` updates.
- **Live and replay build the same updates.** The recorder runs each message
  through the replay normalizer, on receive time, and publishes what it
  builds. A `bbo` that repeats the top publishes an envelope with no updates,
  which consumers parse to no packet; it still takes a publisher sequence
  number.
- **Historical recordings:**
  - Before 2026-12-09, the recorder subscribed to legacy `l2Book`, so depth
    below the top of book refreshed only about every 5.4 s.
  - Before 2026-12-01, the live stream also skipped `bbo` (sending a status
    update with no prices), so a live book moved only on ~5.4 s `l2Book`
    images while replay moved on every `bbo`.
- **No order-by-order depth.** The public venue stream exposes aggregate level
  sizes (and order count on venue snapshots and `bbo`), not order ids or
  per-order quantities.
- **Every `L2Book` row replays as a `BookSnapshot`,** so a feed is complete
  from the first image with no seeding step; see
  [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Depth cap:** not capped by `max_book_depth_bps` — Hyperliquid is a shallow
  20-level venue; see
  [How far a book reaches](../../architecture/venue-book-messages.md#how-far-a-book-reaches).

Trades:

- **Trade rows** are prints from `trades`, often several a message. Side
  codes normalize as `B`/`Buy` -> `Buy` and `A`/`Sell` -> `Sell`.
- **Any trade without a positive price and size** is dropped by the
  normalizer, as on every level venue; see
  [Trades](../../architecture/venue-book-messages.md#trades).
- **Liquidations are not marked.** First-line (market) liquidations match on
  the book and print on `trades` as ordinary trades; backstop liquidations
  (taken over off-book by the HLP liquidator vault) and ADL never print on
  `trades` at all. The `liquidation` marker only exists on per-account
  `userFills`, so trade signals cannot tell liquidations apart from ordinary
  trades (an all-zero `hash` marks a TWAP slice, not a liquidation).

How trades relate to the book:

- **Book first.** Each block's image comes about a tenth of a millisecond
  before that block's trades, for all 205 matched BTC trades (2026-10-26).
- **So the Engine does not apply trades to the book:** the book consistently
  leads trades here; see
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
- **The recorder exits with an error** when the websocket closes, the venue
  sends a Close frame, an `l2` diff arrives before its initial venue snapshot,
  or a diff carries an out-of-bounds removal index, so the service restarts and
  re-seeds cleanly. A restart splits the window where data is missing.
- **A restart recovers the book at once,** since `l2` starts every subscription
  with a full 20-level venue snapshot (`s`). A live recorder starts from an
  empty book, so a `bbo` before that first venue snapshot publishes only the
  top levels, where replay keeps the deeper levels it had before the gap.
- **Feed validity:** a feed goes stale after 30 s without data. A `bbo` that
  changes nothing still takes a publisher sequence number and is published
  with no updates; see [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

- **Binary:** `hyperliquid_recorder`, run as
  `monte-recorder-hyperliquid.service`. Code:
  `crates/market_data/src/hyperliquid.rs` and `hyperliquid/l2.rs` (recorder,
  `l2` diff reconstruction, and live publishing; tests in
  `hyperliquid_tests.rs`) and
  `crates/market_data/src/replay/hyperliquid.rs` (the normalizer replay and
  live publishing share, including the `bbo` application); naming and the
  market definition in `crates/venues/src/hyperliquid/mod.rs`.
- **Subscriptions:** `l2`, `bbo`, and `trades` for every recorded coin.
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
