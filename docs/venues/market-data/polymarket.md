# Polymarket Market Data

- **We record Polymarket CLOB prediction-market outcome tokens** (ERC-1155
  outcome shares quoted in USDC with prices in `(0, 1)`).
- **Level book, full snapshots plus BBO-verified level updates.** The public
  CLOB `market` WebSocket sends a full `book` snapshot on subscribe and after
  trade matches, followed by absolute level updates (`price_change`) carrying
  the post-change `best_bid` and `best_ask`. The recorder coalesces multi-frame
  same-timestamp sweeps until the local book matches the reported BBO, verifies
  integrity against the reported BBO, and writes a full book image every minute
  so replay can seed close to any start time.
- **Base-unit sizes.** Prices are USDC per outcome share in `(0, 1)` and
  quantities are whole/fractional outcome shares; `POLYMARKET` is in
  `BASE_UNIT_VENUES` and needs no `instrument-metadata.json` entry.
- **Book leads trades (`trades_lead_the_book` is off).** The matching engine
  emits `price_change` and post-match `book` snapshots immediately at match
  time, while `last_trade_price` (carrying the on-chain `transaction_hash`)
  arrives a median of 21.6 ms later. Local trade book-cleaning
  (`SourceExchange::trades_lead_the_book`) is **disabled**. Polymarket is
  market-data-only (no order entry and `QueueModel` is `None`).
- **Uncapped book depth.** Polymarket prices are bounded in `(0, 1)` (~100
  levels at 0.01 tick, up to ~1,000 at 0.001 tick), so `max_book_depth_bps`
  depth capping is disabled (`caps_book_depth == false`) — bps capping near low
  probabilities would discard most of the book.
- **Millisecond venue time.** Book and trade rows store Polymarket's
  millisecond `timestamp` converted to nanoseconds in `timestampNs` (exposed as
  `venue_timestamp_ns` during replay; minute book images store write time so
  `venue_timestamp_ns` is `None`). Replay runs on `receivedTimestampNs`.
- **Live-only.** Polymarket cannot be backfilled: a stopped recorder leaves a
  gap.

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
- [Gaps and Validity](#gaps-and-validity)
- [Recording and Development](#recording-and-development)

## Instruments

- **Native ID:** `{"token_id": "<clob_token_id>"}` (the decimal ERC-1155 token
  ID string, also called `asset_id` on the WebSocket). An optional `"comment"`
  string is ignored by the recorder and helpful for human readability.
- **Instrument ID:** `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>`, defined in
  `crates/venues/src/polymarket.rs`:
  - `<SLUG>`: `market_slug` stripped to ASCII alphanumerics, uppercased,
    truncated to at most 32 characters;
  - `<OUTCOME>`: token `outcome` stripped to ASCII alphanumerics, uppercased,
    truncated to at most 12 characters;
  - `<HASH8>`: first 8 uppercase hex characters of `SHA-256(token_id)`.
  - Example: `btc-updown-5m-1796977800` (`Up`) resolves to
    `POLYMARKET.BTCUPDOWN5M1796977800_UP_6C76E172`.
  - The 8-character hex suffix keeps names bounded (at most 54 symbol
    characters), collision-free across long or similar slugs, and guarantees no
    symbol ends in `P` (`monte_core::is_perp_symbol` is always `false`).
- **Market definition:** each segment's header carries `schema_version`,
  `instrument`, `token_id`, `condition_id`, `kind` (`"prediction"`),
  `market_slug`, `outcome`, `quote` (`"USDC"`), `tick_size`, `min_order_size`,
  and `neg_risk` under `market_definition`; see
  [Market Definitions](../../architecture/market-definitions.md).
- **Which markets can be recorded:** at startup (and on config refresh), the
  recorder resolves each `token_id` via `GET /book?token_id=<token_id>` and
  deduplicated `GET /markets/<condition_id>` against `POLYMARKET_REST_URL`
  (default `https://clob.polymarket.com`). It refuses non-numeric token IDs,
  duplicate tokens, missing/archived/closed markets, or markets with
  `enable_order_book == false`.

## Book and Trades

### The book

- **Venue endpoint:** public CLOB market WebSocket
  `wss://ws-subscriptions-clob.polymarket.com/ws/market`.
- **Subscription:** sends `{"assets_ids": [...], "type": "market"}` (with
  `custom_feature_enabled` omitted / `false`). Keeping
  `custom_feature_enabled: false` avoids redundant size-less `best_bid_ask`
  frames and unrelated global `new_market` broadcasts while still delivering
  `book`, `price_change`, `last_trade_price`, and `tick_size_change` (see the
  benchmark below). If `best_bid_ask`, `new_market`, or `market_resolved`
  frames appear, the parser ignores them cleanly.
- **Snapshots (`book`):** the initial subscribe reply arrives as a JSON array
  of `book` objects; subsequent messages arrive as single JSON objects.
  Polymarket sends `bids` ascending (worst-first) and `asks` descending
  (worst-first); the recorder inserts them into `LocalBook` and archives/emits
  canonical sorted levels (bids descending, asks ascending, zero sizes dropped)
  plus the venue's `hash` in `bookHash` and `tick_size` in `tickSize`.
- **Incremental level updates (`price_change`):** each entry carries an
  absolute level quantity (`size == 0` removes the level), the post-change
  `best_bid` and `best_ask`, and the `asset_id`. Polymarket emits
  `price_change` entries for **both** sibling outcome tokens (`Yes`/`No` or
  `Up`/`Down`) of a condition even when only one token is subscribed; the
  recorder filters strictly to subscribed `token_id`s.
- **Atomic multi-frame sweep coalescing:** when a crossing match or multi-level
  sweep executes at millisecond timestamp `T`, Polymarket often splits the
  resulting level updates across several consecutive `price_change` WebSocket
  frames (~25–160 µs apart) that all share `timestamp == T` and carry the
  *final* post-match `best_bid`/`best_ask` (occasionally adding the new resting
  opposite-side level before zeroing the swept level, transiently locking the
  book between frames). The recorder buffers same-timestamp `price_change`
  frames until the local book's BBO matches the reported BBO (or a following
  `book` snapshot supersedes them), then archives and publishes the coalesced
  batch atomically. On the checked-in 95.7 s fixture (63,620 rows, 24,491 book
  packets), this yields 0 BBO mismatches, 0 locked books, and 0 crossed books.
- **Dynamic tick sizes (`tick_size_change`):** Polymarket shifts a market's
  minimum tick size dynamically (for example `0.01` to `0.001` when price moves
  below `0.04` or above `0.96`). Because the book stores floating-point prices
  and `price_change`/`book` messages carry full decimal strings, tick-size
  transitions flow transparently through recording, replay, and Signals without
  rescaling. The recorder tracks the current tick size per token (seeded from
  `MarketDefinition.tick_size` and updated from `book.tick_size` and
  `tick_size_change.new_tick_size`) and archives it on every `MarketEvent` row
  in `tickSize`, while logging `tick_size_change` transitions.
- **One-sided books near resolution:** when a binary market trades to its
  boundary price (e.g., `0.99` at `0.01` tick or `0.01` on the downside), the
  opposite side can legitimately empty out. The recorder preserves one-sided
  books cleanly; downstream two-sided Signals such as `Midpoint` become invalid
  until both sides are populated again.
- **Minute book images:** the recorder maintains a local book per market and
  archives a full `Snapshot` row every UTC minute (`timestampNs ==
  receivedTimestampNs`, so `replay::venue_time` returns `None`). On the live
  stream, minute book images carry the receive timestamp of the last real book
  update so they do not mask silent markets from live feed-silence detection.

### Trades

- **`last_trade_price`** delivers one trade per message with `side` (`"BUY"` or
  `"SELL"`), `price`, `size`, `fee_rate_bps`, `timestamp`, and
  `transaction_hash` (archived in `tradeId`).
- **Side normalization:** `side` is the aggressor (taker) side (`BUY` lifts the
  ask, `SELL` hits the bid), normalized via `ArchivedTradeSide::Aggressor`.
- **Fees:** Polymarket's taker fee is market-dependent and nonlinear in price
  (`fee = C * p * feeRate * (p * (1 - p))^exponent`); raw `fee_rate_bps` is
  preserved per trade in `TradePayload.feeRateBps`, and `crates/venues/src/fees.rs`
  intentionally returns `None` for `POLYMARKET`.

### Trades against the book

- **Book leads trades.** On the checked-in fixture recording of
  `POLYMARKET.BTCUPDOWN5M1796977800_UP_6C76E172` (2026-12-11 08:31–08:32 UTC,
  95.7 s, 376 live trades), 356 of 376 trades (94.7%) had an exact-size passive
  level reduction on the book *before* `last_trade_price` arrived (median
  `trade_rx - book_rx = 21.6 ms`, median `trade_ts - book_ts = 24.0 ms`), and
  zero trades had an immediate exact-size reduction after arrival. See
  [Handling Leading Trades](../../analysis/leading-trades.md#polymarket).
- **Local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is
  `false` for `POLYMARKET`.
- **In simulation:** Polymarket is market-data-only (`QueueModel` is `None`).

### Clock

Replay runs on `receivedTimestampNs` (local socket-read time) and populates
`venue_timestamp_ns` from `timestampNs` (Polymarket's millisecond `timestamp`
converted to nanoseconds; `None` on synthetic minute images).
`supports_venue_time` is `false` because Polymarket is market-data-only and
`last_trade_price.timestamp` reflects trade publish time (~24 ms after match).
On the checked-in fixture (recorded with the release binary at zstd level 3),
observed `receivedTimestampNs - timestampNs` latencies were:

| Event type | Count | p10 (ms) | p50 (ms) | p90 (ms) | p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Venue `book` snapshot | 524 | 10.8 | 38.6 | 124.0 | 177.7 |
| `price_change` (`L2Update`) | 62,719 | 7.5 | 37.9 | 167.9 | 232.5 |
| `last_trade_price` (`Trade`) | 376 | 8.9 | 36.5 | 108.6 | 154.7 |

### Transport options (`custom_feature_enabled`)

Polymarket's public CLOB `market` WebSocket is a single JSON-over-WSS stream; its
only transport toggle is `custom_feature_enabled`, which adds size-less
`best_bid_ask` frames plus global `new_market` and `market_resolved`
broadcasts. Measured side by side over 15 seconds on an active 5-minute BTC
Up/Down market (`btc-updown-5m-1797015900`, `Up`, 2026-12-11):

| Subscription mode | Wire bytes (15 s) | `book` (p50 rx-ts) | `price_change` (p50 rx-ts) | `last_trade_price` (p50 rx-ts) | Extra frames |
| --- | ---: | ---: | ---: | ---: | --- |
| `custom_feature_enabled: false` (chosen) | 3,788,202 | 72 (36.4 ms) | 5,929 (31.9 ms) | 29 (27.6 ms) | none |
| `custom_feature_enabled: true` | 4,173,159 (+10.2%) | 72 (37.7 ms) | 5,922 (33.0 ms) | 29 (31.1 ms) | 100 `best_bid_ask`, 73 global `new_market` |

On the `custom_feature_enabled: true` connection, `best_bid_ask` arrived only
0.27 ms earlier at median than the corresponding same-timestamp `price_change`
(`n = 73`, p10 = −7.11 ms, p50 = −0.27 ms, p90 = 0.00 ms) while omitting top-of-book
quantities and adding 10.2% wire volume (including unrelated market-creation
broadcasts). Leaving `custom_feature_enabled: false` gives full L2 depth and
sizes with no meaningful latency penalty.

## Gaps and Validity

- **BBO verification and resync:** Polymarket sends no book sequence numbers,
  so the recorder verifies its local book's `(best_bid, best_ask)` against the
  `best_bid`/`best_ask` reported on every `price_change` (after coalescing
  same-timestamp frames; a pending mismatched batch also times out after
  500 ms). On a genuine mismatch, the recorder invalidates that market's local
  book, emits an empty-snapshot unseed marker so live and replay consumers hold
  the feed invalid until resynced, stops archiving level updates for that
  market, and sends `operation: "unsubscribe"` + `operation: "subscribe"` to
  trigger a fresh `book` snapshot (confirmed live against the CLOB WebSocket:
  returns an immediate single-token `book` snapshot with zero errors and leaves
  other subscribed tokens undisturbed). Three consecutive mismatches without an
  intervening verified update exit the recorder with an error so systemd
  restarts it.
- **Feed seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true`
  because Polymarket writes a full `book` snapshot on subscribe, after trade
  matches, and every UTC minute.
- **Keepalive and silence:** per Polymarket's WebSocket contract, the recorder
  sends a text `"PING"` frame every 10 seconds and expects a text `"PONG"`
  reply. Any WebSocket error, EOF, `Close` frame, or 30 s without any incoming
  message (including `"PONG"`) exits the recorder with an error so systemd
  restarts it and any recording gap shows in the segment filenames.
- **Quiet prediction markets:** Polymarket hosts many slow or long-dated event
  markets that can go more than 30 seconds without book activity. Strategies
  consuming quiet Polymarket instruments live should raise
  `max_feed_silence_seconds` for those feeds; see
  [Silent feeds](../../architecture/feed-validity.md#silent-feeds).

## Recording and Development

- **Binary:** `polymarket_recorder` (`crates/market_data/src/polymarket/`), run
  as one service unit (`monte-recorder-polymarket.service`).
- **Hot-reload:** polls `MARKET_DATA_RECORDED_INSTRUMENTS` every 60 s
  (`MARKET_DATA_CONFIG_REFRESH_SECONDS`) and subscribes newly added `token_id`s
  live via `{"assets_ids": [...], "operation": "subscribe"}` (confirmed live
  against the CLOB WebSocket: returns an immediate `book` snapshot for the new
  token only, without duplicating existing subscriptions).
- **Environment variables:**
  - `POLYMARKET_WS_URL`: optional WebSocket override (default
    `wss://ws-subscriptions-clob.polymarket.com/ws/market`).
  - `POLYMARKET_REST_URL`: optional CLOB REST override (default
    `https://clob.polymarket.com`).
  - Standard recorder vars: `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`,
    `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`,
    `AVRO_ZSTD_LEVEL`, `INITIAL_LOOKBACK_SECONDS`, `RUN_SECONDS`,
    `MARKET_DATA_BUSY_POLL`, `MARKET_DATA_PIN_CPU`.
- **On-disk layout:**
  `polymarket/events/<token_id>/YYYY/MM/DD/<start>_<end>.avro`
  (for example
  `polymarket/events/680365523289402212777539161929193033256950430613224179496882687630311948288/2026/12/11/1796977860579569000_1796977956299790000.avro`).
- **Schema:** `crates/market_data/schemas/polymarket_market_event.avsc`,
  replayed via `crates/market_data/src/replay/polymarket.rs` and the shared
  `level_archive` reader.
- **Public venue documentation:**
  [Polymarket CLOB WebSocket market channel](https://docs.polymarket.com/developers/CLOB/websocket/market-channel)
  and
  [Polymarket CLOB REST API](https://docs.polymarket.com/developers/CLOB/introduction).
