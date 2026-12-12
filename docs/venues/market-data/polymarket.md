# Polymarket Market Data

Polymarket CLOB (`POLYMARKET`) prediction-market outcome tokens: ERC-1155 outcome shares quoted in USDC with prices in `(0, 1)`.

| Property | Setting |
| --- | --- |
| **Scope** | Market-data-only (no order entry; `QueueModel` is `None`; live-only, no backfill) |
| **Book model** | Level book — full `book` snapshots + BBO-verified `price_change` deltas + minute book images |
| **Units** | Base units (outcome shares) in `BASE_UNIT_VENUES`; no `instrument-metadata.json` entry needed |
| **Book depth** | Uncapped (`caps_book_depth == false`; `(0, 1)` prices have ~100–1,000 levels total) |
| **Trades vs. book** | Book leads trades (`trades_lead_the_book == false`); `last_trade_price` trails by ~22 ms median |
| **Clock** | Replay on `receivedTimestampNs`; `venue_timestamp_ns` from ms `timestamp` (`supports_venue_time == false`) |

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
- [Gaps and Validity](#gaps-and-validity)
- [Recording and Development](#recording-and-development)

## Instruments

### Configuration and naming

Hosts configure each outcome token by its native Polymarket CLOB ERC-1155 `token_id` (also called `asset_id` on the WebSocket):

```json
{"token_id": "680365523289402212777539161929193033256950430613224179496882687630311948288", "comment": "BTC 5m Up"}
```

An optional `"comment"` field is ignored by the recorder. Each `token_id` resolves deterministically to `POLYMARKET.<SLUG>_<OUTCOME>_<HASH8>` (`crates/venues/src/polymarket.rs`):

- **`<SLUG>`**: `market_slug` uppercased, keeping ASCII alphanumerics and dashes (collapsing repeated/edge dashes), max 32 chars.
- **`<OUTCOME>`**: token `outcome` sanitized the same way (spaces mapped to `-`), max 12 chars.
- **`<HASH8>`**: first 8 uppercase hex chars of `SHA-256(token_id)`.

Example: `btc-updown-5m-1796977800` (`Up`) → `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172`.

The 8-char hex suffix keeps symbols bounded (≤ 54 chars), prevents collisions when long slugs share a 32-char prefix, and ensures no symbol ends in `P` (`is_perp_symbol` is always `false`).

### Startup resolution

At startup and on config refresh, the recorder resolves each `token_id` against `POLYMARKET_REST_URL` (default `https://clob.polymarket.com`):

1. `GET /book?token_id=<token_id>` for `condition_id`, `tick_size`, `min_order_size`, and `neg_risk`.
2. Deduplicated `GET /markets/<condition_id>` for `market_slug`, `outcome`, and market status.

It refuses non-numeric or duplicate token IDs, missing/closed/archived markets, and markets with `enable_order_book == false`. Each segment's Avro header stores the full `MarketDefinition` JSON under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

## Book and Trades

### The book

- **Endpoint & subscription:** `wss://ws-subscriptions-clob.polymarket.com/ws/market` with `{"assets_ids": [...], "type": "market"}` (`custom_feature_enabled` omitted / `false`). Unsolicited `best_bid_ask`, `new_market`, or `market_resolved` frames are ignored cleanly.
- **Snapshots (`book`):** The initial subscribe response is a JSON array of `book` objects; later snapshots are single objects (sent after trade matches). Wire bids arrive ascending and asks descending; the recorder canonicalizes them through `LocalBook` (bids descending, asks ascending, zero sizes dropped) and archives `hash` in `bookHash` and `tick_size` in `tickSize`.
- **Level updates (`price_change`):** Each entry gives an absolute level size (`0` removes the level) plus the post-change `best_bid` and `best_ask`. Because Polymarket includes **both** sibling outcome tokens of a condition even when only one is subscribed, the recorder filters strictly to subscribed `token_id`s.
- **Sweep coalescing:** Multi-level sweeps at millisecond `T` are often split across consecutive same-timestamp `price_change` frames (~25–160 µs apart) that all carry the *final* post-match BBO (and can transiently lock the book mid-sweep). The recorder buffers same-timestamp frames until `LocalBook` is uncrossed and matches the reported BBO (or a `book` snapshot supersedes them), then emits the coalesced batch atomically.
- **Dynamic tick sizes (`tick_size_change`):** Polymarket changes tick sizes live (e.g. `0.01` → `0.001` near `0.04` / `0.96`). Because prices are stored as floats, transitions flow through recording, replay, and Signals without rescaling. The active tick size is tracked from `MarketDefinition.tick_size`, `book.tick_size`, and `tick_size_change.new_tick_size` and archived on every row in `tickSize`.
- **One-sided books & minute images:** Binary markets near `0.01` or `0.99` can legitimately empty one side; the recorder preserves one-sided books cleanly. Every UTC minute, the recorder archives a full `Snapshot` row (`timestampNs == receivedTimestampNs`, so `venue_timestamp_ns` is `None`); live minute images keep the last real book receive time so frozen markets do not mask feed-silence detection.

### Trades

- **`last_trade_price`** emits one trade per frame with aggressor `side` (`"BUY"` lifts the ask, `"SELL"` hits the bid; normalized via `ArchivedTradeSide::Aggressor`), `price`, `size`, `fee_rate_bps`, `timestamp`, and `transaction_hash` (stored in `tradeId`).
- **Fees:** Taker fees are market-dependent and nonlinear in price (`C * p * feeRate * (p * (1 - p))^exponent`). Raw `fee_rate_bps` is archived in `TradePayload.feeRateBps`, and `crates/venues/src/fees.rs` returns `None` for `POLYMARKET`.
- **Book leads trades:** On the checked-in 95.7 s test recording of `POLYMARKET.BTC-UPDOWN-5M-1796977800_UP_6C76E172` (376 trades), 356 trades (94.7%) had an exact passive level reduction *before* `last_trade_price` arrived (median `trade_rx - book_rx = 21.6 ms`, `trade_ts - book_ts = 24.0 ms`). `SourceExchange::trades_lead_the_book` is therefore `false`; see [Handling Leading Trades](../../analysis/leading-trades.md#polymarket).

### Clock

Replay orders by `receivedTimestampNs` and populates `venue_timestamp_ns` from `timestampNs` (millisecond venue `timestamp` converted to nanoseconds; `None` on synthetic minute images and timeout unseed markers). `supports_venue_time` is `false` because Polymarket is market-data-only and `last_trade_price.timestamp` reflects post-match publish time.

Observed `receivedTimestampNs - timestampNs` latencies on the checked-in test recording:

| Event type | Count | p10 (ms) | p50 (ms) | p90 (ms) | p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Venue `book` snapshot | 524 | 10.8 | 38.6 | 124.0 | 177.7 |
| `price_change` (`L2Update`) | 62,719 | 7.5 | 37.9 | 167.9 | 232.5 |
| `last_trade_price` (`Trade`) | 376 | 8.9 | 36.5 | 108.6 | 154.7 |

### Why `custom_feature_enabled` is off

Polymarket's only WebSocket transport toggle is `custom_feature_enabled`, which adds size-less `best_bid_ask` frames plus global `new_market` and `market_resolved` broadcasts. A 15 s side-by-side recording on `btc-updown-5m-1797015900` (`Up`, 2026-12-11) showed:

| Mode | Wire bytes (15 s) | `book` (p50 rx-ts) | `price_change` (p50 rx-ts) | `last_trade_price` (p50 rx-ts) | Extra frames |
| --- | ---: | ---: | ---: | ---: | --- |
| `false` (chosen) | 3,788,202 | 72 (36.4 ms) | 5,929 (31.9 ms) | 29 (27.6 ms) | none |
| `true` | 4,173,159 (+10.2%) | 72 (37.7 ms) | 5,922 (33.0 ms) | 29 (31.1 ms) | 100 `best_bid_ask`, 73 `new_market` |

`best_bid_ask` led `price_change` by only 0.27 ms at median (`n = 73`, p10 = −7.11 ms, p90 = 0.00 ms) while dropping top-of-book sizes and adding 10.2% wire volume.

## Gaps and Validity

- **BBO verification & resync:** Polymarket sends no book sequence numbers. After coalescing same-timestamp `price_change` frames (with a 500 ms pending timeout), the recorder checks that `LocalBook` is uncrossed and matches the reported `best_bid`/`best_ask`. On a mismatch, it:
  1. invalidates that token's local book and emits an empty-snapshot unseed marker,
  2. stops archiving level updates for that token until re-seeded, and
  3. sends `operation: "unsubscribe"` then `operation: "subscribe"` to request a fresh single-token `book` snapshot without disturbing other tokens.
  Three consecutive mismatches without an intervening verified update exit the recorder so systemd restarts it.
- **Feed seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true` (snapshots arrive on subscribe, after trade matches, and every minute).
- **Keepalive & silence:** Sends text `"PING"` every 10 s and expects `"PONG"`. Any socket error, close, or 30 s without any incoming frame exits with an error so systemd restarts the recorder.
- **Quiet markets:** Long-dated prediction markets can be quiet for > 30 s; live strategies consuming them should raise `max_feed_silence_seconds` ([Silent feeds](../../architecture/feed-validity.md#silent-feeds)).

## Recording and Development

- **Binary & service:** `polymarket_recorder` (`crates/market_data/src/polymarket/`), unit `monte-recorder-polymarket.service`.
- **Hot-reload:** Polls `MARKET_DATA_RECORDED_INSTRUMENTS` every 60 s (`MARKET_DATA_CONFIG_REFRESH_SECONDS`) and subscribes new `token_id`s live via `{"assets_ids": [...], "operation": "subscribe"}`.
- **Venue env vars:** `POLYMARKET_WS_URL` (default `wss://ws-subscriptions-clob.polymarket.com/ws/market`), `POLYMARKET_REST_URL` (default `https://clob.polymarket.com`), plus the standard recorder vars (`MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`, `AVRO_ZSTD_LEVEL`, `INITIAL_LOOKBACK_SECONDS`, `RUN_SECONDS`, `MARKET_DATA_BUSY_POLL`, `MARKET_DATA_PIN_CPU`).
- **Archive layout & schema:** `polymarket/events/<token_id>/YYYY/MM/DD/<start>_<end>.avro`, schema `crates/market_data/schemas/polymarket_market_event.avsc`, replayed via `crates/market_data/src/replay/polymarket.rs` (`level_archive`).
- **Venue docs:** [CLOB WebSocket market channel](https://docs.polymarket.com/developers/CLOB/websocket/market-channel) · [CLOB REST API](https://docs.polymarket.com/developers/CLOB/introduction).
