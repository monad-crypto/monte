# Upbit Market Data

- **We record Upbit spot markets** (defaulting to Upbit Korea: KRW, BTC, and
  USDT quote markets).
- **Level book, full top-30 snapshots.** `orderbook` sends a full aggregate L2
  snapshot (up to 30 levels per side) on every update, throttled to a ~100 ms
  cadence when the book changes. Every message is an image, so replay and live
  consumers seed on the first orderbook message.
- **Trades do not consistently lead the book.** Trades carry a ~46 ms publish
  delay relative to their matching-engine execution time (`trade_timestamp`),
  so roughly half of trades arrive after the 100 ms orderbook snapshot that
  already reflects them. The Engine therefore does not apply trades to the
  Upbit book (`SourceExchange::trades_lead_the_book` is off).
- **Trade side is the aggressor's.** Upbit's `ask_bid` (`BID` = buy aggressor
  lifting asks, `ASK` = sell aggressor hitting bids) is normalized to `Buy` /
  `Sell` at archive time.
- **Live-only.** Upbit cannot be backfilled: a stopped recorder leaves a gap.

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
- [Gaps and Validity](#gaps-and-validity)
- [Recording and Development](#recording-and-development)

## Instruments

- **Native ID: the market code** (`market`), in Upbit's `QUOTE-BASE` format,
  such as `KRW-BTC`, `USDT-BTC`, or `BTC-ETH`.
- **Instrument ID:** base then quote currency (`UPBIT.<BASE><QUOTE>`), so
  `KRW-BTC` is `UPBIT.BTCKRW`, `USDT-BTC` is `UPBIT.BTCUSDT`, and `BTC-ETH` is
  `UPBIT.ETHBTC`, from `crates/venues/src/upbit.rs`. This matches every other
  spot venue in the repository.
- **Market definition:** each segment's header carries instrument, market code,
  kind (`spot`), base, quote, and `tick_size` under `market_definition`, so a
  market any installation recorded replays and registers without a checked-in
  config. See [Market Definitions](../../architecture/market-definitions.md).
- **Spot only, in base units.** Upbit lists only spot markets, whose sizes are
  in base units, so no `instrument-metadata.json` entry is needed (`UPBIT` is
  in `BASE_UNIT_VENUES`).
- **Which markets can be recorded:** the recorder looks up every configured
  market on `/v1/orderbook/instruments` at startup and refuses any market the
  venue does not list.

## Book and Trades

### The book

- **Venue channels:** `orderbook` (depth 30 via `{code}.30`) and `trade`
  (`is_only_realtime: true`) on Upbit's public WebSocket v1 endpoint.
- **`Snapshot` rows** replace the full aggregate L2 book on every `orderbook`
  message. Trailing zero-price/zero-size padding units (when a thin side has
  fewer than 30 levels) are dropped at decode time.
- **One unnamed order per level.** Upbit's `orderbook` has no order IDs, so
  replay and the live stream represent each price level as one aggregate level.
- **Shallow depth:** Upbit caps `orderbook` at 30 levels per side, so the
  Engine does not apply `max_book_depth_bps` depth capping to Upbit
  (`SourceExchange::caps_book_depth` is off).

### Trades

- **`Trade` rows** come from the `trade` channel with `is_only_realtime: true`;
  any `stream_type == "SNAPSHOT"` trade frame is also skipped at decode time so
  connects and resubscribes never replay a pre-subscribe print.
- **Side:** `ask_bid == "BID"` normalizes to `Buy` (aggressor lifts asks) and
  `ask_bid == "ASK"` normalizes to `Sell` (aggressor hits bids).
- **Trade ID & sequence:** `sequential_id` is stored as both `sourceSequence`
  and `tradeId`.
- **Trades without a positive price and size** are dropped by the normalizer
  (`level_events::is_print`).

### Trades against the book

- **Mixed ordering (~54% book first, ~46% trade first).** Upbit emits
  `orderbook` snapshots on a 100 ms grid, while `trade` messages carry a ~46 ms
  median publish delay (`timestamp - trade_timestamp`: p10 35 ms, p50 46 ms,
  p90 54 ms). In a 463-trade live sample across six KRW markets (2026-12-06),
  249 trades (53.8%) had `trade_timestamp <= last_book_timestamp` (already
  reflected in the prior book snapshot) and 214 (46.2%) arrived before the
  next 100 ms snapshot.
- **So the Engine applies no trade to the book.** Enabling naive leading-trade
  subtraction would double-subtract on over half of all trades.
  `SourceExchange::trades_lead_the_book` is therefore `false`; see
  [Handling Leading Trades](../../analysis/leading-trades.md#upbit).

### Clock

- **Receive time (`receivedTimestampNs`):** the recorder's local socket-read
  clock when the frame arrived. Replay and live trading run on this clock.
- **Venue time (`timestampNs`):** Upbit's millisecond `timestamp` on
  `orderbook` snapshots and `trade_timestamp` (matching-engine execution time)
  on `trade` messages. Both replay and the live stream normalize through
  `LevelEvent::into_updates`, so both expose it as
  `MarketUpdateHeader::venue_timestamp_ns`.
- **Publish time (`eventTimestampNs`):** Upbit's millisecond `timestamp` on
  both `orderbook` and `trade` rows (on trades, this is the ~46 ms-later
  message publish time, matching Binance's `eventTimestampNs`). Preserved in
  the archive for offline publish-lag and transit-latency analysis; ignored by
  replay. See
  [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).

## Gaps and Validity

- **Seeding:** every `orderbook` message is a full top-30 venue snapshot.
  Replay (`LevelArchive::seeds_from_snapshot = true`) seeds on the newest
  venue snapshot at or before start, and live Feeds
  (`SourceExchange::feed_waits_for_a_snapshot = true`) wait for the first
  venue snapshot on the live stream.
- **Idle keepalive:** Upbit closes idle WebSocket connections after 120 seconds
  with no traffic; the recorder sends a WebSocket ping every 30 seconds and
  exits after 90 seconds of silence so quiet markets stay connected and
  half-open sockets restart promptly.
- **A disconnect or restart is a gap.** Upbit is live-only: the recorder exits
  with an error when the connection closes or returns an error frame, and the
  service manager restarts it.
- **Feed validity** (unseeded, stale, crossed, gapped) is common to every
  venue; see [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

- **Binary:** `upbit_recorder` (`crates/market_data/src/upbit.rs`), run as
  `algo-mm-recorder-upbit`, generated from the production services config.
  Shared settings are in
  [Live Recording Setup](../../operations/recorder-setup/README.md).
- **Subscriptions:** `orderbook` (`{code}.30`) and `trade`
  (`is_only_realtime: true`) with `format: "SIMPLE"` (abbreviated JSON keys,
  ~30% smaller wire frames than `DEFAULT`). Verified live against
  `wss://api.upbit.com/websocket/v1` (2026-12-06): sending a new subscription
  array on an open connection replaces the previous subscription (subscribing
  to a new code alone stops delivery of earlier codes, while re-sending the
  combined list keeps earlier codes without doubling updates). Because Upbit
  emits a fresh `SNAPSHOT` orderbook frame for already-subscribed markets on
  re-subscribe that can be older than the latest `REALTIME` orderbook, the
  recorder ignores any orderbook whose venue `timestamp` is older than the
  last applied orderbook for that market.
- **Recorded instruments:** the file `MARKET_DATA_RECORDED_INSTRUMENTS` names
  lists Upbit market codes (`QUOTE-BASE`), and nothing else:

  ```json
  { "instruments": [{ "market": "KRW-BTC" }, { "market": "KRW-ETH" }] }
  ```

- **Lookup:** at startup and whenever the file changes, the recorder looks each
  market up on `UPBIT_REST_URL` (`/v1/orderbook/instruments?markets=...`).

| Variable | Default |
| --- | --- |
| `UPBIT_WS_URL` | `wss://api.upbit.com/websocket/v1` |
| `UPBIT_REST_URL` | `https://api.upbit.com` |

### Output

```text
MARKET_DATA_ROOT/upbit/events/<market>/YYYY/MM/DD/START_STOP.avro
```

- **One event stream** of Avro OCF segments, schema
  [upbit_market_event.avsc](../../../crates/market_data/schemas/upbit_market_event.avsc),
  sharing the `LevelPayload` union and `replay::level_archive` reader with the
  other level-book venues.
- **Segment naming and rotation** are shared with the other public websocket
  recorders; see
  [Shared Layout](../../reference/market-data-spec/public-feeds.md#shared-layout).

### Backfill

None: Upbit is live-only. See
[Data Backfill](../../operations/data-backfill/README.md).

### Venue documentation

- [Upbit Developer Center — API Overview](https://global-docs.upbit.com/reference/api-overview)
- [Upbit WebSocket Orderbook](https://global-docs.upbit.com/reference/websocket-orderbook)
- [Upbit WebSocket Trades](https://global-docs.upbit.com/reference/websocket-trade)
