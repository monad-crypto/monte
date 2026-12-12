# Travix Market Data

- **Travix publishes aggregate price levels and trades.** We record its
  perpetual markets from two public WebSocket channels per market:
  `v1_orderbook/<pair_id>` and `v1_trades/<pair_id>`.
- **The book arrives as one full venue snapshot on subscribe, then strictly
  sequenced level deltas** tagged with a `book_epoch` and an FNV-1a 64-bit
  `checksum` over the top 20 levels per side.
- **We record one event stream per market** (`travix/events/<market_dir>/`)
  and archive minute book images built from the recorder's local book so
  replay and late-joining live consumers can seed cleanly.
- **It is live-only.** A stopped recorder leaves a gap nothing can backfill.

Order entry: [Travix Order Entry](../order-entry/travix.md).
Shared recorder settings: [Live Recording Setup](../../operations/recorder-setup/README.md).
Venue: [Travix](https://www.travix.finance/).

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
- [Gaps and Validity](#gaps-and-validity)
- [Recording and Development](#recording-and-development)

## Instruments

- **Native ID:** the venue contract pair symbol (`"BTC-USDC"`, `"ETH-USDC"`,
  `"MON-USDC"`), resolved via `GET /api/v1/contract/pairs` and
  `GET /api/v1/contract/pairs/{id}` on the configured REST endpoint (default
  `https://beta.perp.travix.finance`).
- **Instrument ID:** `<BASE><QUOTE>P` (`BTC-USDC` is `TRAVIX.BTCUSDCP`,
  `MON-USDC` is `TRAVIX.MONUSDCP`), from `crates/venues/src/travix.rs`.
- **Units:** quantities are in base units (`BASE_UNIT_VENUES`), so no
  `instrument-metadata.json` entry is needed.
- **Market definition:** each segment's header carries `instrument`,
  `venue_symbol`, `pair_id`, `base`, `quote`, `price_tick`, `quantity_step`,
  `min_quantity`, `max_quantity`, `min_notional`, `max_leverage`, and
  `default_leverage` under `market_definition`, so any recorded market replays
  and registers without a checked-in config. See
  [Market Definitions](../../architecture/market-definitions.md).

## Book and Trades

Book:

- **One venue snapshot, then level deltas.** `v1_orderbook/<pair_id>` sends an
  initial snapshot (`event: "snapshot"`, levels as `[price, quantity]` tuples),
  then incremental level deltas (`event: "orderbook"`, levels as
  `{"price", "quantity"}` objects where `"0"` removes the level).
- **Sequence, epoch, and checksum validation.** Every incremental update must
  advance `sequence` by exactly 1 within the same `book_epoch`. After applying
  each snapshot or delta, the recorder verifies the book is not crossed and
  recomputes Travix's FNV-1a 64-bit checksum over the top `checksum_depth`
  (default 20) bids and asks (`bids|<p>:<q>;...|asks|<p>:<q>;...`, with
  leading/trailing zeros stripped from each decimal).
- **Minute book images.** While the local book is valid, the recorder archives
  a full book snapshot image every minute (at the minute boundary) so replay
  and late-joining live consumers seed from a complete book.
- **Depth cap:** `caps_book_depth` is `true` and the Engine trims levels beyond
  `max_book_depth_bps` (200 bps by default) of the midpoint.
- **Seeding:** `feed_waits_for_a_snapshot` is `true`; a consumer waits for a
  snapshot (venue snapshot or minute image) before marking the feed valid.

Trades:

- **Public prints** arrive on `v1_trades/<pair_id>` with `price`, `quantity`,
  `taker_is_long`, `timestamp` (milliseconds), and `trade_id`. The aggressor
  side is `Buy` when `taker_is_long` is `true` and `Sell` otherwise.
- **Book vs. trades:** `trades_lead_the_book` is `false`. The simulator queue
  model (`QueueModel::for_instrument`) returns `None` until live production
  volume allows measuring book-vs-trade lead directly.

Clock:

- **Replay runs on the recorder's receive time (`receivedTimestampNs`).**
  Travix's `v1_orderbook` frames do not carry a venue timestamp, so book rows
  record `timestampNs = receivedTimestampNs`. Trade rows carry the venue's
  millisecond `timestamp` converted to nanoseconds in `timestampNs` (falling
  back to `receivedTimestampNs` if absent). See
  [Timestamps](../../concepts/timestamps.md).

## Gaps and Validity

- **Live-only.** A stopped recorder leaves a gap; only an independent
  recording can fill it.
- **Gap, epoch, checksum, or crossed-book recovery.** On any sequence gap,
  `book_epoch` change, FNV-1a64 checksum mismatch, or crossed book, the
  recorder logs a warning, emits an empty-snapshot unseed marker to both the
  Avro archive and the live NATS stream, drops subsequent deltas until a fresh
  snapshot arrives, and unsubscribes and resubscribes `v1_orderbook/<pair_id>`.
  Three consecutive resyncs on one market without a contiguous update exit the
  recorder with an error so systemd restarts it.
- **Heartbeat and silence.** The recorder sends `{"type":"ping"}` every 25 s
  (matching Travix's web client) and exits on WebSocket error, close, or
  silence beyond the default silence limit.

## Recording and Development

Environment variables (beyond the shared recorder settings):

- `TRAVIX_REST_URL` (alias `TRAVIX_API_URL`): REST base URL for contract pair
  discovery. Defaults to `https://beta.perp.travix.finance`.
- `TRAVIX_WS_URL` (alias `TRAVIX_PUBLIC_WS_URL`): public WebSocket URL.
  Defaults to `wss://beta.perp.travix.finance/ws`.
- `MARKET_DATA_RECORDED_INSTRUMENTS`: path to a JSON file listing native
  symbols, e.g. `{"instruments": [{"symbol": "BTC-USDC"}, {"symbol": "MON-USDC"}]}`.

Quick local smoke run (against staging where orderbooks are active):

```bash
printf '{"instruments":[{"symbol":"BTC-USDC"}]}\n' > /tmp/travix-recorded.json
MARKET_DATA_ROOT=/tmp/travix-md \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/travix-recorded.json \
TRAVIX_REST_URL=https://perp.travix.so \
TRAVIX_WS_URL=wss://perp.travix.so/ws \
RUN_SECONDS=15 \
cargo run -p monte-market-data-recorder --bin travix_recorder
```

Implementation:

- Market definitions: `crates/venues/src/travix.rs`
- Recorder: `crates/market_data/src/travix/mod.rs` (and `wire.rs`), binary
  `crates/market_data_recorder/src/bin/travix_recorder.rs`
- Avro schema: `crates/market_data/schemas/travix_market_event.avsc`
- Replay source: `crates/market_data/src/replay/travix.rs`
