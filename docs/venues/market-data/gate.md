# Gate (gate.io) Market Data

- **We record Gate spot and USDT-settled linear perpetuals.**
- **Level book, incremental (OBU).** The `spot.obu` and `futures.obu` channels
  (`ob.<PAIR>.50`) send a full 50-level venue snapshot on subscribe
  (`full: true`) followed by `U`/`u`-sequenced level changes every ~20 ms. The
  recorder keeps the local book and writes a full book image every minute so
  replay can seed close to any start time.
- **Perpetual sizes are contracts,** scaled to base units by the instrument's
  `instrument-metadata.json` multiplier (`quanto_multiplier`).
- **Trades do not reliably lead the book.** OBU stays at ~47 ms delay while
  the trade stream lags in bursts (up to ~380-645 ms on USDT perpetuals), so
  28-49% of trades arrive after the OBU update that already removed their
  liquidity. Local trade book-cleaning (`SourceExchange::trades_lead_the_book`)
  is therefore **disabled**, and the simulator uses a 200 ms book lead.
- **Microsecond venue time.** Both WebSocket connections pass
  `?timeUnit=microsecond`, storing `t_us` (OBU) and `create_time_us` (trades)
  at nanosecond resolution in `timestampNs` (exposed as `venue_timestamp_ns`
  during replay) and the outer envelope publish time (`time_us`) in
  `eventTimestampNs`.
- **Live-only.** Gate cannot be backfilled: a stopped recorder leaves a gap.

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
- [Gaps and Validity](#gaps-and-validity)
- [Recording and Development](#recording-and-development)

## Instruments

- **Native ID:** `{"category": "spot" | "perp", "symbol": "BTC_USDT"}`. Spot
  and perpetual markets share the same `BASE_QUOTE` spelling, so `category` is
  required.
- **Instrument ID:** base and quote without the underscore, plus `P` for a
  perpetual (`GATE.BTCUSDT` for spot, `GATE.BTCUSDTP` for USDT perpetual),
  defined in `crates/venues/src/gate.rs`.
- **Market definition:** each segment's header carries `instrument`,
  `category`, `symbol`, `base`, `quote`, `tick_size`, `qty_step`,
  `contract_value` (`quanto_multiplier` on perpetuals), `min_size`, and
  `min_notional` under `market_definition`; see
  [Market Definitions](../../architecture/market-definitions.md).
- **Perpetual sizes are contracts.** Replay and live consumers scale them by
  the instrument's `instrument-metadata.json` multiplier, and by nothing else.
  The recorder refuses to start if a perpetual's `quanto_multiplier` is missing
  from or differs from `instrument-metadata.json`. Spot sizes are in base units
  and need no entry.
- **Which markets can be recorded:** the recorder refuses unlisted symbols,
  inverse or non-USDT-settled futures contracts, malformed pair names, or
  duplicate instrument names.

## Book and Trades

### The book

- **Venue channels:** `spot.obu` / `spot.trades` on
  `wss://api.gateio.ws/ws/v4/?timeUnit=microsecond`, and `futures.obu` /
  `futures.trades` on `wss://fx-ws.gateio.ws/v4/ws/usdt?timeUnit=microsecond`.
- **OBU (`ob.<PAIR>.50`):** sends a 50-level-per-side venue snapshot
  immediately on subscribe (`full: true`) and incremental updates at ~20 ms
  cadence (~50/s) carrying `U` (first update ID) and `u` (last update ID).
  Gate explicitly sends zero-size updates for levels that leave the top 50.
- **Minute book images:** the recorder maintains a local book per market and
  archives a full `Snapshot` row every minute (`timestampNs == receivedTimestampNs`,
  so `replay::venue_time` returns `None`).
- **Book depth cap:** the Engine caps Gate books to `max_book_depth_bps`
  (default 200 bps); see
  [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades

- **`spot.trades`** emits one trade object per frame with explicit `"buy"` /
  `"sell"` aggressor side and base-unit `amount`.
- **`futures.trades`** emits an array of trades per frame with signed contract
  `size` (positive = buyer-initiated, negative = seller-initiated); the
  recorder normalizes aggressor side from the sign and stores `abs(size)`.
- **Trades without a positive price and size** are dropped by the normalizer
  (`level_events::is_print`), so replay and the live stream agree.

### Trades against the book

- **Mixed ordering; book often leads in bursts.** Measured on 65 seconds of
  live data on 2026-12-06 across `BTC_USDT` and `ETH_USDT` spot and USDT
  perpetuals: OBU delay stayed steady (~47 ms median), while the trade stream
  lagged in bursts (up to 90 ms on spot, 380-645 ms on perpetuals). As a
  result, 28-36% of spot trades and 35-49% of perpetual trades arrived after
  the OBU update that had already removed their liquidity (with `t_us > create_time_us`).
- **No local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is
  `false` for Gate so late-arriving trades do not erroneously consume fresh
  resting liquidity.
- **In simulation,** Gate uses `QueueModel::Levels` with `images: false` and a
  200 ms book lead (`GATE_BOOK_LEAD_NS`); see
  [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#gate-spot-and-perpetual).

### Clock

Replay runs on `receivedTimestampNs` (socket-read time) and populates
`venue_timestamp_ns` from Gate's microsecond inner event/execution time
(`result.t_us` for OBU, `result.create_time_us` for trades). The recorder also
preserves Gate's outer envelope publish timestamp (`time_us`, falling back to
`time_ms` / `time`) in `eventTimestampNs` (`null` when absent on the wire, as
on the initial `spot.obu` snapshot, and on synthetic minute images). On live
`BTC_USDT` data (2026-12-06), `time_us - inner_ts` was p50 0.48 ms / p99 1.25 ms
on `spot.obu`, p50 1.19 ms / p99 7.33 ms on `spot.trades`, p50 0.52 ms / p99
42.86 ms on `futures.obu`, and p50 12.67 ms / p99 108.72 ms on `futures.trades`.

Because OBU stays at a steady delay while trades lag in bursts with earlier
match times, monotonic venue-time clamping would collapse to receive time;
`supports_venue_time` is therefore `false` (same rationale as Coinbase). Live
runs on the strategy's receive time.

### Feed and transport benchmark

Gate offers four public book channels (`obu` 50-level, `obu` 400-level,
`order_book_update`, and `book_ticker`) over JSON WebSocket and binary SBE
WebSocket endpoints (`wss://api.gateio.ws/ws/v4/ws/spot/sbe` and
`wss://fx-ws.gateio.ws/v4/ws/usdt/sbe`). We benchmarked them side by side on
live `BTC_USDT` spot and USDT perpetual streams for 30 seconds each on
2026-12-06 from the same host:

| Category | Feed / transport | Rate (msg/s) | Avg size (B/msg) | `rx - inner_ts` p50 / p90 / p99 (ms) | `pub - inner_ts` p50 / p99 (ms) | Matched `u` delta vs JSON `obu.50` p50 (ms) |
| --- | --- | ---: | ---: | --- | --- | ---: |
| Spot | JSON `spot.obu` (`ob.*.50`, 20 ms) | 44.7 | 335 | 71.41 / 71.77 / 73.39 | 0.48 / 1.25 | 0.00 (baseline) |
| Spot | JSON `spot.obu` (`ob.*.400`, 100 ms) | 10.2 | 658 | 72.13 / 72.79 / 78.40 | 1.16 / 2.79 | +0.45 |
| Spot | JSON `spot.order_book_update` (100 ms) | 10.1 | 806 | 71.47 / 72.15 / 73.08 | 1.34 / 2.99 | -0.16 |
| Spot | JSON `spot.book_ticker` (BBO only) | 11.3 | 258 | 74.81 / 81.64 / 99.65 | 4.46 / 29.62 | +2.32 |
| Spot | SBE `spot.obu` (`ob.*.50`, 20 ms) | 41.5 | 193 | 68.65 / 69.46 / 70.61 | — | -2.22 (`n=1245`) |
| Perp | JSON `futures.obu` (`ob.*.50`, 20 ms) | 55.0 | 408 | 71.63 / 72.63 / 119.95 | 0.52 / 42.86 | 0.00 (baseline) |
| Perp | JSON `futures.obu` (`ob.*.400`, 100 ms) | 11.5 | 880 | 71.65 / 74.13 / 138.05 | 1.44 / 49.28 | -0.76 |
| Perp | JSON `futures.order_book_update` (20 ms, 20 lvls) | 52.0 | 479 | 73.31 / 76.39 / 117.63 | 1.82 / 40.83 | +1.10 |
| Perp | JSON `futures.book_ticker` (BBO only) | 44.8 | 249 | 79.60 / 89.47 / 177.84 | 4.80 / 89.26 | +7.80 |
| Perp | SBE `futures.obu` (`ob.*.50`, 20 ms) | 51.7 | 286 | 71.27 / 72.27 / 98.17 | — | +0.16 (`n=1552`) |

**Chosen feed:** JSON `spot.obu` / `futures.obu` at depth 50 (`ob.<PAIR>.50`,
20 ms) plus `spot.trades` / `futures.trades` with `?timeUnit=microsecond`.

- Among JSON book channels, `obu.50` delivers 5x higher cadence than spot
  `order_book_update` / `obu.400` (20 ms vs 100 ms), 2.5x deeper book and
  1.10 ms lower matched-`u` latency than perp `order_book_update` (50 vs 20
  levels), and avoids `book_ticker`'s BBO-only limit and 2.3-7.8 ms extra
  publish lag. It also sends a full in-band WebSocket snapshot on subscribe
  without REST snapshot stitching.
- Binary SBE `obu.50` saves ~36-44% wire bandwidth and was 2.22 ms faster at
  p50 on spot, but showed no latency improvement on USDT perpetuals
  (+0.16 ms p50, +24.79 ms p99). Because Gate's SBE schema is versioned and
  still evolving across channels while JSON `?timeUnit=microsecond` is uniform
  across spot and perpetuals, we start with JSON `obu.50`; switching spot to
  SBE is a clear follow-up if ~2 ms spot book latency becomes material.

## Gaps and Validity

- **OBU sequence gaps:** on `U > prev_u + 1`, the recorder invalidates the
  market's local book, stops archiving incrementals for that market, and sends
  `unsubscribe` + `subscribe` on `<prefix>.obu` to trigger a fresh `full: true`
  venue snapshot. Three consecutive gaps on one market exit the recorder with
  an error.
- **Feed seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true`
  because Gate writes a full venue snapshot on subscribe and a minute book
  image from its first recording.
- **Connection loss and silence:** any WebSocket error, EOF, `Close` frame, or
  60 s of silence exits the recorder with an error so systemd restarts it and
  any recording gap shows in the segment filenames.

## Recording and Development

- **Binary:** `gate_recorder` (`crates/market_data/src/gate/`), run as one
  service unit per category (`GATE_CATEGORY=spot` and `GATE_CATEGORY=perp`).
- **Environment variables:**
  - `GATE_CATEGORY`: `spot` or `perp` (required in production units).
  - `GATE_OBU_DEPTH`: `50` (default, 20 ms cadence) or `400` (100 ms cadence).
  - `GATE_SPOT_WS_URL`, `GATE_PERP_WS_URL`, `GATE_WS_URL`, `GATE_REST_URL`:
    optional endpoint overrides (tests default to local fakes).
  - Standard recorder vars: `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`,
    `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`.
- **On-disk layout:**
  `gate/<category>/events/<PAIR>/YYYY/MM/DD/<start>_<end>.avro`
  (for example `gate/perp/events/BTC_USDT/2026/12/06/...avro`).
- **Schema:** `crates/market_data/schemas/gate_market_event.avsc`, replayed via
  `crates/market_data/src/replay/gate.rs` and the shared `level_archive` reader.
- **Metadata check:**
  `PYTHONPATH=src python3 scripts/market_data/check_instrument_metadata.py --exchanges gate`
  verifies every `GATE.*P` entry in `instrument-metadata.json` against Gate's
  live `/api/v4/futures/usdt/contracts` `quanto_multiplier`.
