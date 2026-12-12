# Gate (gate.io) Market Data

Live-only incremental OBU level-book and trade feed for Gate spot and USDT-settled linear perpetuals.

| | |
| --- | --- |
| **Products & IDs** | Spot (`GATE.BTCUSDT`) and USDT-settled linear perpetuals (`GATE.BTCUSDTP`) |
| **Book** | Incremental OBU diffs (`ob.<PAIR>.50`, 50 levels/side at ~20 ms cadence, `U`/`u`-sequenced) plus 1-minute full book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Mixed; book often leads in bursts** — local trade book-cleaning is **off** |
| **Clock** | Replay on `receivedTimestampNs`; microsecond venue `t_us` / `create_time_us` in `timestampNs` and publish `time_us` in `eventTimestampNs` (`supports_venue_time`: **no**) |
| **Seeding & backfill** | Seeds from subscribe snapshot and 1-minute book images (live waits for a snapshot, ≤ 60 s); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (200 ms book lead) · market-data-only |
| **Units** | Spot in base units; **perpetuals in contracts** scaled via `instrument-metadata.json` (`quanto_multiplier`) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |

::: warning Watch out
- **Perpetual sizes are contracts:** replay and live scale `GATE.*P` sizes exclusively via `instrument-metadata.json` (`quanto_multiplier`). The recorder refuses to start if a perpetual's multiplier is missing or mismatched.
- **Bursty trade lag breaks trade-leads-book assumptions:** OBU stays at ~47 ms delay while trades lag in bursts up to 380–645 ms on perpetuals, so 28–49% of trades arrive after the book update that already removed their liquidity. `SourceExchange::trades_lead_the_book` is off and simulation uses a 200 ms book lead.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "spot" | "perp", "symbol": "BTC_USDT"}`. Spot and perpetual markets share the same `BASE_QUOTE` spelling, so `category` is required.
- **Instrument ID:** base and quote without the underscore, plus `P` for a perpetual (`GATE.BTCUSDT` for spot, `GATE.BTCUSDTP` for USDT perpetual), defined in `crates/venues/src/gate.rs`.
- **Validation:** at startup (and on config refresh), the recorder refuses unlisted symbols, inverse or non-USDT-settled futures contracts, malformed pair names, or duplicate instrument names.
- **Units:** spot sizes are in base units and need no metadata entry. Perpetual sizes are contracts: replay and live consumers scale them by the instrument's `instrument-metadata.json` multiplier (`quanto_multiplier`), and by nothing else. The recorder refuses to start if a perpetual's `quanto_multiplier` is missing from or differs from `instrument-metadata.json`.
- **Market definitions:** each segment header carries `instrument`, `category`, `symbol`, `base`, `quote`, `tick_size`, `qty_step`, `contract_value` (`quanto_multiplier` on perpetuals), `min_size`, and `min_notional` under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue endpoints & channels:** `spot.obu` / `spot.trades` on `wss://api.gateio.ws/ws/v4/?timeUnit=microsecond`, and `futures.obu` / `futures.trades` on `wss://fx-ws.gateio.ws/v4/ws/usdt?timeUnit=microsecond`.
- **OBU (`ob.<PAIR>.50`):** sends a full 50-level-per-side venue snapshot immediately on subscribe (`full: true`) followed by incremental updates at ~20 ms cadence (~50 msg/s) carrying `U` (first update ID) and `u` (last update ID). Gate explicitly sends zero-size updates for levels that leave the top 50.
- **Minute book images:** the recorder maintains a local book per market and archives a full `Snapshot` row every minute (`timestampNs == receivedTimestampNs`, so `replay::venue_time` returns `None`) so replay can seed close to any start time.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades and book alignment

- **Spot trades (`spot.trades`):** emits one trade object per frame with explicit `"buy"` / `"sell"` aggressor side and base-unit `amount`.
- **Perpetual trades (`futures.trades`):** emits an array of trades per frame with signed contract `size` (positive = buyer-initiated, negative = seller-initiated); the recorder normalizes aggressor side from the sign and stores `abs(size)`.
- **Non-positive prints:** trades without a positive price and size are dropped by the normalizer (`level_events::is_print`), so replay and the live stream agree.
- **Mixed ordering; book often leads in bursts:** measured on 65 seconds of live data on 2026-12-06 across `BTC_USDT` and `ETH_USDT` spot and USDT perpetuals, OBU delay stayed steady (~47 ms median), while the trade stream lagged in bursts (up to 90 ms on spot, 380–645 ms on perpetuals). As a result, 28–36% of spot trades and 35–49% of perpetual trades arrived after the OBU update that had already removed their liquidity (with `t_us > create_time_us`).
- **No local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `false` so late-arriving trades do not erroneously consume fresh resting liquidity.
- **Simulation:** uses `QueueModel::Levels` with `images: false` and a 200 ms book lead (`GATE_BOOK_LEAD_NS`); see [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#gate-spot-and-perpetual).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Live runs on the strategy's receive time.
- **Microsecond venue timestamps:** both WebSocket connections pass `?timeUnit=microsecond`, storing `result.t_us` (OBU) and `result.create_time_us` (trades) at nanosecond resolution in `timestampNs` (exposed as `venue_timestamp_ns` during replay). The outer envelope publish timestamp (`time_us`, falling back to `time_ms` / `time`) is preserved in `eventTimestampNs` (`null` when absent on the wire, as on the initial `spot.obu` snapshot, and on synthetic minute images).
- **Observed publish lag (`time_us - inner_ts` on live `BTC_USDT`, 2026-12-06):**
  - `spot.obu`: p50 0.48 ms / p99 1.25 ms
  - `spot.trades`: p50 1.19 ms / p99 7.33 ms
  - `futures.obu`: p50 0.52 ms / p99 42.86 ms
  - `futures.trades`: p50 12.67 ms / p99 108.72 ms
- **`supports_venue_time`:** `false` — because OBU stays at a steady delay while trades lag in bursts with earlier match times, monotonic venue-time clamping would collapse to receive time (same rationale as Coinbase).

## Gaps and Validity

- **OBU sequence gaps:** on `U > prev_u + 1`, the recorder invalidates the market's local book, stops archiving incrementals for that market, and sends `unsubscribe` + `subscribe` on `<prefix>.obu` to trigger a fresh `full: true` venue snapshot. Three consecutive gaps on one market exit the recorder with an error.
- **Seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true` because Gate writes a full venue snapshot on subscribe and a minute book image from its first recording.
- **Connection loss & silence:** any WebSocket error, EOF, `Close` frame, or 60 s of silence exits the recorder with an error so systemd restarts it and any recording gap shows in the segment filenames.
- **Disconnects & backfill:** Gate is live-only with no backfill.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `gate_recorder` (`crates/market_data/src/gate/`), run as one systemd unit per category (`monte-recorder-gate-spot` with `GATE_CATEGORY=spot` and `monte-recorder-gate-perp` with `GATE_CATEGORY=perp`).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "gate-perp",
    "binary": "gate_recorder",
    "extra_env": {
      "GATE_CATEGORY": "perp"
    },
    "instruments": [
      { "category": "perp", "symbol": "BTC_USDT" },
      { "category": "perp", "symbol": "ETH_USDT" }
    ]
  }
  ```

  For spot, use `"name": "gate-spot"`, `"GATE_CATEGORY": "spot"`, and `"category": "spot"` entries. For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **`instrument-metadata.json` (required for perpetuals):** every `GATE.*P` instrument must have its `quanto_multiplier` registered in `crates/market_data/config/instrument-metadata.json` (spot markets need no entry):

  ```json
  "GATE.BTCUSDTP": {
    "quantity_multiplier": 0.0001
  }
  ```

  Verify all entries against Gate's live `/api/v4/futures/usdt/contracts` `quanto_multiplier`:

  ```sh
  PYTHONPATH=src python3 scripts/market_data/check_instrument_metadata.py --exchanges gate
  ```

- **Strategy `feed_settings` (optional):** Gate books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "GATE.BTCUSDTP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `GATE_CATEGORY` | *(none)* | `spot` or `perp`; required per production unit |
  | `GATE_OBU_DEPTH` | `50` | `50` (20 ms cadence) or `400` (100 ms cadence) |
  | `GATE_SPOT_WS_URL` | `wss://api.gateio.ws/ws/v4/?timeUnit=microsecond` | Optional spot WebSocket override (tests default to local fakes) |
  | `GATE_PERP_WS_URL` | `wss://fx-ws.gateio.ws/v4/ws/usdt?timeUnit=microsecond` | Optional perp WebSocket override |
  | `GATE_WS_URL` | *(none)* | Fallback WebSocket override for both categories |
  | `GATE_REST_URL` | `https://api.gateio.ws` | Optional REST endpoint override |

  Also uses standard recorder vars: `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`.

### Output

```text
MARKET_DATA_ROOT/gate/<category>/events/<PAIR>/YYYY/MM/DD/<start>_<end>.avro
```

- Example: `gate/perp/events/BTC_USDT/2026/12/06/...avro`.
- **Schema:** [gate_market_event.avsc](../../../crates/market_data/schemas/gate_market_event.avsc), replayed via `crates/market_data/src/replay/gate.rs` and the shared `level_archive` reader.

::: details Feed and transport benchmark (2026-12-06)
Gate offers four public book channels (`obu` 50-level, `obu` 400-level, `order_book_update`, and `book_ticker`) over JSON WebSocket and binary SBE WebSocket endpoints (`wss://api.gateio.ws/ws/v4/ws/spot/sbe` and `wss://fx-ws.gateio.ws/v4/ws/usdt/sbe`). We benchmarked them side by side on live `BTC_USDT` spot and USDT perpetual streams for 30 seconds each on 2026-12-06 from the same host:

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

**Chosen feed:** JSON `spot.obu` / `futures.obu` at depth 50 (`ob.<PAIR>.50`, 20 ms) plus `spot.trades` / `futures.trades` with `?timeUnit=microsecond`.

- Among JSON book channels, `obu.50` delivers 5× higher cadence than spot `order_book_update` / `obu.400` (20 ms vs 100 ms), 2.5× deeper book and 1.10 ms lower matched-`u` latency than perp `order_book_update` (50 vs 20 levels), and avoids `book_ticker`'s BBO-only limit and 2.3–7.8 ms extra publish lag. It also sends a full in-band WebSocket snapshot on subscribe without REST snapshot stitching.
- Binary SBE `obu.50` saves ~36–44% wire bandwidth and was 2.22 ms faster at p50 on spot, but showed no latency improvement on USDT perpetuals (+0.16 ms p50, +24.79 ms p99). Because Gate's SBE schema is versioned and still evolving across channels while JSON `?timeUnit=microsecond` is uniform across spot and perpetuals, we start with JSON `obu.50`; switching spot to SBE is a clear follow-up if ~2 ms spot book latency becomes material.
:::
