# Bitget Market Data

Live-only incremental level-book and trade feed for Bitget spot and USDT-settled linear perpetuals.

| | |
| --- | --- |
| **Products & IDs** | Spot (`BITGET.BTCUSDT`) and USDT-settled linear perpetuals (`BITGET.BTCUSDTP`) |
| **Book** | Incremental diffs (`books50`, 50 levels/side at 20 ms cadence, `seq`/`pseq`-sequenced) plus 1-minute full book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Trades lead** — the Engine applies each trade to the book on arrival |
| **Clock** | Replay on `receivedTimestampNs`; matching-engine `data[].ts` / `data[].T` in `timestampNs` and outer publish `ts` in `eventTimestampNs` (`supports_venue_time`: **yes**) |
| **Seeding & backfill** | Seeds from subscribe snapshot and 1-minute book images (live waits for a snapshot, ≤ 60 s); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (0 book lead) · market-data-only |
| **Units** | Base units (`BASE_UNIT_VENUES`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |

::: warning Watch out
- **Reverse-chronological trade batches:** Bitget sends multi-trade `publicTrade` arrays newest-first; the parser reverses each batch before archiving and publishing so rows stay chronological.
- **Venue-to-recorder latency bursts:** both book and trade streams share one clock, but transit delay spikes in bursts (up to ~249 ms p99 on spot `books50` and ~308 ms max on perp book in 2026-12-07 recordings).
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "spot" | "perp", "symbol": "BTCUSDT"}`. Spot and USDT perpetual markets share the same `BTCUSDT` spelling, so `category` is required.
- **Instrument ID:** the native symbol for spot (`BITGET.BTCUSDT`) and the symbol plus `P` for a USDT perpetual (`BITGET.BTCUSDTP`), defined in `crates/venues/src/bitget.rs`.
- **Validation:** at startup (and on config refresh), the recorder resolves instruments via `GET /api/v3/market/instruments` (`category=SPOT` or `category=USDT-FUTURES`) and refuses unlisted symbols, delivery/non-perpetual contracts, non-USDT-settled perpetuals, invalid symbol spellings, or duplicate instrument names.
- **Units:** both spot and USDT-settled linear perpetuals report order book and trade quantities directly in base units (`BASE_UNIT_VENUES`), so no `instrument-metadata.json` contract multiplier entries are needed.
- **Market definitions:** each segment header carries `instrument`, `category`, `symbol`, `base`, `quote`, `tick_size`, `qty_step`, `min_size`, and `min_notional` under `market_definition`; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue endpoint & channels:** Bitget v3 public WebSocket (`wss://ws.bitget.com/v3/ws/public`) with `instType` set to `"spot"` or `"usdt-futures"`, subscribing to `books50` (default, 20 ms cadence) or `books` (full depth / 1,000 levels, 50 ms cadence) plus `publicTrade`.
- **Incremental diffs (`books50`):** sends a full 50-level-per-side venue snapshot immediately on subscribe (`action: "snapshot"`), followed by `seq`/`pseq`-sequenced level changes at ~20 ms cadence (~48–49 msg/s, `action: "update"`). Bitget explicitly sends `"0"` sizes for levels that leave the top 50.
- **Minute book images:** the recorder maintains a local book per market and archives a full `Snapshot` row every minute (`timestampNs == receivedTimestampNs`, so `replay::venue_time` returns `None`, and `eventTimestampNs` is `null`) so replay can seed close to any start time.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades and book alignment

- **Public trades (`publicTrade`):** emits `action: "update"` frames containing an array of trade objects (`i` trade ID, `p` price, `v` base-unit size, `S` `"buy"`/`"sell"` aggressor side, `T` fill timestamp in ms).
- **Chronological ordering & snapshot filtering:** Bitget sends multi-trade `publicTrade` arrays newest-first; the parser reverses each batch so rows are archived and published chronologically. Any `action: "snapshot"` frame on `publicTrade` is ignored so historical trades are never archived as live prints.
- **Non-positive prints:** trades without a positive price and size are dropped by the normalizer (`level_events::is_print`), so replay and the live stream agree.
- **Trades lead the book:** measured on live `BTCUSDT` spot and USDT perpetual streams on 2026-12-07, `publicTrade` publish lag (`outer_ts - T`) was 1 ms p50 (2–5 ms p99), while `books50` pushes on a 20 ms cadence. Across 238 spot trades and 1,771 perpetual trades over 25 s each, 100.0% arrived with `T >= last_book_ts` (0.0% after a book update stamped past the trade).
- **Local trade book-cleaning:** `SourceExchange::trades_lead_the_book` is `true`, so the Engine applies each trade to its local book on arrival.
- **Simulation:** uses `QueueModel::Levels` with `images: false` and `book_lead_ns: 0`; see [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#bitget-spot-and-perpetual).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Live runs on the strategy's receive time.
- **Venue timestamps:** millisecond inner matching-engine timestamps (`data[].ts` for `books50`/`books`, `data[].T` for `publicTrade`) are archived in `timestampNs` and exposed as `venue_timestamp_ns` during replay. The outer envelope publish timestamp (`ts`, ms) is preserved in `eventTimestampNs` (`null` when absent on the wire or on synthetic minute images).
- **Clock stability & `supports_venue_time`:** book and trade timestamps share one matching-engine clock (outer publish lag `pub - inner_ts` is 1–4 ms p50), and the venue-to-recorder delay (`receivedTimestampNs - timestampNs`) grows in bursts: on 2026-12-07 65 s test recordings, trade delay was 59 / 91 / 105 ms (p50 / p90 / p99, 111 ms max) on `BITGET.BTCUSDT` and 57 / 87 / 121 ms (300 ms max; book up to 308 ms max) on `BITGET.BTCUSDTP`, with spot `books50` reaching 249 ms p99 in the live benchmark below. Because both streams share one clock and the trip to the recorder varies in bursts, `supports_venue_time` is `true` (same as Bybit and OKX; see [Venue Time](../../concepts/execution-and-simulator-semantics.md#venue-time)).

## Gaps and Validity

- **`seq`/`pseq` sequence gaps:** on `action: "update"` where `pseq != last_seq`, the recorder invalidates the market's local book, stops archiving incrementals for that market, and sends `unsubscribe` + `subscribe` on the book topic to trigger a fresh `action: "snapshot"`. Three consecutive gaps on one market exit the recorder with an error.
- **Seeding:** `SourceExchange::feed_waits_for_a_snapshot` is `true` because Bitget writes a full venue snapshot on subscribe and a minute book image from its first recording.
- **Connection loss, silence, & heartbeats:** heartbeats send plain-text `"ping"` every 20 s and accept `"pong"`. Any WebSocket error, EOF, `Close` frame, or 60 s of silence exits the recorder with an error so systemd restarts it and any recording gap shows in the segment filenames.
- **Disconnects & backfill:** Bitget is live-only with no backfill.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `bitget_recorder` (`crates/market_data/src/bitget/`), run as one systemd unit per category (`monte-recorder-bitget-spot` with `BITGET_CATEGORY=spot` and `monte-recorder-bitget-perp` with `BITGET_CATEGORY=perp`).
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "bitget-perp",
    "binary": "bitget_recorder",
    "extra_env": {
      "BITGET_CATEGORY": "perp"
    },
    "instruments": [
      { "category": "perp", "symbol": "BTCUSDT" },
      { "category": "perp", "symbol": "ETHUSDT" }
    ]
  }
  ```

  For spot, use `"name": "bitget-spot"`, `"BITGET_CATEGORY": "spot"`, and `"category": "spot"` entries. For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** Bitget books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "BITGET.BTCUSDTP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `BITGET_CATEGORY` | *(none)* | `spot` or `perp`; required per production unit |
  | `BITGET_BOOK_CHANNEL` | `books50` | `books50` (20 ms cadence, 50 levels) or `books` (50 ms cadence, full depth) |
  | `BITGET_SPOT_WS_URL` | `wss://ws.bitget.com/v3/ws/public` | Optional spot WebSocket override (tests default to local fakes) |
  | `BITGET_PERP_WS_URL` | `wss://ws.bitget.com/v3/ws/public` | Optional perp WebSocket override |
  | `BITGET_WS_URL` | *(none)* | Fallback WebSocket override for both categories |
  | `BITGET_REST_URL` | `https://api.bitget.com` | Optional REST endpoint override |

  Also uses standard recorder vars: `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`, `SEGMENT_SECONDS`, `AVRO_CODEC`.

### Output

```text
MARKET_DATA_ROOT/bitget/<category>/events/<SYMBOL>/YYYY/MM/DD/<start>_<end>.avro
```

- Example: `bitget/perp/events/BTCUSDT/2026/12/07/...avro`.
- **Schema:** [bitget_market_event.avsc](../../../crates/market_data/schemas/bitget_market_event.avsc), replayed via `crates/market_data/src/replay/bitget.rs` and the shared `level_archive` reader.

::: details Venue stream and transport benchmark (2026-12-07)
Bitget exposes both v3 (`wss://ws.bitget.com/v3/ws/public`) and v2 (`wss://ws.bitget.com/v2/ws/public`) public WebSocket endpoints with multiple depth channels (`books50`, `books`, `books5`, `books1`, `books15`). We benchmarked them side by side on live `BTCUSDT` spot and USDT perpetual streams for 25 seconds each on 2026-12-07 from the same host:

| Category | Venue stream / transport | Rate (msg/s) | Avg size (B/msg) | `rx - inner_ts` p50 / p90 / p99 (ms) | `pub - inner_ts` p50 / p99 (ms) | Depth (bids/asks) |
| --- | --- | ---: | ---: | --- | --- | --- |
| Spot | **v3 `books50` (20 ms, incremental)** | 47.8 | 587 | 91.0 / 142.0 / 249.0 | 4.0 / 7.0 | 50 / 50 |
| Spot | v3 `books` (50 ms, incremental) | 19.4 | 1305 | 79.0 / 91.0 / 154.0 | 4.0 / 5.0 | 1000 / 1000 |
| Spot | v3 `books5` (10 ms, snapshot) | 60.0 | 409 | 74.0 / 87.0 / 117.0 | 1.0 / 4.0 | 5 / 5 |
| Spot | v3 `books1` (1 ms, snapshot) | 97.2 | 222 | 93.0 / 142.0 / 333.0 | 2.0 / 6.0 | 1 / 1 |
| Spot | v2 `books` (50 ms, incremental) | 19.5 | 1090 | 82.0 / 101.0 / 168.0 | 2.0 / 5.0 | 500 / 500 |
| Spot | v2 `books15` (100 ms, snapshot) | 9.9 | 885 | 98.0 / 168.0 / 252.0 | 2.0 / 4.0 | 15 / 15 |
| Perp | **v3 `books50` (20 ms, incremental)** | 48.6 | 734 | 76.0 / 89.0 / 117.0 | 2.0 / 4.0 | 50 / 50 |
| Perp | v3 `books` (50 ms, incremental) | 19.6 | 2735 | 72.0 / 106.0 / 182.0 | 3.0 / 5.0 | 1000 / 1000 |
| Perp | v3 `books5` (10 ms, snapshot) | 80.5 | 387 | 70.0 / 81.0 / 102.0 | 1.0 / 3.0 | 5 / 5 |
| Perp | v3 `books1` (1 ms, snapshot) | 248.8 | 224 | 81.0 / 100.0 / 127.0 | 1.0 / 4.0 | 1 / 1 |
| Perp | v2 `books` (100 ms, incremental) | 9.8 | 4397 | 78.0 / 94.0 / 201.0 | 2.0 / 5.0 | 500 / 500 |
| Perp | v2 `books15` (100 ms, snapshot) | 9.3 | 803 | 74.0 / 99.0 / 229.0 | 2.0 / 5.0 | 15 / 15 |

**Chosen venue stream:** v3 `books50` (20 ms cadence, 50-level-per-side incremental with `seq`/`pseq`) plus `publicTrade` on `wss://ws.bitget.com/v3/ws/public`.

- `books50` delivers 2.5× higher update cadence than v3 `books` (20 ms vs 50 ms) and 5× higher cadence than v2 `books` on USDT perpetuals (20 ms vs 100 ms), with ~55–73% smaller messages than v3 `books` and full 50-level depth per side (versus 1 or 5 levels on `books1`/`books5`).
- Both `books50` and `books` observed 0 sequence gaps and 0 crossed/locked books during benchmarking; `BITGET_BOOK_CHANNEL=books` can be selected if 1,000-level depth is needed at 50 ms cadence.
:::
