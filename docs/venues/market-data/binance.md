# Binance Market Data

Live-only level-book and trade feed for Binance spot and USD-M perpetuals.

| | |
| --- | --- |
| **Products & IDs** | Spot (`BINANCE.BTCUSDT`) and USD-M perpetuals (`BINANCE.BTCUSDTP`) |
| **Book** | Level diffs (`@depth@100ms`) seeded from a 1,000-level REST snapshot, plus 1-minute full book images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Trades lead** — the Engine applies each trade to the book on arrival |
| **Clock** | Replay on `receivedTimestampNs`; venue `T` and `E` preserved (`supports_venue_time`: **yes** for USD-M perps, **no** for spot) |
| **Seeding & backfill** | Seeds from 1-minute book images (live ≤ 60 s, replay ≤ 15 min lookback); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (0 book lead) · [Binance Order Entry](../order-entry/binance.md) |
| **Units** | Base units (no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |

::: warning Watch out
- **Zero-price `X: NA` trades (USD-M):** ~8 trades/min per symbol arrive with `X: NA` and zero price and size (likely real fills whose price/size Binance withholds). They are archived but dropped by the normalizer so consumers and the simulator never see them.
- **Pre-2026-10-28 recordings used a shallow partial book:** recordings before the diff-stream cutover subscribed to `@depth20@100ms` (20 levels/side, ~1 bp on BTC/ETH perp). On `BINANCE.BTCUSDTP`, one side of the book was empty on ~⅓ of trade rows.
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"category": "spot" | "perp", "symbol": "BTCUSDT"}`. Spot and USD-M list the same symbols, so `category` is required (`perp` means USD-M quote-margined perpetual).
- **Instrument ID:** spot is the symbol (`BINANCE.BTCUSDT`); a perpetual appends `P` (`BINANCE.BTCUSDTP`), defined in `crates/venues/src/binance.rs` with no exceptions.
- **Validation:** at startup (and on config refresh), the recorder looks each market up on `exchangeInfo` and refuses unlisted symbols or non-quote-margined USD-M contracts.
- **Market definitions:** each segment header carries instrument, category, symbol, base, quote, tick size, and step size under `market_definition`. Older segments fall back to their market directory's sidecar; see [Market Definitions](../../architecture/market-definitions.md).

### Book

| | Spot | USD-M |
| --- | --- | --- |
| WebSocket | `wss://stream.binance.com:9443` | `wss://fstream.binance.com/public` |
| Streams | `<symbol>@depth@100ms`, `<symbol>@trade` | `<symbol>@depth@100ms`, `<symbol>@trade` |
| REST snapshot | `https://api.binance.com/api/v3/depth` | `https://fapi.binance.com/fapi/v1/depth` |

- **Diff depth (`@depth@100ms`, default):** sends levels that changed in the last 100 ms (at most 10 msg/s per market) with absolute quantities (`0` removes the level). A 1,000-level-per-side REST snapshot seeds the book and bridges to the diff stream by update ID.
- **Minute book images:** on start, after a lost diff, and on every round UTC minute while in sync, the recorder archives and publishes its full local book as a `Snapshot`. Applying a minute image also resyncs any consumer's book to the recorder's.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default); see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).
- **Observed archive book reach** (from minute images, 22:00–22:30 UTC on 2026-10-28; beyond the initial 1,000-level snapshot, counts reflect levels touched by subsequent diffs):

  | | BTC | ETH | MON |
  | --- | --- | --- | --- |
  | **Perp** | 5,900–9,900 levels/side (1,000th ≈ 16 bps; bids near zero) | 4,900–8,700 (1,000th ≈ 47 bps; bids near zero) | 660 bids / 1,000 asks (bids near zero) |
  | **Spot** | 1,100–1,800 (1,000th ≈ 25–130 bps; bids ≈ 4,500 bps) | 1,100–2,000 (1,000th ≈ 80–140 bps; bids ≈ 4,500 bps) | Not recorded |

- **Partial depth (`@depth20@100ms`, legacy / optional):** enabled with `BINANCE_BOOK_STREAM=partial` (and used in all recordings before 2026-10-28). Emits a 20-level venue snapshot up to every 100 ms (~9 msg/s on ETH perp, ~3 msg/s on MON perp on 2026-10-24). Twenty levels cover only ~1 bp on BTC/ETH perp (~$4 on BTCUSDT) and ~90 bps on MON perp.

### Trades and book alignment

- **One message per fill (`@trade`):** carries consecutive per-symbol trade IDs and `m` (buyer is maker → `Sell` aggressor when `true`). We subscribe to `@trade` rather than `@aggTrade` to preserve per-fill timestamps, unbroken trade IDs, and the `X` trade-type field.
- **Non-book trade filtering:** only `X: MARKET` trades printed on the book reach consumers (`level_events::is_book_trade_type`, shared by replay and live). `X: NA`, `ADL`, and `INSURANCE_FUND` trades are archived and consume a `publisher_sequence` (published as an empty envelope so feeds see no gap), but emit no updates.
  - On USD-M, `X: NA` trades appear ~8 times/min per symbol with `price = 0, size = 0` (some with trade IDs interleaved between fills of one taker order). In the perpetual simulation fixture's minute, 9 of 12,644 trades were zero prints.
  - `ADL` and `INSURANCE_FUND` are documented for options and have not appeared on USD-M.
- **Trades lead the book:**
  - In 30 minutes of BTCUSDT perp on 2026-10-22 (218,780 trades), no book image stamped after a trade arrived before it; 470 (0.21%) arrived after an image stamped in the same millisecond.
  - In 30 minutes of spot BTCUSDT on 2026-10-25, 21,213 level-clearing trades arrived before the book image reflecting them.
  - Accordingly, `SourceExchange::trades_lead_the_book` is `true`, so the Engine applies each trade to its local book on arrival; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades) and [Handling Leading Trades](../../analysis/leading-trades.md#binance-exact-batch-examples).
- **Simulation:** uses `QueueModel::Levels` with zero book lead (`QueueModel::for_instrument`). Trades often print at levels posted and traded between images; resting orders at that price fill first. See [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#binance-spot-and-perpetual).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder socket-read time). Live runs on the strategy's receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).
- **Venue timestamps:** `T` (trade/transaction time) is archived as `timestampNs` and `E` (event publish time) as `eventTimestampNs`. Observed `E - T`:
  - Trades: p50 1 ms / p99 28 ms on spot; p50 0 ms / p99 6 ms on USD-M.
  - USD-M partial depth: p50 2 ms / p99 22 ms.
- **Spot partial book exception:** spot `@depth20@100ms` carries no venue timestamp, so `timestampNs` falls back to `receivedTimestampNs` and `supports_venue_time` is `false` for spot (and `true` for USD-M perps).

## Gaps and Validity

- **Lost diff:** if an incoming diff breaks the update-ID sequence, the recorder archives and publishes an **empty `Snapshot`** (unseeding consumers rather than leaving a stale book), buffers subsequent diffs, and fetches a new REST snapshot (retrying from 0.5 s up to 30 s backoff) until one bridges the buffered diffs.
- **Seeding:**
  - **Replay** seeds from the newest archived `Snapshot` within 15 minutes before the requested start (`replay::level_archive`) and replays events forward, giving a complete book from the first packet.
  - **Live** waits for a `Snapshot` (arriving at least every 60 s) before marking the feed valid. See [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Partial stream gaps:** on `@depth20@100ms`, a `previousFinalUpdateId` mismatch indicates a dropped frame, but no resync is needed because the next message is a full image.
- **Disconnects & backfill:** Binance is live-only with no backfill. The recorder exits on disconnect so systemd restarts it, resubscribes, and re-seeds from REST.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

### Recording history

| Before | Difference in archived segments |
| --- | --- |
| **2026-10-28** | Recorded `@depth20@100ms` (20-level partial snapshots) instead of `@depth@100ms` diffs. |
| **2026-10-26** | Trade records had no `tradeType` (`X`) field. Replay drops non-positive price/size prints (`level_events::is_print`), which filters out `X: NA` trades, though any hypothetical `ADL`/`INSURANCE_FUND` print with positive price/size would replay as a normal print. |

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `binance_recorder` (`crates/market_data/src/binance/`), run as one systemd unit per category (`monte-recorder-binance-spot` and `monte-recorder-binance-perp`). A unit with `BINANCE_CATEGORY` set refuses entries of the other category.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "binance-perp",
    "binary": "binance_recorder",
    "extra_env": {
      "BINANCE_CATEGORY": "perp"
    },
    "instruments": [
      { "category": "perp", "symbol": "BTCUSDT" },
      { "category": "perp", "symbol": "ETHUSDT" }
    ]
  }
  ```

  For spot, use `"name": "binance-spot"`, `"BINANCE_CATEGORY": "spot"`, and `"category": "spot"` entries. For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** Binance books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "BINANCE.BTCUSDTP": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `BINANCE_CATEGORY` | *(none)* | `spot` or `perp`; required per production unit |
  | `BINANCE_BOOK_STREAM` | `diff` | `diff` (`@depth@100ms`) or `partial` (`@depth20@100ms`) |
  | `BINANCE_DEPTH_SNAPSHOT_LIMIT` | `1000` | Levels per side for diff-stream REST snapshots |
  | `BINANCE_DEPTH_LEVELS` | `20` | Levels per side for `partial` stream |
  | `BINANCE_DEPTH_INTERVAL` | `100ms` | Depth stream push interval |
  | `BINANCE_RECORD_BOOK_TICKER` | `false` | `true`/`1` subscribes to `<symbol>@bookTicker` and publishes valid 1-level `BookSnapshot` envelopes on `md.binance.<symbol>.bbo` (live stream only; `default` channel and Avro archive unchanged; opt in per instrument via `feed_overrides.<instrument>.channel: "bbo"` in [Config Schema](../../reference/config-schema.md#runtime-config)) |
  | `BINANCE_SPOT_WS_URL` | `wss://stream.binance.com:9443` | Spot WebSocket URL |
  | `BINANCE_USDM_WS_URL` | `wss://fstream.binance.com/public` | USD-M WebSocket URL (`BINANCE_PERP_WS_URL` alias) |
  | `BINANCE_WS_URL` | *(none)* | Fallback for both WebSocket URLs |
  | `BINANCE_SPOT_REST_URL` | `https://api.binance.com` | Spot `exchangeInfo` and depth snapshots |
  | `BINANCE_USDM_REST_URL` | `https://fapi.binance.com` | USD-M `exchangeInfo` and depth snapshots |

### Low-Latency Top-Of-Book (.bbo Channel)

`binance_recorder` provides an opt-in `.bbo` live stream backed by Binance's
`<symbol>@bookTicker` stream for strategies that want faster top-of-book updates
than `@depth@100ms`.

- **Default is off (`BINANCE_RECORD_BOOK_TICKER=false`):** when unset or
  `false`/`0`, `binance_recorder` subscribes only to `@depth@100ms` (or
  `@depth20@100ms`) and `@trade` — zero extra WebSocket subscriptions, zero
  archive changes, and zero impact on existing deployments.
- **When to enable it:** standalone Monte prod hosts that want lower-latency
  top-of-book pricing than `@depth@100ms` directly from `binance_recorder`. Set
  `"BINANCE_RECORD_BOOK_TICKER": "true"` (or `"1"`) under `extra_env` in the
  recorder's `production-services.json` entry.
- **When to leave it disabled:** hosts where an external gateway already
  publishes `.bbo` envelopes to NATS. Leaving `BINANCE_RECORD_BOOK_TICKER=false`
  avoids opening duplicate Binance WebSocket stream subscriptions and prevents
  two publishers from colliding on `md.binance.<symbol>.bbo`.
- **Operational behavior:**
  - **Live-only stream:** publishes each valid `@bookTicker` update as a 1-level
    `BookSnapshot` envelope on `md.binance.<symbol>.bbo` (for example
    `md.binance.btcusdt.bbo` for spot and `md.binance.btcusdtp.bbo` for USD-M
    perpetuals). Nothing from `@bookTicker` is written to the `default` channel
    or the native Avro archive. Crossed (`bid > ask`) or non-positive/non-finite
    ticks are dropped with a warning without affecting the `default` book or
    archive.
  - **Independent `bbo` publisher session:** `.bbo` envelopes carry their own
    `binance-bbo-...` `publisher_session_id` and per-instrument sequence
    separate from the `default` channel.
  - **Shared WebSocket connection and event loop:** `@bookTicker` rides on the
    category recorder's existing WebSocket connection and event loop alongside
    `@depth@100ms` and `@trade` (3 streams per symbol instead of 2). Because
    `@bookTicker` pushes on every top-of-book change — at much higher message
    rate than 100 ms depth diffs — consider Binance's per-connection stream
    budget and recorder CPU/event-loop load before enabling
    `BINANCE_RECORD_BOOK_TICKER` across a large symbol list on an archival
    recorder. Unknown wire fields on `@bookTicker` are audited once per
    WebSocket session to avoid per-tick JSON rescanning on the shared loop.
  - **Hot-toggleable on config refresh:** toggling `BINANCE_RECORD_BOOK_TICKER`
    sends WebSocket `SUBSCRIBE` or `UNSUBSCRIBE` for `<symbol>@bookTicker` on
    existing markets without restarting the recorder. Hot-enabling rotates the
    `bbo` `publisher_session_id` so consumers re-seed cleanly from sequence `0`,
    while hot-disabling flushes pending `.bbo` batchers and stops publishing.
    Market lists remain add-only on config refresh (newly added symbols inherit
    the active `BINANCE_RECORD_BOOK_TICKER` setting; removing symbols still
    requires a restart).

Consume the `.bbo` channel per instrument in `runtime.json` via
`feed_overrides`:

```json
{
  "feed_overrides": {
    "BINANCE.BTCUSDTP": {
      "channel": "bbo",
      "seeding_mode": "immediate",
      "trades_lead_the_book": false,
      "caps_book_depth": false,
      "stale_age_seconds": 2.0
    }
  }
}
```

Because `.bbo` emits 1-level top-of-book `BookSnapshot` envelopes with no trade
stream, setting `seeding_mode: "immediate"`, `trades_lead_the_book: false`, and
`caps_book_depth: false` aligns the Engine feed policy with top-of-book data.
Those three policy fields can also be placed in `strategy.json` `feed_settings`
when you want matching behavior in offline `signal_sampling` and
`strategy_simulation` (with `runtime.json` `feed_overrides` overriding
field-by-field in live runs).
See [Config Schema](../../reference/config-schema.md#runtime-config) and
[Per-Feed Overrides And Custom Feeds](../../operations/live-strategies.md#per-feed-overrides-and-custom-feeds)
for additional override fields, custom gateway subjects, and `--dry-run` /
`--shadow-live` validation steps.

### Output

```text
MARKET_DATA_ROOT/binance/<category>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

- `<category>` is `spot` or `usdm` (a `perp` entry records under `usdm`).
- **Schema:** [binance_market_event.avsc](../../../crates/market_data/schemas/binance_market_event.avsc).
- **Archiving principle:** every parseable message and field is archived verbatim (only three reconstructible fields are dropped), and any newly observed Binance field is logged once per category/stream rather than silently ignored. Normalization happens in the shared replay/live normalizer.

::: details Diff-stream sequencing & archive rows
The recorder joins diffs to the REST snapshot per Binance's local-book algorithm ([spot](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams), [USD-M](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)), implemented in `binance::book_sync`:

| | Spot | USD-M |
| --- | --- | --- |
| Diffs already covered by snapshot | `u <= lastUpdateId` | `u <= lastUpdateId` |
| First diff applied | `U <= lastUpdateId + 1` and `u > lastUpdateId` | `U <= lastUpdateId <= u` |
| Each subsequent diff | `U <= previous u + 1` | `pu == previous u` |

Rows written by `binance::diff_book` (diffs before the first bridged snapshot or already covered by it are not archived):

| Record | Payload | `sourceSequence` | `receivedTimestampNs` |
| --- | --- | --- | --- |
| Bridged REST snapshot | `Snapshot` (snapshot levels) | `lastUpdateId` | Acceptance time |
| Buffered diffs following snapshot | `L2Update` | `u` | Snapshot acceptance time (so they replay in its packet; own `E`/`T` preserved) |
| Subsequent in-sync diff | `L2Update` | `u` | Arrival time |
| Lost diff | `Snapshot` (empty) | `null` | Arrival time of diff revealing the gap |
| Round UTC minute while in sync | `Snapshot` (full local book) | Latest `u` | Write time |
:::

::: details Wire field tables (`@trade`, `@depth@100ms`, `@depth20@100ms`, `@aggTrade`)
Combined streams (`/stream?streams=...`) wrap each message as `{"stream": "<name>", "data": {...}}`. Observed values below come from 150 s of `BTCUSDT`, `ETHUSDT`, and `SOLUSDT` recorded on 2026-10-26 (Binance does not document USD-M `@trade`, and documents `X` only for options).

#### Trade fields (`@trade`)

| Field | Spot | USD-M | Meaning | Observed | Recorder |
| --- | --- | --- | --- | --- | --- |
| `e` | yes | yes | Event type | Always `trade` | Dropped (implied by `eventType`) |
| `E` | yes | yes | Event time (publish) | `E - T` p50 1 ms / p99 28 ms (spot); p50 0 ms / p99 6 ms (USD-M) | Archived as `eventTimestampNs` |
| `T` | yes | yes | Trade time | | Archived as `timestampNs` |
| `s` | yes | yes | Symbol | | Archived as `symbol` |
| `t` | yes | yes | Trade ID (consecutive per symbol) | | Archived as `sourceSequence` and `tradeId` |
| `p` | yes | yes | Price | `0` on every `X: NA` trade | Archived as `price` |
| `q` | yes | yes | Quantity | `0` on every `X: NA` trade | Archived as `size` |
| `m` | yes | yes | Buyer is maker | | Archived as `buyerIsMaker` and aggressor `side` (`Sell` when `true`) |
| `M` | yes | no | Documented as "Ignore" | Always `true` | Archived as `ignore` |
| `X` | no | yes | Trade type | `MARKET` or `NA` | Archived as `tradeType`; non-`MARKET` normalizes to no updates |
| `st` | no | yes | Undocumented | Always `1` | Archived as `st` |

#### Diff depth fields (`@depth@100ms`)

| Field | Spot | USD-M | Meaning | Recorder |
| --- | --- | --- | --- | --- |
| `e` | yes | yes | Event type (`depthUpdate`) | Dropped |
| `E` | yes | yes | Event time | Archived as `eventTimestampNs` (and `timestampNs` if `T` missing) |
| `T` | no | yes | Transaction time | Archived as `timestampNs` |
| `s`, `ps` | `s` | both | Symbol, pair | Dropped (taken from stream name) |
| `U` | yes | yes | First update ID in diff | Archived as `firstUpdateId` |
| `u` | yes | yes | Final update ID in diff | Archived as `sourceSequence` |
| `pu` | no | yes | Previous diff's `u` | Archived as `previousFinalUpdateId` |
| `b`, `a` | yes | yes | `[price, quantity]` changes | Archived as `payload.changes`, bids then asks |
| `st` | no | yes | Undocumented | Archived as `st` |

#### Partial depth fields (`@depth20@100ms`, legacy / optional)

| Field | Spot | USD-M | Meaning | Observed | Recorder |
| --- | --- | --- | --- | --- | --- |
| `lastUpdateId` | yes | no | Snapshot update ID | | Archived as `sourceSequence` |
| `bids`, `asks` | yes | no | `[price, quantity]` levels, best first | | Archived as `payload.bids`, `payload.asks` |
| `e` | no | yes | Event type | Always `depthUpdate` | Dropped |
| `E` | no | yes | Event time | `E - T` p50 2 ms / p99 22 ms | Archived as `eventTimestampNs` (and `timestampNs` if `T` missing) |
| `T` | no | yes | Transaction time | | Archived as `timestampNs` |
| `s` | no | yes | Symbol | | Dropped (taken from stream name) |
| `ps` | no | yes | Pair | Always equals `s` | Dropped |
| `U` | no | yes | First update ID covered | | Archived as `firstUpdateId` (and `sourceSequence` if `u` missing) |
| `u` | no | yes | Last update ID covered | | Archived as `sourceSequence` |
| `pu` | no | yes | Previous message's `u` | Equal to prior `u` in all 4,272 messages checked | Archived as `previousFinalUpdateId` |
| `b`, `a` | no | yes | `[price, quantity]` levels, best first | | Archived as `payload.bids`, `payload.asks` |
| `st` | no | yes | Undocumented | Always `1` | Archived as `st` |

#### Book ticker fields (`@bookTicker`, opt-in)

Subscribed only when `BINANCE_RECORD_BOOK_TICKER` is `true` or `1`. Published on
the `.bbo` live stream channel (`md.binance.<symbol>.bbo`) as a 1-level
`BookSnapshot`; not written to the Avro archive. Crossed (`bid > ask`) or
non-positive/non-finite ticks are dropped with a warning without affecting the
`default` book or archive.

| Field | Spot | USD-M | Meaning | Recorder |
| --- | --- | --- | --- | --- |
| `e` | no | yes | Event type, `bookTicker` | Checked as known, dropped |
| `u` | yes | yes | Order book update id | Published as `source_sequence` |
| `s` | yes | yes | Symbol | Normalized to route to the market's `.bbo` batcher |
| `ps` | no | yes | Pair | Checked as known, dropped |
| `b`, `B` | yes | yes | Best bid price and quantity | Published as the single bid level (must be finite and positive) |
| `a`, `A` | yes | yes | Best ask price and quantity | Published as the single ask level (must be finite, positive, and `>= b`) |
| `T` | no | yes | Transaction time | Published as `event_ts_ns` (falls back to `E`, then receive time on spot) |
| `E` | no | yes | Event time | Fallback for `event_ts_ns` if `T` is absent |
| `st` | no | yes | Undocumented | Checked as known, dropped |

#### Aggregate trades (`@aggTrade`, not subscribed)

Kept for comparison only. Merges one taker order's fills at one price into a single message (served from `wss://fstream.binance.com/market` on USD-M). Over 90 s it carried ⅓–⅛ as many messages as `@trade` on USD-M and ⅕–⅙ on spot; every `q` equaled the sum of `@trade` fills, `nq` always equaled `q`, and no `X: NA` trade contributed.

| Field | Spot | USD-M | Meaning |
| --- | --- | --- | --- |
| `e`, `E`, `s`, `p`, `T`, `m` | yes | yes | Same as `@trade` |
| `a` | yes | yes | Aggregate trade ID |
| `q` | yes | yes | Total quantity |
| `f`, `l` | yes | yes | First and last `@trade` IDs merged |
| `nq` | no | yes | `q` excluding RPI (Retail Price Improvement) fills (from 2025-12-31) |
| `M` | yes | no | Same as `@trade` |
| `st` | no | yes | Same as `@trade` |
:::

### Venue documentation

- [Binance Spot WebSocket streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)
- [Binance USD-M Futures: managing a local order book](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)
- [Binance USD-M Futures partial book depth streams](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Partial-Book-Depth-Streams)
