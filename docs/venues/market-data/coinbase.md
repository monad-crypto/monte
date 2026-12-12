# Coinbase Market Data

Live-only incremental whole-book level and trade feed for Coinbase spot products.

| | |
| --- | --- |
| **Products & IDs** | Spot products (`COINBASE.MONUSD`, `COINBASE.BTCUSD`) |
| **Book** | Whole-book incremental diffs (`level2`) with a single venue snapshot on subscribe and no periodic images; capped at `max_book_depth_bps` (200 bps default) |
| **Trades vs. book** | **Book usually leads** — local trade book-cleaning is **off** |
| **Clock** | Replay on `receivedTimestampNs`; venue event time preserved in `timestampNs` (`supports_venue_time`: **no**) |
| **Seeding & backfill** | Seeds from `LEVEL_UPDATES_TO_SEED` level updates (no periodic images); **live-only** (no backfill) |
| **Simulation & trading** | `Levels` queue model (100 ms book lead) · [Coinbase Order Entry](../order-entry/coinbase.md) |
| **Units** | Base units (spot only; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | Yes — adding instruments to `MARKET_DATA_RECORDED_INSTRUMENTS` takes effect within 60 s |

::: warning Watch out
- **No periodic book images:** Coinbase sends a single full-book snapshot on subscribe and no later images. Consumers joining between recorder restarts build the book from level updates alone (`LEVEL_UPDATES_TO_SEED`), so quiet markets take longer to seed and start with shallower depth.
- **Book usually leads trades:** unlike most level venues, ~73% of matched BTC-USD trades arrive after the book update showing them. `SourceExchange::trades_lead_the_book` is off, and simulation uses a 100 ms book lead.
- **Maker side on the wire:** Coinbase stamps each trade's `side` as the maker side; the archive keeps it verbatim and replay/live convert it to aggressor side (`coinbase::TRADE_SIDE`).
- **Live-only:** a stopped recorder leaves a permanent gap that only an independent recording can fill.
:::

## How the Feed Works

### Instruments

- **Native ID:** `{"product_id": "MON-USD"}` (the Coinbase product ID).
- **Instrument ID:** base then quote currency (`MON-USD` → `COINBASE.MONUSD`), defined in `crates/venues/src/coinbase.rs`.
- **Validation:** at startup and whenever the recorded-instruments file changes, the recorder looks each product up on the products API (`COINBASE_REST_URL`, path `/products`) and refuses any product the venue does not list.
- **Units:** the products API lists only spot products, whose sizes are in base units, so no `instrument-metadata.json` entry is needed.
- **Market definitions:** each segment header carries instrument, product ID, kind, base, quote, and price and size increments under `market_definition`, so a product any installation recorded replays and registers; see [Market Definitions](../../architecture/market-definitions.md).

### Book

- **Venue channels:** `level2`, `market_trades`, and `heartbeats` on the Advanced Trade Market Data endpoint (`wss://advanced-trade-ws.coinbase.com`).
- **Subscribe snapshot & incremental updates:** `snapshot` rows replace the full aggregate L2 book; one arrives on subscribe and only then (a recorder restart resubscribes, which brings a new one). The venue guarantees delivery of book updates, and `l2update` rows apply `side`/`price_level`/`new_quantity` updates where `new_quantity` is the new aggregate quantity at that price (`0` removes the level).
- **One unnamed order per level:** `level2` has no order IDs or per-order quantities, so replay gives each price level one aggregate order, as the live stream does.
- **Rate:** ~15 book messages/s on ETH and 4 on MON (2026-10-24). Over the 45 minutes the simulation fixtures cover, `COINBASE.MONUSD` had 5,676 book updates and no snapshot.
- **Engine depth cap:** replay and live strategies retain only levels within `max_book_depth_bps` of the midpoint (200 bps default), so MON books are much shallower than Coinbase sends; see [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).
- **Observed archive book reach** (from the venue snapshot of the recorder's last subscribe, 2026-10-24):

  | BTC | ETH | MON |
  | --- | --- | --- |
  | ~20,500 levels/side; bids reach near zero | 6,500 bids / 13,100 asks; bids reach near zero | 450 bids / 800 asks; bids reach ~7,700 bps |

### Trades and book alignment

- **Public trades (`market_trades`):** `Trade` rows arrive several to a message, batched on a short interval. Trades without a positive price and size are archived but dropped by the normalizer (`level_events::is_print`), so replay and the live stream agree; see [Trades](../../architecture/venue-book-messages.md#trades).
- **Maker-side convention:** Coinbase documents a trade's `side` as the maker side, and the archive preserves it. Replay and the live publisher convert it to the aggressor side (`coinbase::TRADE_SIDE`).
- **Book usually leads trades:** 436 of 598 matched `BTC-USD` trades came after the book change that showed them (by 14 ms at the median, and under 90 ms for 99 in 100). In the older fixtures, 29% and 40% did in 70 seconds of `BTC-USD` and `ETH-USD`. The other 162 trades came first, with their book changes up to 600 ms after.
- **No local trade book-cleaning:** because the leading-trade pattern is less consistent than on other level venues, `SourceExchange::trades_lead_the_book` is `false`, so the Engine does not apply trades to the Coinbase book; see [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades) and [Handling Leading Trades](../../analysis/leading-trades.md).
- **Simulation:** uses `QueueModel::Levels` of changes with a 100 ms book lead (`COINBASE_BOOK_LEAD_NS` in `QueueModel::for_instrument`); see [Level Venue Measurements](../../concepts/simulator-fill-model/level-venue-measurements.md#coinbase).

### Clock and latency

- **Replay clock:** `receivedTimestampNs` (recorder's clock when the message arrived). Live runs on the strategy's receive time; see [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).
- **Venue timestamps:** the venue's event time is preserved as `timestampNs`. `supports_venue_time` is `false` (the book's venue time sits at a steady delay before receipt and trade match times precede the book messages that show them, so monotonic clamping would match identically to receive time).

## Gaps and Validity

- **Seeding:** with no image after the subscribe snapshot, replay and live both build the book from level updates and mark the feed valid after `LEVEL_UPDATES_TO_SEED` updates. On the fixture feeds that takes under a second; a quiet market takes longer and arrives with less depth. See [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Disconnects & backfill:** Coinbase is live-only with no backfill (see [Data Backfill](../../operations/data-backfill/README.md)). The recorder exits when the connection ends, systemd restarts it, and the restart resubscribes for a new venue snapshot.
- **Feed validity** (unseeded, stale, crossed, gapped) follows the shared rules in [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

Shared recorder runtime settings, supervision, and spool rules: [Live Recording Setup](../../operations/recorder-setup/README.md).

### Configuration

- **Binary:** `coinbase_recorder` (`crates/market_data/src/coinbase.rs`), run as `monte-recorder-coinbase`, subscribing to `level2`, `market_trades`, and `heartbeats`.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "coinbase",
    "binary": "coinbase_recorder",
    "instruments": [
      { "product_id": "MON-USD" },
      { "product_id": "BTC-USD" }
    ]
  }
  ```

  For manual/smoke-test runs, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Adding instruments hot-reloads within 60 s without a restart.

- **Strategy `feed_settings` (optional):** Coinbase books are depth-capped by default (`200` bps). Override per instrument in your Strategy JSON if you need deeper levels in memory (see [Feed settings](../../concepts/strategies/config.md#feed-settings)):

  ```json
  {
    "feed_settings": {
      "COINBASE.MONUSD": { "max_book_depth_bps": 500 }
    }
  }
  ```

- **Environment variables:**

  | Variable | Default | Notes |
  | --- | --- | --- |
  | `COINBASE_WS_URL` | `wss://advanced-trade-ws.coinbase.com` | Advanced Trade WebSocket endpoint |
  | `COINBASE_REST_URL` | `https://api.exchange.coinbase.com` | Products API (`/products`) lookup |

### Output

```text
MARKET_DATA_ROOT/coinbase/events/<product_id>/YYYY/MM/DD/START_STOP.avro
```

- **Schema:** one event stream of Avro OCF segments, schema [coinbase_market_event.avsc](../../../crates/market_data/schemas/coinbase_market_event.avsc).
- **Segment naming and rotation** are shared with the other public WebSocket recorders; see [Shared Layout](../../reference/market-data-spec/public-feeds.md#shared-layout).

### Venue documentation

- [Coinbase WebSocket channels](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels)
