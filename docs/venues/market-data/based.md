# Based (Atlas) Market Data

Market data for **Based** on **Atlas** (LayerZero's Zero chain), served through
the Binance USD-M Futures compatible Based API (`https://api.based.trade`,
`wss://api.based.trade`; see `docs.based.trade`).

## Instruments and Naming

A host lists markets by category and Based symbol (uppercase ASCII letters and
digits, matching `GET /fapi/v1/exchangeInfo`):

```json
{
  "instruments": [
    {"category": "perp", "symbol": "BTCUSDT"},
    {"category": "perp", "symbol": "ETHUSDT"}
  ]
}
```

- **Perpetual (`perp`):** `BASED.<SYMBOL>P` (for example `BASED.BTCUSDTP`,
  `BASED.ETHUSDTP`, `BASED.SOLUSDTP`, `BASED.XAUUSDTP`). Primary focus; live on
  Based API today via `/fapi/v1/*`.
- **Spot (`spot`):** `BASED.<SYMBOL>` (for example `BASED.BTCUSDT`). Wired into
  definitions, naming, and recording configuration for when spot endpoints
  (`/api/v3/*`) are enabled on Based API.

All quantities are stated in base units (`BASE_UNIT_VENUES`), so no
`instrument-metadata.json` multiplier entry is needed.

## Order Book and Trades

- **Diff-depth book (default):** subscribes to `<symbol>@depth@0ms` (real-time
  Atlas updates as they arrive) and seeds each book from
  `GET /fapi/v1/depth?symbol=<symbol>&limit=500` (Atlas snapshots hold up to 500
  levels per side). Update IDs follow Binance USD-M diff sequencing: Atlas's
  update IDs are doubled (`U = 2p + 1`, `u = 2q`, `pu = 2p`, snapshot
  `lastUpdateId = 2p + 1`), so the first diff bridges the snapshot
  (`U <= lastUpdateId <= u`) and every subsequent diff links by
  `pu == previous u`.
- **Partial-depth book (optional):** `BASED_BOOK_STREAM=partial` subscribes to
  `<symbol>@depth<levels>@<interval>` (default `20` levels, `0ms`).
- **Trades:** subscribes to `<symbol>@trade`. `m` (`buyerIsMaker`) is normalized
  to aggressor side (`m == true` → `Sell`, `m == false` → `Buy`), and `X`
  (`MARKET`) is preserved in `tradeType`.
- **Clocks:** replay runs on `receivedTimestampNs`. `timestampNs` stores Atlas's
  matching-engine time `T` (falling back to `E` or receive time), and
  `eventTimestampNs` stores Based API's publish time `E`.

## Gaps, Validity, and Simulation

- On any diff-depth sequence gap (`pu != previous u`), the recorder clears its
  `LocalBook`, emits an empty `Snapshot` unseed marker so consumers hold the
  feed invalid, and fetches a fresh REST snapshot.
- Every minute while in sync, the recorder archives and publishes a full book
  image (`Snapshot`) so replay can seed close to any start time
  (`feed_waits_for_a_snapshot = true`, `caps_book_depth = true`).
- If Based API loses its upstream Atlas stream, it sends an error frame
  (`code: -1001`) and closes the socket (`1013`); the recorder exits with an
  error so `systemd` restarts it immediately.
- **Queue model and venue time:** `trades_lead_the_book`, `supports_venue_time`,
  and the level-venue simulator queue model (`book_lead_ns`) remain conservatively
  unset (`false` / `None`) until multi-hour live recordings with sufficient trade
  volume characterize trade-vs-book arrival ordering on Atlas.

## Recording and Development

- **Binary:** `based_recorder` (`crates/market_data_recorder/src/bin/based_recorder.rs`)
- **Environment variables:**
  - `MARKET_DATA_ROOT`, `MARKET_DATA_SEGMENT_SPOOL`, `MARKET_DATA_RECORDED_INSTRUMENTS`
  - `BASED_NETWORK`: `mainnet` (default, `api.based.trade`) or `testnet` (`api-testnet.based.trade`)
  - `BASED_CATEGORY`: `perp` or `spot` (recommended one unit per category)
  - `BASED_BOOK_STREAM`: `diff` (default) or `partial`
  - `BASED_DEPTH_INTERVAL`: default `0ms` (`100ms`, `250ms`, `500ms` also supported)
  - `BASED_DEPTH_SNAPSHOT_LIMIT`: default `500`
  - `BASED_REST_URL` / `BASED_PERP_REST_URL` / `BASED_SPOT_REST_URL`
  - `BASED_WS_URL` / `BASED_PERP_WS_URL` / `BASED_SPOT_WS_URL`
- **Archive layout:** `<market_data_root>/based/<perp|spot>/events/<SYMBOL>/<YYYY>/<MM>/<DD>/<start_ns>_<end_ns>.avro`
- **Avro schema:** `crates/market_data/schemas/based_market_event.avsc`
- **Live validation fixture:** `tests/fixtures/market_data/based/perp/events/BTCUSDT/2026/12/10/1796889156078372000_1796889336406787000.avro` (3-minute live `BASED.BTCUSDTP` recording from `api.based.trade`, 284 BBO/book rows, 0 crossed/locked books), pinned by `tests/test_based_signal_sampling.py`.
