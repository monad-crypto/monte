# Aftermath Perps market data

Aftermath Perpetuals is an order-by-order perpetuals book on Sui. Every order
placement, cancel, and fill is a Move event in a finalized checkpoint, so a
market's book is rebuilt from checkpoints alone, read from a Sui full node over
gRPC v2.

> **Low-latency streaming coming soon:** Live market data and passive fill
> ingestion currently run over finalized Sui gRPC v2 checkpoints (~225 ms
> Mysticeti cadence). Pre-checkpoint executed-finality streaming via
> Aftermath's upcoming streaming API (`AftermathExecutedFeed` in
> `monte-sui-chain`) is **coming soon**; `AftermathExecutedFeed` currently
> returns `FeedError::NotYetAvailable` rather than falling back silently.
> Recorders never connect directly to Sui validators.

## What the venue publishes

Events come from the `events` module of the original package
`0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7`. Move event
types keep the package that first defined them, so filter on this ID whichever
upgraded package a transaction called. A market is named by its clearing house
object ID (`ch_id`).

| Event | Effect on the book |
| --- | --- |
| `PostedOrder` | An order's remaining size rests. |
| `CanceledOrder` | A resting order leaves without trading. |
| `FilledMakerOrders` | Each fill leaves one resting order at its stated remaining size, and prints a trade. |
| `FilledTakerOrder` | None: the taker's totals over the fills before it. |
| `UpdatedFunding`, `SettledFunding` | Archived to the `funding` stream (`cum_funding_rate_long_ifixed`, `cum_funding_rate_short_ifixed`, plus per-account settlement fields on `SettledFunding`; `index_price_e9` and `mark_price_e9` are currently `null`); does not mutate the book. |

Other events in the module (collateral, TWAP and stop tickets, liquidations) do
not change the book and are skipped.

## Instruments

Canonical instrument IDs follow `AFPERPS.<BASE><COLLATERAL>P`, e.g.
`AFPERPS.BTCUSDCP`. At startup, `aftermath_perps_recorder` resolves each
configured `clearing_house_id` from Sui GraphQL (`ClearingHouse` object +
`CreatedClearingHouse` event) and the Aftermath Perpetuals HTTP API
(`POST /api/perpetuals/markets`), writing the resolved `MarketDefinition` JSON
into every Avro segment header.

## Order IDs, prices, and sizes

An order ID is a `u128` that carries the order's side, price, and priority:

- ask: `price << 64 | counter`
- bid: `(price ^ u64::MAX) << 64 | counter`

The top bit tells the sides apart. A smaller ID has higher priority on either
side, and `counter` orders two orders at one price.

Prices in an order ID and sizes in events are raw integers with 9 decimals
(`1e9` scale). Fees, PnL, and mark prices are signed 18-decimal values carried
as a `u256` in two's complement; a negative maker fee is a rebate.

## Gaps and validity

A book that starts mid-stream does not hold the orders posted before it
started. A cancel or fill of such an order changes nothing (a fill still prints
its trade) and is reported, not applied. A book seeded from the on-chain
order book holds every resting order: see [seeding](aftermath-perps-seed.md).
With `AFPERPS_SEED_FROM_CHAIN=true` (the default), the recorder walks the
on-chain B+ tree at checkpoint `start - 1` before processing events, and
writes a full `orderbook_snapshots` row every minute.

A match also reports the resting orders it removed without trading: an expired
order, or the taker's own order (expire-maker self-trade prevention). Those
arrive as a `FilledMakerOrders` entry with `filled_size == 0`, not as a
`CanceledOrder`, and print no trade. An expired order that no match meets stays
in the on-chain book, and in this one, until something removes it, so a best
price can be an order nobody can fill.

Sui Move events carry no clock of their own, so every event in a checkpoint
takes the checkpoint's millisecond timestamp (`timestampNs`), and `receivedTimestampNs`
records when the recorder received the checkpoint. Because checkpoint
timestamps are shared across all events in a checkpoint, simulator venue-time
mode is disabled (`supports_venue_time = false`).

## Recording and Development

Code: `crates/market_data/src/aftermath_perps/` (`events.rs` decodes BCS,
`book.rs` keeps the L3 book, `normalize.rs` emits `MarketDataUpdate`s,
`seed.rs` walks on-chain order books over Sui GraphQL, `avro.rs` encodes
Avro segments, `funding.rs` archives funding updates, `venue.rs` implements
`sui_onchain::SuiVenue`, `recover.rs` restores from archived snapshots, and
`replay.rs` implements `AftermathPerpsHistoricalSource`). Binary:
`crates/market_data_recorder/src/bin/aftermath_perps_recorder.rs`.

### Recorder setup

Run `aftermath_perps_recorder` with:

- `MARKET_DATA_ROOT`: archive root (writes under `<root>/afperps/`).
- `MARKET_DATA_SEGMENT_SPOOL`: segment spool directory, or `none` for local/test runs.
- `MARKET_DATA_RECORDED_INSTRUMENTS`: JSON file listing clearing house object IDs, e.g.:
  ```json
  {
    "instruments": [
      {
        "clearing_house_id": "0x05b5c3bea84c4b8f33cf592d899008336dcbae8c9c6c75b2f8e7b8f7878744c1",
        "comment": "AFPERPS.BTCUSDCP"
      }
    ]
  }
  ```
- `SUI_GRPC_URL`: Sui full node gRPC endpoint (e.g. `https://fullnode.mainnet.sui.io:443`).
- `SUI_GRAPHQL_URL` (optional): Sui GraphQL endpoint for market resolution and chain seeding (defaults to `https://graphql.mainnet.sui.io/graphql`).
- `AFPERPS_API_URL` (optional): Aftermath API base URL for market symbol lookup (defaults to `https://aftermath.finance`).
- `AFPERPS_SEED_FROM_CHAIN` (optional, default `true`): walk on-chain order books over GraphQL before falling back to archived snapshots.
- `SUI_CHECKPOINTS_IN_FLIGHT` (optional): concurrent `GetCheckpoint` requests during backfill (keep low, e.g. `2`, against public full nodes to avoid HTTP 429 throttling).
- `SUI_FEED_MODE` (optional, default `finalized`): `finalized` for finalized Sui gRPC v2 checkpoints, or `executed` once Aftermath releases its pre-checkpoint streaming API (paired with `AFPERPS_STREAM_URL` and optional `AFPERPS_STREAM_API_KEY`).
- `START_CHECKPOINT` / `END_CHECKPOINT` (optional): set both for a bounded backfill; omit `END_CHECKPOINT` to follow checkpoints live.

### Segment layout and replay

Segments are written as immutable UTC-aligned 15-minute Avro files
(`SEGMENT_SECONDS=900`) carrying `market_definition`, `last_checkpoint`, and
`last_checkpoint_digest` in their file headers:

- `<root>/afperps/order_events/<clearing_house_id>/YYYY/MM/DD/<start_ns>_<end_ns>.avro`
- `<root>/afperps/orderbook_snapshots/<clearing_house_id>/YYYY/MM/DD/<start_ns>_<end_ns>.avro`
- `<root>/afperps/funding/<clearing_house_id>/YYYY/MM/DD/<start_ns>_<end_ns>.avro`

`HistoricalMarketDataReader` resolves `AFPERPS.<SYMBOL>` from segment headers,
seeds from the newest `orderbook_snapshots` row at or before the start time,
and replays `order_events` from checkpoints strictly after the snapshot through
the same `PerpsBook` and `normalize` functions as the live recorder.

### Inspection tools

Rebuild every market's book from recent mainnet checkpoints and check that each
event reconciles:

```sh
cargo run -p monte-market-data --example aftermath_perps_book -- \
    https://fullnode.mainnet.sui.io:443 --last 2000
```

List the event types in one checkpoint:

```sh
cargo run -p monte-sui-chain --example checkpoint_events -- "$SUI_GRPC_URL" "$CHECKPOINT"
```

See [order entry](../order-entry/aftermath-perps.md) for live trading and PTB
execution details.
