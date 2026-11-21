# Crystal

How the Crystal recorder (`crystal_recorder`) reads Crystal's exchange events,
what it archives, how it seeds and checks its book, and its settings. Read
[On-chain Recording Engine](onchain-engine.md) first for modes, windows,
snapshots, and resume, which Crystal shares.

The recorder keeps a per-order book with raw on-chain sizes, which feeds both
the archive and the live stream. It seeds the book by walking the contract's
on-chain FIFO order queues and checks it against a walk once per window.

## Contents

- [Event Source](#event-source)
- [Avro Files](#avro-files)
- [Seeding and Verification](#seeding-and-verification)
- [Configuration](#configuration)
- [Consumer Contract](#consumer-contract)

## Event Source

The recorder fetches logs for the router address, filtered to each market,
and decodes two order-by-order events, each carrying the maker order id:

- **`OrdersUpdated`:** batched per transaction; each entry is an order place,
  cancel, or size decrease.
- **`Fill`:** one per maker order a taker consumes, with the remaining order
  size and the fill quantity.

Other rules:

- **The aggregate `Trade` log is dropped**: per-`Fill` trades carry the same
  volume order by order.
- **Order:** events apply in chain order, block number then log index.
- **Batching:** log requests are chunked to `BATCH_BLOCKS` blocks because the
  RPC caps the `eth_getLogs` range.

## Avro Files

```text
data/
  crystal/
    incremental/
      <market_address>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
    snapshot/
      <market_address>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
```

- **`<market_address>`** is the lowercase hex market contract address.
- **Schemas:**
  [crystal_market_event.avsc](../../../crates/market_data/schemas/crystal_market_event.avsc)
  and
  [crystal_orderbook_snapshot.avsc](../../../crates/market_data/schemas/crystal_orderbook_snapshot.avsc).
- **Sizes are raw venue units:** quote-denominated for bids, base-denominated
  for asks. Replay converts them to base units with the market decimals.
- **Order ids** are the on-chain order pointer. Cloid orders encode
  `(cloid << 41) | userId`, matching the id field in the events.
- **Snapshot orders** are listed by side, price, and queue position.

## Seeding and Verification

- **The seed walks each price level's on-chain FIFO queue:** `getPriceLevels`
  for occupied prices, then `getPriceLevel.fillNext` and each order's
  `fillAfter` via `getOrder` / `getOrderByCloid`.
- **Where:** for a bounded backfill, at the block before `START_BLOCK`. On a
  live resume, each market at the block of its own newest archived snapshot,
  with the engine holding back any market that is ahead. With nothing
  archived, a live run starts empty.
- **The walk asserts** that per-order sizes sum to the contract's aggregate at
  every level.
- **Every call is pinned to the block hash** and retried with backoff (1 s to
  16 s) when a node answers `Block requested not found`.
- **At each window boundary** the book is compared with a fresh walk. A
  difference is logged, and the walk replaces the book before the window is
  published, so the next window's first snapshot carries the repair.
- **Replay** seeds from the latest snapshot at or before the requested start
  (for signal sampling, `init_ts`), then applies events after that snapshot's
  block, reading each `(block_number, log_index)` log from only the first file
  that contains it.

## Configuration

- **Recorded instruments** list market addresses,
  `{"instruments": [{"market_address": "0x39fA..."}]}`.
- **Resolution:** each is resolved on the router (`getMarket`, the tokens'
  `symbol()` and `decimals()`) and named by the rule in
  `crates/venues/src/crystal/definition.rs`: base token symbol, quote token
  symbol, with the router's wrapped native token (`weth()`) named `MON`.
  Every segment's header carries the definition under `market_definition`.
- **Older segments** name their market through the market directory's
  `legacy-market.json` sidecar (see
  [market definitions](../../architecture/market-definitions.md#older-segments-sidecars)),
  which replay and the segment catalog read after the header.
- **The router** is Crystal's mainnet router unless `CRYSTAL_ROUTER_ADDRESS`
  overrides it.
- **Data** is stored under `MARKET_DATA_ROOT/crystal`.
- **Engine settings** apply: `START_BLOCK`, `END_BLOCK`, `FOLLOW`,
  `SEGMENT_SECONDS`, `BATCH_BLOCKS`, `AVRO_CODEC`, `AVRO_ZSTD_LEVEL`,
  `MARKET_DATA_SEGMENT_SPOOL` (required; `none` to run unregistered on
  purpose), `MARKET_DATA_RECORDED_INSTRUMENTS` (required; the path of a JSON
  file listing market addresses), and `NATS_URL`.

| Variable | Effect |
| --- | --- |
| `CRYSTAL_DISTANCE`, `CRYSTAL_MAX_LEVELS` | How far the book walk reads, in ticks from the best price and in levels per side. Both default to 100. |
| `CRYSTAL_RPC_HTTP_URL` / `RPC_URL` | HTTP JSON-RPC endpoint. Backfills need an archive endpoint that serves historical state for the seed walk. |
| `CRYSTAL_RPC_WS_URL` / `RPC_WEBSOCKET_URL` | Websocket endpoint for `monadNewHeads`. |
| `CLICKHOUSE_URL` | Optional log source for bounded backfills; empty opts out. |

The live stream publishes on `md.crystal.<symbol>.default`, for example
`md.crystal.monusdc.default`.

## Consumer Contract

- **Crystal replays as `SourceExchange::Crystal`.**
- **`OrdersUpdated` entries** become order add, cancel, and decrease updates
  (generic `OrderBookUpdate`).
- **Each `Fill`** becomes a combined trade-and-order update
  (`TradeOrderUpdate::Crystal`).
- **Only CLOB orders are tracked**, so any AMM depth is not represented.
