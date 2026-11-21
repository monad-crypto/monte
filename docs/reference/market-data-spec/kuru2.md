# KURU2

How the KURU2 recorder (`kuru2_recorder`) reads KURU2's events, what it
archives, how it seeds and checks its book, and its settings. Read
[On-chain Recording Engine](onchain-engine.md) first for modes, windows,
snapshots, and resume, which KURU2 shares.

KURU2 is Kuru's second-generation spot protocol on Monad mainnet (chain 143),
with contracts, events, and an archive separate from [Kuru](kuru.md)'s. The
recorder keeps a per-order book with raw on-chain sizes plus passive-band
depth, which feeds both the archive and the live stream. It rebuilds the book
from events alone and checks it against `getL2Book` once per window.

## Contents

- [Event Source](#event-source)
- [Avro Files](#avro-files)
- [Seeding and Verification](#seeding-and-verification)
- [Configuration](#configuration)
- [Consumer Contract](#consumer-contract)

## Event Source

- **Scales come from the chain at startup**, not a config: `getMarketParams`,
  `baseSizeMultiplier`, `passiveSpreadTicks`, and the tokens' `decimals()`,
  checked against `quoteTokenDecimals`.
- **A wrong scale is refused.** A market whose `baseSizeMultiplier` and
  `size_precision` do not make one base unit would archive every price and
  size wrongly with no other symptom. `size_precision` is a decimal string in
  the definition, since it is a `uint96`.

The recorder fetches logs for each market address and decodes three events,
with the packed codec in `algo_mm_venues::kuru2::packed` that order entry
also uses:

- **`BookUpdatesPacked`:** one record per order that rests (`BookLive`) or
  leaves the book without trading (`BookDelete`: cancel, replace, self-match
  cleanup), plus `OperationSentinel` records that only report an operation's
  outcome.
- **`TradesPacked`:** one record per maker fill, with the maker order's
  remaining size. An active record is the only record of a fill's depth
  change; a passive record is a fill against a passive band.
- **`PassiveBandUpdated`:** a passive band's new inventory. Its displayed bid
  at `lowPrice` and ask `passiveSpreadTicks * tickSize` above it are
  recomputed as the contract does.

Records apply in chain order: block number, transaction index, log index,
then the record's index within its log. A bounded backfill reads logs from
the ClickHouse mirror when `CLICKHOUSE_URL` is set, which has no
`eth_getLogs` range cap.

## Avro Files

```text
data/
  kuru2/
    incremental/
      <market_address>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
    snapshot/
      <market_address>/
        YYYY/MM/DD/
          <segment_start_ns>_<segment_end_ns>.avro
```

- **`<market_address>`** is the lowercase hex OrderBook proxy address.
- **Incremental rows** are one decoded record each, sentinels included, with
  its `recordIndex` within the log. Values are raw contract units, so a row
  round-trips to the record exactly.
- **Snapshots** hold every resting order, by side, price, and queue position,
  and every passive band.
- **Schemas:**
  [kuru2_market_event.avsc](../../../crates/market_data/schemas/kuru2_market_event.avsc)
  and
  [kuru2_orderbook_snapshot.avsc](../../../crates/market_data/schemas/kuru2_orderbook_snapshot.avsc).

## Seeding and Verification

The contract has no per-order book view, so the book cannot be read from the
chain.

- **A fresh archive must start at or before the markets' deployment**, where
  an empty book is correct. The markets were created at blocks
  113639072–113639202 on 15 October 2026; the production service uses
  `START_BLOCK` 113639000.
- **ANTx came later**, at block 123023539 on 17 November 2026. An archive
  started before then has no ANTx snapshot, so backfill that market from its
  deployment before recording it live.
- **Every later run** seeds from the newest archived snapshot (for a bounded
  backfill, the newest at or before `START_BLOCK`) and replays the blocks
  after it.
- **A market with no snapshot** in an otherwise seeded archive starts empty,
  with a warning.
- **With no snapshot at all**, the recorder refuses a `START_BLOCK` after
  deployment (or none, which means the head), since an empty book there would
  miss every resting order. `ALLOW_EMPTY_BOOK_START=true` starts empty on
  purpose.
- **Checked against the chain:** a replay of every event from deployment has
  matched `getL2Book`'s top five levels exactly on MON, XAUt0, and EWYx.
- **Once per window**, for blocks under ten minutes old, the top ten levels
  per side are compared with `getL2Book` at that block. A difference is
  logged but cannot be repaired from an aggregate view; a failed check never
  stops recording.
- **`minSizeAfterBlock` stale-size caps are not modeled.** The contract
  applies them without an event, so an order using one can overstate depth.
  The first such order in each market is logged.
- **Replay** seeds from the latest snapshot at or before the requested start,
  then applies records after that snapshot's block, reading each
  `(block_number, transaction_index, log_index)` log from only the first file
  that contains it.

## Configuration

- **Recorded instruments** list OrderBook addresses,
  `{"instruments": [{"market_address": "0xc9dE..."}]}`.
- **Resolution:** each is resolved from its views (`getMarketParams`,
  `baseSizeMultiplier`, `passiveSpreadTicks`, `baseToken`, `quoteToken`, and
  the tokens' `symbol()` and `decimals()`) and named by the rule in
  `crates/venues/src/kuru2/definition.rs`: base token symbol, quote token
  symbol, with the zero base token named `MON` (`KURU2.MONUSDC`,
  `KURU2.XAUT0USDC`).
- **Backfills resolve as of `START_BLOCK`**, or as of `END_BLOCK` for a market
  deployed after `START_BLOCK`, which is how a fresh archive starting before
  deployment resolves its markets.
- **Every segment's header** carries the definition under
  `market_definition`, including the tick size and passive spread replay
  needs for passive bands.
- **Older segments:** the ten USDC markets recorded before the header existed
  (MON, WETH, cbBTC, XAUt0, NVDAx, SPYx, QQQx, TSLAx, EWYx, ANTx) name theirs,
  with the units replay needs, through the market directory's
  `legacy-market.json` sidecar (see
  [market definitions](../../architecture/market-definitions.md#older-segments-sidecars)),
  which replay and the segment catalog read after the header.
- **Data** is stored under `MARKET_DATA_ROOT/kuru2`.
- **Engine settings** apply: `START_BLOCK`, `END_BLOCK`, `FOLLOW`,
  `SEGMENT_SECONDS`, `BATCH_BLOCKS`, `AVRO_CODEC`, `AVRO_ZSTD_LEVEL`,
  `MARKET_DATA_SEGMENT_SPOOL` (required; `none` to run unregistered on
  purpose), `MARKET_DATA_RECORDED_INSTRUMENTS` (required; the path of a JSON
  file listing market addresses), and `NATS_URL`.
- **Keep `BATCH_BLOCKS` at or below 4096**, the engine's block-header cache;
  a larger batch skips the header prefetch. 2000 suits a backfill; production
  follows with 100.

| Variable | Effect |
| --- | --- |
| `KURU2_RPC_HTTP_URL` / `RPC_URL` | HTTP JSON-RPC endpoint; defaults to `https://rpc.monad.xyz`. |
| `KURU2_RPC_WS_URL` / `RPC_WEBSOCKET_URL` | Websocket endpoint for `monadNewHeads`. |
| `CLICKHOUSE_URL` | Optional log source for bounded backfills; empty opts out. |

The live stream publishes on `md.kuru2.<symbol>.default`, for example
`md.kuru2.monusdc.default`.

## Consumer Contract

- **KURU2 replays as `SourceExchange::Kuru2`.**
- **Book records:** a live one becomes an order add and a non-live one an
  order removal (generic `OrderBookUpdate`, as for Crystal).
- **Active trade records** become a combined trade-and-order update
  (`TradeOrderUpdate::Kuru2`) with the trade id, maker and taker account ids,
  and the maker fee. A zero remainder removes the whole order, including any
  dust the fill did not cover.
- **Passive trade records** are a public trade only, since the band update
  already moved the book.
- **Passive depth** appears as synthetic orders `passive-bid-<lowPrice>` and
  `passive-ask-<lowPrice>`, listed after the active orders at their level in
  a snapshot.
- **On the live stream** the combined update is a `Kuru2TradeOrder`, with raw
  sizes as decimal strings because a `uint96` can exceed what a JSON number
  holds exactly.
