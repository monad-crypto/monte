# Uniswap v4 (UNIV4) Market Data

- **Uniswap v4 is an on-chain AMM on Monad.** A pool has no orders, only a
  price and the liquidity positions around it. We record its pools for their
  prices and depth; live trading is documented in
  [UNIV4 Order Entry](../order-entry/univ4.md).
- **Levels, drawn from the pool.** The book has one level per tick (one basis
  point of price) out to 500 ticks (about 5%) either side of the price. Each
  level holds what the pool would trade across that tick, priced at the
  tick's far edge net of the pool's fee.
- **Each level has its stretch of the curve**, a `CurveRange`: where a
  taker of it starts and ends, before the fee. With it, the pool's
  exact price and the exact cost of any size are in the book:
  `BookField(..., "near_price", 0)` is the pool's price, and `PriceForSize`
  and `PriceForNotional` price each level along its curve.
- **Two streams per pool**: the pool manager's events as logged
  (`incremental`) and the pool's whole state every minute (`snapshot`).
- **The book is drawn at replay**, from the archived events, by the same code
  the live stream publishes from, so how the book is drawn can change without
  recording again.
- **The pool's state is read from the chain and checked.** The recorder seeds
  each pool from the pool manager's storage and compares it with the chain at
  every window boundary.
- **Only finalized blocks are recorded**, so the archive and the `default`
  live stream are never reorganized away. A `proposed` channel publishes from
  proposed blocks.

Shared on-chain recording behavior (modes, windows, snapshots, resume,
finalized blocks, the proposed channel):
[On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
  - [Events](#events)
  - [How the Book Is Drawn](#how-the-book-is-drawn)
  - [Curve Ranges and Exact Prices](#curve-ranges-and-exact-prices)
  - [What Replay and Live Build](#what-replay-and-live-build)
  - [Clock](#clock)
- [Gaps and Validity](#gaps-and-validity)
  - [Seeding and Verification](#seeding-and-verification)
- [Recording and Development](#recording-and-development)
  - [Segments](#segments)
  - [Configuration](#configuration)

## Instruments

- **Native ID**: the chain and the pool ID. Every v4 pool on a chain lives in
  one contract, that chain's pool manager, which names it by the hash of its
  key: `currency0`, `currency1`, `fee`, `tick_spacing`, and `hooks`. Nothing
  on chain maps an ID back to its key, so recorded instruments list both:

  ```json
  {"chain_id": 143,
   "pool_id": "0x18a9fc874581f3ba12b7898f80a683c66fd5877fd74b26a85ba9a3a79c549954",
   "currency0": "0x0000000000000000000000000000000000000000",
   "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
   "fee": 500, "tick_spacing": 10,
   "hooks": "0x0000000000000000000000000000000000000000",
   "expected_instrument": "UNIV4.143.MONUSDC_500",
   "comment": "UNIV4.143.MONUSDC_500"}
  ```

  Deployment validation and the recorder both refuse a key that does not
  hash to its pool ID, so a field copied wrong fails before anything
  records. An optional `expected_instrument` asserts the instrument ID the
  recorder resolves on chain and refuses to start if it disagrees. A pool's
  key is in the `Initialize` event the pool manager logged when the pool was
  created.
- **Naming**: `UNIV4.<chain ID>.<BASE><QUOTE>_<fee>`, by the rule in
  `crates/venues/src/clmm/mod.rs`, shared with [UNIV3](univ3.md). The base is
  `currency0` and the quote `currency1`, unless the pool is inverted (below),
  each by its token's `symbol()` uppercased with only letters and digits
  kept; the native token and WMON are both `MON`. The fee is the pool's LP fee in pips (millionths), so the
  MON/USDC pool charging 0.05% on Monad is `UNIV4.143.MONUSDC_500`.
  - The chain ID is the namespace: Uniswap runs on many chains, and the same
    pair and fee on two of them are two pools. It is the chain's EIP-155 ID,
    which the recorder reads from its RPC (`eth_chainId`) and writes into the
    market definition; Monad mainnet is `143`. Only Monad is supported: its
    native token and Uniswap's deployments on it are the only ones known, so
    any other chain is refused at startup.
  - The fee is in the name because a pair has one pool per fee.
  - Pips, not basis points, because a fee in basis points can be fractional:
    a 9-pip pool would be 0.9.
  - A second pool that would take a name already listed (a WMON pool beside
    a native MON pool of the same fee) is refused at startup.
- **Pools refused** rather than named, so no name has to change when they are
  supported:
  - a pool with hooks, whose hooks can change what a swap does;
  - a pool with a dynamic fee, which only hooks can set.
- **An inverted pool is recorded and tradeable.** Quote currencies have two
  priority tiers: USD stables (`USDC`, `AUSD`, `USDT`, `USDT0`) above `MON`
  (native and WMON), above everything else. When `currency0` has strictly
  higher quote priority than `currency1` (for example `USDC`/`cbBTC` or
  `MON`/memecoin, while `MON`/`USDC` stays straight), the name puts
  `currency1` first (`CBBTCUSDC`, `MEMEMON`). The pool key stays in address
  order. The book inverts the price so the named base is `currency1`: each
  level's price is the reciprocal, its quantity is the `currency1` the pool
  trades over that tick, and both sides stay best first. Uniswap v3 still
  refuses inverted pools.
- **Market definition**: every segment's header carries the definition under
  `market_definition`: the pool manager, pool ID, both tokens and their
  decimals (kept in pool key order), the fee, the tick spacing, the hooks
  address, and `inverted` (omitted when false).
- **Quantities are in units of the named base**: `currency0`, or `currency1`
  for an inverted pool. UNIV4 needs no `instrument-metadata.json` entry.

## Book and Trades

### Events

The recorder asks the pool manager for three events, filtered to the listed
pool IDs:

- **`Swap`**: what the swapper got and paid of each currency (positive is
  what the swapper got, the opposite of v3's sign), and the pool's price,
  tick, and active liquidity after the swap.
- **`ModifyLiquidity`**: liquidity added or removed over a tick range. It
  carries no amounts and no state after it, so the recorder keeps the net
  liquidity at every tick itself.
- **`ProtocolFeeUpdated`**: the protocol's cut of the fee changed, which moves
  every level's price.

`Donate` changes no price or liquidity and is not recorded. Events apply in
chain order, block number then log index.

### How the Book Is Drawn

A tick `t` covers prices `1.0001^t` to `1.0001^(t+1)`, one basis point, and the
liquidity active over it is constant. Each level is keyed by its tick. Base
and quote here are the named base and quote; for a straight pool the base is
`currency0` and a tick's price rises with it:

- **A tick below the price is a bid**: the base a seller can sell into it,
  including the fee the seller pays in base, at the tick's lower edge net of
  the fee.
- **A tick above the price is an ask**: the base a buyer can buy from it, at
  the tick's upper edge grossed up by the fee.
- **The tick the price is in splits at the price**: a bid for the part below
  and an ask for the part above.

An inverted pool's own price is `currency1` per `currency0`: named base per
quote, the reciprocal of the book's price. So a tick below the pool's price
is an ask in the named base and a tick above it a bid. Each level's price is
the reciprocal, its quantity is the `currency1` the pool trades over the
tick, and the fee stays on the input: a seller of the named base pays it in
that base, a buyer pays it in the quote.

<img src="images/univ4-monusdc-book.webp" width="311" alt="LiveViewer ladder
of the MON/USDC 0.05% pool: levels one basis point apart, the best bid and ask
11 bp apart, and smaller quantities at the touch, where the price splits its
tick">

The MON/USDC 0.05% pool (`UNIV4.143.MONUSDC_500`) in LiveViewer: one level per
basis point, 11 bp between the best bid and ask, and the tick the price is in
split into the smaller bid and ask at the touch.

What follows:

- **Every level's price is one a taker gets for all of its quantity.** A swap
  within the touch tick prints up to a basis point inside the touch, never
  outside it.
- **The touch is the pool's price either side of its fee.** For a 0.05% pool
  the best bid and ask are 11 bp apart, or 12 when the price sits on a tick's
  lower edge.
- **The book never crosses.**
- **A swap changes few levels.** A swap within a tick changes that tick's bid
  and ask. One that crosses `k` ticks changes about `k + 1` on each side, plus
  `k` ticks entering and `k` leaving the 500-tick depth.
- **A liquidity change touches its whole range.** A narrow range changes a
  few dozen levels; one wider than the depth changes every level shown. On
  MON/USDC those were about 45 of the day's 26,200 transactions on
  2026-11-29.
- **Measured on MON/USDC**, over six hours of 2026-11-29: a packet that
  changed the book changed 16 levels at the median, 52 at the 90th
  percentile, 198 at the 99th, and 1,016 at most.
- **Tick boundaries are exact.** Their prices come from Uniswap's own integer
  tick math, so a level's price is the same in every run.

### Curve Ranges and Exact Prices

A level's price is what a taker pays for all of it; part of it costs less,
because inside a tick the price still moves along the curve. So each level
also has the range of the curve it covers, a `CurveRange`: `near_price`,
where a taker starts, and `far_price`, where taking the whole level ends,
both before the fee. For the tick the price is in, `near_price` is the pool's
price.

The ranges travel beside the levels, not on them: each `BookUpdate` carries
its level's range (`curve`), a book snapshot lists every level's
(`BookSnapshot::curves`), and a feed keeps each side's in a `CurveTable`
(`BuyBook::curves`, `SellBook::curves`) keyed by level price. A
`FeedBookLevel` stays 32 bytes, and a book with no ranges allocates no
table, so other venues pay nothing for them.

- **The pool's price** is `BookField(instrument, "ask", "near_price", 0)`
  (or the bid's: both are the pool's price). The best bid and ask prices are
  up to a basis point further out, and net of the fee.
- **The exact cost of a size**: `PriceForSize`, `PriceForNotional`, and
  `PriceForRestingQuantity` price a level with a range along its curve. Its
  liquidity follows from its quantity and range, and its fee from
  `price / far_price`. On MON/USDC that moved each `PriceForNotional` by about
  half a basis point toward the taker, against pricing every level at its
  far edge.
- **Both edges of every level** are `BookField`'s `near_price` and
  `far_price` at that level.
- **A reader that ignores ranges** sees a conservative book: every price is
  one a taker gets or beats.

Only UNIV3 and UNIV4 levels carry a range; every other venue's are `None`,
and `near_price` and `far_price` are invalid there.

The tick spacing (10 on the 0.05% pool) only limits where liquidity can start
and end; levels are always one tick wide.

### What Replay and Live Build

- **UNIV4 replays as `SourceExchange::Univ4`**, a level venue (not order by
  order).
- **Each `Swap`** becomes a `TradeUpdate`, then a `MultiLevelBookUpdate` of
  the levels it moved, in one packet. The trade's side is the swapper's: a
  swapper who got the named base bought. Its size is the named base's
  amount and its price the swap's average, quote per base in token units,
  fee included:
  - a straight pool: bought when `amount0 > 0`, size `|amount0|`, price
    `|amount1| / |amount0|`;
  - an inverted pool: bought when `amount1 > 0`, size `|amount1|`, price
    `|amount0| / |amount1|`.

  Each amount is scaled by its own token's decimals. A swap that moved
  nothing of one currency prints no trade.
- **Dust swaps print rounded prices**: a swap of 0.003 MON moves about 27 raw
  units of USDC, so rounding alone can move its price by a few percent.
- **`ModifyLiquidity` and `ProtocolFeeUpdated`** become a
  `MultiLevelBookUpdate`, or nothing when no level shown changed.
- **Every minute** the recorder publishes the whole book as a recorder book
  snapshot (`MarketDataUpdate::recorder_book_snapshot`), and replay seeds with
  one, so a feed waits for it before it is valid.
- **The live stream** publishes on `md.univ4.<symbol>.default`, with the
  symbol's dot written as an underscore, for example
  `md.univ4.143_monusdc_500.default`, and on `.proposed`.
- **No simulator queue model**: a pool fills against its curve, not behind a
  queue, and the simulation spec refuses to trade it.

### Clock

- **Packets run on receive time**: a following recorder stamps each block
  when it receives it and archives that as `receivedTimestampNs`; backfilled
  rows have none and replay on block time (`timestampNs`). Snapshots are
  stamped on the minute of block time. See
  [Timestamp Basis](../../reference/market-data-spec/README.md#timestamp-basis).
- **Block time is whole seconds**, so a backfilled stretch replays every
  block of one second as one packet.

## Gaps and Validity

- **Nothing is lost to a restart or disconnect.** The recorder re-reads each
  pool from the chain and resumes into the same segment; see
  [Resume](../../reference/market-data-spec/onchain-engine.md#resume).
- **Any past range can be backfilled**, given an RPC endpoint that serves
  state at past blocks. Six hours of MON/USDC backfill in about two minutes.
- **A quiet pool sends nothing between swaps**: the recorder publishes only
  blocks that touch the pool, plus a book snapshot every minute. See
  [Feed Validity](../../architecture/feed-validity.md).

### Seeding and Verification

- **The seed reads the pool manager's storage** through `extsload`: the
  pool's `Slot0` (price, tick, fees), its active liquidity, every word of its
  tick bitmap, and the net liquidity of every tick the bitmap marks: a few
  calls per pool.
- **Where:** for a bounded backfill, at the block before `START_BLOCK`. On a
  live resume, each pool at the block of its own newest archived snapshot.
  With nothing archived, at the finalized head.
- **At each window boundary** (for recent blocks, under a 10 s engine
  deadline) verification reads only the bitmap words and ticks covering
  `tick ± 500` (`DEPTH_TICKS`) and compares them with the recorder's book. Only
  on a mismatch does it fetch the full state to repair the book before the
  window is published. Old blocks are skipped, and RPC errors or timeouts are
  logged without stopping recording. Over a six-hour backfill of MON/USDC, no
  boundary found one.
- **Replay** seeds from the latest snapshot at or before the requested start,
  then applies events after that snapshot's block. A pool replayed with no
  snapshot before its events is refused rather than drawn from nothing.

## Recording and Development

Shared on-chain recorder settings, recorded-instruments lookup, and
environment: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md).
The engine: [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

- **Binary**: `univ4_recorder` (package `monte-market-data-recorder`), run
  as `monte-recorder-univ4.service` from a `recorders` entry in the
  production services config.
- **Code**: `crates/market_data/src/univ4/` holds what v4 differs in: its
  events, its archive rows, its storage reads, and its
  `ClmmProtocol` (`protocol.rs`). Recording (`clmm::venue`, `clmm::run`),
  replay (`clmm::replay`), the tick math, pool state, and drawn book are
  shared with [UNIV3](univ3.md) in `crates/market_data/src/clmm/`; the curve
  range is in `crates/feed/src/curve.rs`; the definition is in
  `crates/venues/src/univ4/` and the naming rule, shared with UNIV3, in
  `crates/venues/src/clmm/mod.rs`.
- **Batching:** log requests are chunked to `BATCH_BLOCKS` blocks because the
  RPC caps the `eth_getLogs` range at 100.

### Segments

```text
univ4/incremental/<pool_id>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
univ4/snapshot/<pool_id>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
```

- **`incremental`** (`Univ4PoolEvent`): one row per event, with its block,
  transaction, and log index, its type, and its fields as logged. Amounts and
  liquidity are raw integers as decimal strings.
- **`snapshot`** (`Univ4PoolSnapshot`): the pool's `sqrtPriceX96`, tick,
  active liquidity, protocol fee, and the net liquidity of every initialized
  tick, after a pinned block.
- **Size**: a 15-minute MON/USDC window is 20 to 120 KB of events and about
  9 KB of snapshots.

### Configuration

The recorder reads its chain from its recorded instruments: every entry
names the same chain (deployment validation and the recorder both refuse a
unit that mixes chains). That chain picks the RPC variables, and the RPC must
serve that chain (`eth_chainId`), or the recorder refuses to start.

| Variable | Default | Meaning |
| --- | --- | --- |
| `RPC_URL` | `https://rpc.monad.xyz` | Monad's JSON-RPC endpoint, as every Monad recorder reads it. Must serve state at past blocks. |
| `RPC_WEBSOCKET_URL` | `wss://rpc.monad.xyz` | Monad's websocket endpoint, for following blocks. |

`RPC_URL` means Monad's RPC. A pool on another chain would read that chain's
own variables (such as `ETHEREUM_RPC_URL`), added with the chain's support in
`onchain::resolve::chain_rpc`; until then any chain but Monad (143) is
refused. Keep the URL, which can carry a key, in the host's environment file
(`/etc/monte/monte.env`), not in the unit's `extra_env`, which deployment
copies into the checked-in services config's generated example.

The pool manager is the chain's: Monad's is `0x188d586d...`.
