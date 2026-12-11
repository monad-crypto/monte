# Uniswap v3 (UNIV3) Market Data

- **Uniswap v3 is an on-chain AMM on Monad**, the predecessor of
  [Uniswap v4](univ4.md). We record its pools for their prices and depth;
  nothing trades them.
- **The same book as UNIV4.** Pool state and tick math are the same in v3 and
  v4, so a v3 pool is drawn by the same code: one level per tick out to 500
  ticks either side, priced at the tick's far edge net of the fee, each
  carrying the curve range it covers. See
  [How the Book Is Drawn](univ4.md#how-the-book-is-drawn) and
  [Curve Ranges and Exact Prices](univ4.md#curve-ranges-and-exact-prices).
- **What differs** is where the pool lives and what it logs: each v3 pool is
  its own contract, a swap is signed from the pool's side, liquidity changes
  are `Mint` and `Burn`, and the protocol's cut comes out of the pool's fee
  rather than on top of it.
- **Two streams per pool**: the pool's events as logged (`incremental`) and
  its whole state every minute (`snapshot`).
- **Only finalized blocks are recorded**; a `proposed` channel publishes from
  proposed blocks.

Shared on-chain recording behavior:
[On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
- [Gaps and Validity](#gaps-and-validity)
- [Recording and Development](#recording-and-development)
  - [Segments](#segments)
  - [Configuration](#configuration)

## Instruments

- **Native ID**: the chain and the pool's address. Recorded instruments list
  both,
  `{"instruments": [{"chain_id": 143, "pool_address": "0x659b...", "comment": "UNIV3.143.MONUSDC_3000"}]}`.
- **Naming**: `UNIV3.<chain ID>.<BASE><QUOTE>_<fee>`, by the rule UNIV4 uses
  (`crates/venues/src/clmm/mod.rs`): the chain ID from the RPC (`143` for Monad,
  the only chain supported), `token0` the base, `token1` the quote, WMON
  `MON`, and the fee in pips (millionths; 0.3% = `3000`). The WMON/USDC 0.3%
  pool on Monad is `UNIV3.143.MONUSDC_3000` (about $0.9M/day in late November
  2026; its 0.05% and 0.01% pools are nearly empty); see
  [UNIV4's naming](univ4.md#instruments).
- **Only Uniswap's pools.** The pool's `factory()` must be Uniswap's v3
  factory on Monad (`0x204faca1...`, from Uniswap's deployment list), and
  that factory's `getPool(token0, token1, fee)` must name the pool. A fork's
  pool, such as PancakeSwap v3's, is refused.
- **Pools refused** for their naming: any inverted pool where `token0` has
  strictly higher quote priority than `token1` under the two-tier rule (USD
  stables above `MON`/WMON, above other tokens — for example `AUSD/WMON` or
  `WMON/MEME`).
- **Market definition**: every segment's header carries the factory, pool
  address, both tokens and their decimals, the fee, and the tick spacing.

## Book and Trades

The pool's three events that change its book:

- **`Swap`**: what the pool received (positive) and paid (negative) of each
  token, then its price, tick, and active liquidity. Replay turns the signs
  round, so a trade's side is the swapper's, as on UNIV4.
- **`Mint`** and **`Burn`**: liquidity added and removed over a tick range.

`Collect`, `Flash`, and the oracle and protocol-fee events change no price
or liquidity and are not recorded. A protocol-fee change does not reprice
the book: v3 takes the protocol's cut from the pool's fee, so a swapper pays
the pool's fee either way.

What replay and live build is as on UNIV4: each swap a `TradeUpdate` and
then a `MultiLevelBookUpdate` of the levels it moved; each `Mint` or `Burn` a
`MultiLevelBookUpdate`; a recorder book snapshot every minute. On the 0.3%
pool the touch is about 61 bp wide, the fee either side plus a tick.

## Gaps and Validity

- **Nothing is lost to a restart or disconnect.** The recorder re-reads each
  pool from the chain and resumes into the same segment.
- **Seeding and checking read the pool's storage** with batched
  `eth_getStorageAt`: seeding reads the full pool state at the block before
  `START_BLOCK` for a backfill, at each pool's newest archived snapshot block
  on resume, or at the finalized head with nothing archived. At each window
  boundary (for recent blocks, under a 10 s engine deadline), verification
  checks the pool's header and `tick ± 500` (`DEPTH_TICKS`) window; only on a
  mismatch does it fetch the full state to repair the book. Old blocks are
  skipped, and RPC errors or timeouts are logged without stopping recording.
  Over six hours of MON/USDC on 2026-11-29, no boundary found one.
- **A quiet pool sends nothing between swaps**: the recorder publishes only
  blocks that touch the pool, plus a book snapshot every minute.

## Recording and Development

Shared on-chain recorder settings:
[On-chain Venue Recording](../../operations/recorder-setup/onchain.md).

- **Binary**: `univ3_recorder` (package `monte-market-data-recorder`), run
  as `monte-recorder-univ3.service` from a `recorders` entry in the
  production services config.
- **Code**: `crates/market_data/src/univ3/` holds what v3 differs in: its
  events, its archive rows, its storage reads, and its `ClmmProtocol`
  (`protocol.rs`). Recording, replay, and the drawn book are shared with
  UNIV4 in `crates/market_data/src/clmm/`; the definition is in
  `crates/venues/src/univ3/`.
- **RPC**: needs state at past blocks and JSON-RPC batches. Seeding reads
  `slot0`, `liquidity`, the pool's tick bitmap (about 116 words for a
  60-spacing pool), and every initialized tick; window-boundary verification
  reads only the bitmap words and ticks covering `tick ± 500` (`DEPTH_TICKS`),
  100 slots to a batch; Monad's RPC refuses a batch of 1,000.
- **Batching:** log requests are chunked to `BATCH_BLOCKS` blocks because the
  RPC caps the `eth_getLogs` range at 100.

### Segments

```text
univ3/incremental/<pool_address>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
univ3/snapshot/<pool_address>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
```

- **`incremental`** (`Univ3PoolEvent`): one row per `Swap`, `Mint`, or
  `Burn`, with its block, transaction, and log index and its fields as
  logged. Amounts and liquidity are raw integers as decimal strings; swap
  amounts keep v3's sign, the pool's side.
- **`snapshot`** (`Univ3PoolSnapshot`): the pool's `sqrtPriceX96`, tick,
  active liquidity, and the net liquidity of every initialized tick.
- **Size**: a 15-minute MON/USDC 0.3% window is 2 to 11 KB of events and
  about 6.5 KB of snapshots.

### Configuration

The recorder reads its chain from its recorded instruments: every entry
names the same chain (deployment validation and the recorder both refuse a
unit that mixes chains). That chain picks the RPC variables, and the RPC must
serve that chain (`eth_chainId`), or the recorder refuses to start.

| Variable | Default | Meaning |
| --- | --- | --- |
| `RPC_URL` | `https://rpc.monad.xyz` | Monad's JSON-RPC endpoint, as every Monad recorder reads it. Must serve state at past blocks and answer JSON-RPC batches. |
| `RPC_WEBSOCKET_URL` | `wss://rpc.monad.xyz` | Monad's websocket endpoint, for following blocks. |

`RPC_URL` means Monad's RPC. A pool on another chain would read that chain's
own variables (such as `ETHEREUM_RPC_URL`), added with the chain's support in
`onchain::resolve::chain_rpc`; until then any chain but Monad (143) is
refused. Keep the URL, which can carry a key, in the host's environment file
(`/etc/monte/monte.env`), not in the unit's `extra_env`, which deployment
copies into the checked-in services config's generated example.

The factory listed pools must come from is Uniswap's on the chain: Monad's is
`0x204faca1...`.
