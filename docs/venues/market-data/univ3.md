# Uniswap v3 (UNIV3) Market Data

On-chain concentrated-liquidity AMM feed for Uniswap v3 pools on Monad mainnet (chain 143), recorded for prices and depth using the same drawn-book model as [Uniswap v4](univ4.md).

| | |
| --- | --- |
| **Products & IDs** | Monad Uniswap v3 pools (`UNIV3.143.MONUSDC_3000`) |
| **Chain & finality** | Monad mainnet (chain 143) · `default` records **finalized** blocks; `proposed` publishes from proposed blocks |
| **Book** | **Level** book drawn from pool state (1 level/tick out to 500 ticks either side, with `CurveRange` per level); two streams (`incremental` events + 1-minute `snapshot`s) |
| **Trades vs. book** | **Same packet** — each `Swap` emits a `TradeUpdate` (signs flipped to swapper's side) followed by a `MultiLevelBookUpdate` |
| **Clock** | Following runs on `receivedTimestampNs`; backfills run on whole-second block time (`timestampNs`); `supports_venue_time`: **no** |
| **Seeding & backfill** | Seeds from batched `eth_getStorageAt` (auto-repairs on window-boundary mismatch); **backfillable** with an archive RPC endpoint |
| **Simulation & trading** | Market data only (nothing trades UNIV3 pools; no simulator queue model) |
| **Units** | Base units (`token0`; no `instrument-metadata.json` entry needed) |
| **Config hot-reload** | No — restart `monte-recorder-univ3` after editing `instruments` |

::: warning Watch out
- **Read-only — not traded:** we record Uniswap v3 pools for their prices and depth only; nothing trades them.
- **Only official Uniswap v3 pools on Monad (chain 143):** the pool's `factory()` must be Uniswap's v3 factory on Monad (`0x204faca1...`) and `getPool(token0, token1, fee)` must match it. Forks (such as PancakeSwap v3), non-Monad chains, and inverted pools where `token0` has strictly higher quote priority than `token1` under the two-tier rule (USD stables above `MON`/WMON, above other tokens — e.g. `AUSD/WMON` or `WMON/MEME`) are refused at startup.
- **Swap signs are inverted in the raw archive:** v3 logs swap amounts from the pool's perspective (positive = pool received, negative = pool paid), the opposite of v4. Raw `incremental` rows preserve v3's sign; replay flips them so trade sides match the swapper's side.
:::

Shared on-chain recording behavior: [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md).

## How the Feed Works

### Instruments

- **Native ID:** chain ID and pool contract address (`{"chain_id": 143, "pool_address": "0x659b...", "comment": "UNIV3.143.MONUSDC_3000"}`).
- **Instrument ID:** `UNIV3.<chain ID>.<BASE><QUOTE>_<fee>`, using the same rule as [UNIV4's naming](univ4.md#instruments) (`crates/venues/src/clmm/mod.rs`): chain ID from RPC (`143` for Monad, the only chain supported), `token0` as base, `token1` as quote, WMON named `MON`, and the fee in pips (millionths; 0.3% = `3000`). The WMON/USDC 0.3% pool on Monad is `UNIV3.143.MONUSDC_3000` (about \$0.9M/day in late November 2026; its 0.05% and 0.01% pools are nearly empty).
- **Factory check:** the pool's `factory()` must be Uniswap's v3 factory on Monad (`0x204faca1...`, from Uniswap's deployment list), and that factory's `getPool(token0, token1, fee)` must name the pool. A fork's pool, such as PancakeSwap v3's, is refused.
- **Refused pools:** any inverted pool where `token0` has strictly higher quote priority than `token1` under the two-tier rule (USD stables above `MON`/WMON, above other tokens — for example `AUSD/WMON` or `WMON/MEME`) is refused.
- **Market definitions:** every segment header carries the factory, pool address, both tokens and their decimals, the fee, and the tick spacing.

### Book

Pool state and tick math are the same in v3 and v4, so a v3 pool is drawn by the exact same code: one level per tick out to 500 ticks either side, priced at the tick's far edge net of the fee, with each level carrying the `CurveRange` it covers. See [How the Book Is Drawn](univ4.md#how-the-book-is-drawn) and [Curve Ranges and Exact Prices](univ4.md#curve-ranges-and-exact-prices).

What differs from v4 is where the pool lives and what it logs: each v3 pool is its own contract, a swap is signed from the pool's side, liquidity changes are `Mint` and `Burn`, and the protocol's cut comes out of the pool's fee rather than on top of it.

Three pool events change the book:

- **`Swap`:** what the pool received (positive) and paid (negative) of each token, followed by its price, tick, and active liquidity.
- **`Mint`** and **`Burn`:** liquidity added and removed over a tick range; each becomes a `MultiLevelBookUpdate`.

`Collect`, `Flash`, and the oracle and protocol-fee events change no price or liquidity and are not recorded. A protocol-fee change does not reprice the book because v3 takes the protocol's cut from the pool's fee, so a swapper pays the pool's fee either way.

- **Touch width:** on the 0.3% pool, the touch is about 61 bp wide (the fee on either side plus a tick).
- **Snapshots:** the recorder publishes a full book snapshot every minute.

### Trades and book alignment

- **Same-packet alignment:** as on UNIV4, each `Swap` becomes a `TradeUpdate` followed by a `MultiLevelBookUpdate` of the levels it moved.
- **Sign reversal:** replay flips v3's pool-side swap signs so a trade's side is the swapper's, matching UNIV4.

### Clock and latency

- **Following vs. backfill timestamps:** follows the [On-chain Recording Engine](../../reference/market-data-spec/onchain-engine.md) convention — `receivedTimestampNs` when following, whole-second block time (`timestampNs`) on backfill, and minute-aligned block time on snapshots.
- **Finality:** only finalized blocks are recorded on `default`; a `proposed` channel publishes from proposed blocks.

## Gaps and Validity

- **No data loss on restarts:** on restart or disconnect, the recorder re-reads each pool from the chain and resumes into the same segment.
- **Quiet pools:** the recorder publishes only blocks that touch the pool plus a 1-minute book snapshot.

### Seeding

- Seeding reads the pool's full storage state via batched `eth_getStorageAt` (`slot0`, `liquidity`, the pool's tick bitmap — about 116 words for a 60-spacing pool — and every initialized tick):
  - Bounded backfill: at the block before `START_BLOCK`.
  - Live resume: at each pool's newest archived snapshot block.
  - Fresh live start (nothing archived): at the finalized head.

### Verification against the chain

- At each window boundary (for recent blocks, under a 10 s engine deadline), verification reads only the pool's header and the bitmap words and ticks covering `tick ± 500` (`DEPTH_TICKS`), 100 slots per JSON-RPC batch (Monad's RPC refuses a batch of 1,000).
- Only on a mismatch does it fetch the full pool state to repair the book. Old blocks are skipped, and RPC errors or timeouts are logged without stopping recording.
- Over six hours of MON/USDC on 2026-11-29, no window boundary found a mismatch.

## Recording and Development

Shared on-chain recorder setup: [On-chain Venue Recording](../../operations/recorder-setup/onchain.md).

### Configuration

- **Binary & code:** `univ3_recorder` (`monte-market-data-recorder`), run as `monte-recorder-univ3.service`. `crates/market_data/src/univ3/` holds v3-specific events, archive rows, storage reads, and `ClmmProtocol` (`protocol.rs`); recording, replay, and the drawn book are shared with UNIV4 in `crates/market_data/src/clmm/`; the definition lives in `crates/venues/src/univ3/`.
- **RPC & batching:** requires an RPC that serves historical state at past blocks and supports JSON-RPC batches (100 slots per batch). Log requests are chunked to `BATCH_BLOCKS` blocks because the RPC caps `eth_getLogs` at 100 blocks.
- **`production-services.json` recorder entry:**

  ```json
  {
    "name": "univ3",
    "binary": "univ3_recorder",
    "extra_env": {
      "BATCH_BLOCKS": "100"
    },
    "instruments": [
      {
        "chain_id": 143,
        "pool_address": "0x659b...",
        "comment": "UNIV3.143.MONUSDC_3000"
      }
    ]
  }
  ```

  `"comment"` is optional and ignored by the recorder. For manual runs or backfills, pass the same `{"instruments": [...]}` object via `MARKET_DATA_RECORDED_INSTRUMENTS`. Restart `monte-recorder-univ3` after changing `instruments`.

- **Chain selection & environment variables:**
  - Every entry in `instruments` must name the same chain (deployment validation and the recorder both refuse a unit that mixes chains). That chain selects the RPC variables, and the RPC must serve that chain (`eth_chainId`) or the recorder refuses to start.
  - `RPC_URL` means Monad's RPC. Support for another chain would read that chain's own variables (such as `ETHEREUM_RPC_URL`) via `onchain::resolve::chain_rpc`; until then any chain other than Monad (`143`) is refused.
  - Keep RPC URLs (which may contain an API key) in `/etc/monte/monte.env`, not in the unit's `extra_env`, which deployment copies into the checked-in services config's generated example.
  - Listed pools must come from Uniswap's factory on the chain (Monad: `0x204faca1...`).

  | Variable | Default | Effect |
  | --- | --- | --- |
  | `RPC_URL` | `https://rpc.monad.xyz` | Monad HTTP JSON-RPC endpoint; must serve state at past blocks and answer JSON-RPC batches |
  | `RPC_WEBSOCKET_URL` | `wss://rpc.monad.xyz` | Monad WebSocket endpoint for following blocks |

### Output

```text
MARKET_DATA_ROOT/
  univ3/
    incremental/<pool_address>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
    snapshot/<pool_address>/<YYYY>/<MM>/<DD>/<first>_<last>.avro
```

- **`incremental` (`Univ3PoolEvent`):** one row per `Swap`, `Mint`, or `Burn`, with block, transaction, and log index and fields as logged. Amounts and liquidity are raw integers as decimal strings; swap amounts keep v3's pool-side sign.
- **`snapshot` (`Univ3PoolSnapshot`):** the pool's `sqrtPriceX96`, tick, active liquidity, and the net liquidity of every initialized tick.
- **Typical size:** a 15-minute MON/USDC 0.3% window is 2 to 11 KB of events and about 6.5 KB of snapshots.
