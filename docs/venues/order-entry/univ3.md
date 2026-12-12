# Uniswap v3 (UNIV3) Order Entry

Live trading on Uniswap v3 CLMM pools on Monad (chain 143) via the owner-only `MonteClmmExecutor` contract for IOC swaps and single-sided LP range limit orders.

| | |
| --- | --- |
| **Products & IDs** | Monad CLMM spot pools (`UNIV3.143.MONUSDC_3000`, `pool_address`) |
| **Transport** | On-chain txs via `MonteClmmExecutor` (`univ3-oe` worker, `evm/live.rs`) |
| **Auth & gas** | EOA private key + `RPC_URL` · EOA pays gas `MON` (inventory held in executor) |
| **Order types** | IOC swaps (`v3Swap`) and post-only LP range orders (`v3PlaceLimit`, `post_only: true` required for Quoters) |
| **Client order IDs** | Yes (pre-send `u64` `cloid`, pre-ack cancels supported) |
| **Native modify** | Atomic `v3ReplaceLimit` (refused replace keeps parent) |
| **Fills** | Swaps: `SwapExecuted` receipt · LP limits: auto-burn/collect receipt |
| **Fees** | Swaps: positive `fee_quote` · LP limits: negative `fee_quote` (maker rebate) |
| **Position & margin** | Spot (`target_base_quantity` required); trading tokens pre-funded inside `MonteClmmExecutor` |
| **Startup** | Sweeps pool via `v3CancelAll`; pending tx stops startup |
| **Shutdown** | One `v3CancelAll` for the pool (`shutdown_grace_secs`: `30` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Shared `evm::live` polling (`Swap` logs trigger auto-burn); fatal error runs `sweep_after_fatal` + `v3CancelAll` |
| **Market data** | [Uniswap v3 Market Data](../market-data/univ3.md) |

::: warning Watch out
- **Quotes use the pre-fee pool price grid:** every `Quoter` must set `post_only: true` (enforced atomically on-chain by checking `slot0().tick` inside `MonteClmmExecutor`).
- **Auto-burn race on price reversal:** when any pool `Swap` crosses strictly past a resting range's far edge, the worker submits `v3CancelLimit` to lock in the fill. If price reverses back out before that tx lands, the fill partially or fully unwinds (accrued LP fees are still kept).
- **Pre-funded executor custody:** trading inventory (`token0`, `token1`) must be deposited into `MonteClmmExecutor`, separate from the EOA's gas `MON`.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Order kind | Contract call | Mechanics |
| --- | --- | --- |
| **IOC (`Aggressor`)** | `v3Swap` | `Buy` runs `exactOutput` for `quantity` of `token0`; `Sell` runs `exactInput` for `quantity` of `token0`. Both cap execution at `sqrtPriceLimitX96` (from `limit_price` net of pool fee). Zero-output swaps report `Expired` |
| **Limit (`Quoter`, `post_only: true`)** | `v3PlaceLimit` | Single-sided LP range of width `range_tick_spacings * tick_spacing` (default `1`) snapped to `tick_spacing`: `Buy` sets `tickUpper <= price_tick` (`<= currentTick`, 100% `token1`); `Sell` sets `tickLower >= price_tick` (`> currentTick`, 100% `token0`). Crossing skips mint and emits `LimitRejected(..., REJECT_POST_ONLY_WOULD_CROSS)` on a confirmed receipt (never reverting) → `PostOnlyWouldCross` |
| **Modify** | `v3ReplaceLimit` | Atomically burns, collects, and mints at the new tick range; if the new range crosses, keeps the parent resting |
| **Cancel** | `v3CancelLimit` | `u64` `cloid` assigned before send enables pre-ack cancels; also submitted automatically on full range crossing (auto-burn) |
| **Cancel-all** | `v3CancelAll` | Removes all active positions on the pool in one transaction |

## Fills and Fees

- **Swaps:** `SwapExecuted` reports exact `(amount0, amount1)`; adapter emits pre-fee average execution price and positive `fee_quote`.
- **LP limit orders:** fills emit on burn/collect (`LimitCanceled` or `LimitReplaced`) using realized `(amount0, amount1, fee0, fee1)`. Accrued LP fees report as a **negative `fee_quote`** (maker rebate).
- **Default simulation fees:** parsed from the instrument's `_<pips>` suffix (`maker = -pips / 100`, `taker = +pips / 100`, e.g. `-30` / `+30` bps for `UNIV3.143.MONUSDC_3000`; `default_fee_bps` in `crates/venues/src/fees.rs`). `QueueModel::Clmm` de-grosses recorded fee-inclusive levels/swaps to pre-fee pool prices so simulation matches live.

## Position and Margin

- **Spot:** `target_base_quantity` is required; starting position = executor base balance − `target_base_quantity`.
- **Executor custody:** `token0` and `token1` live in `MonteClmmExecutor` (read via `balanceOf(executor)` in `wallet_balances`), while EOA gas `MON` is tracked separately via `native_balance`.

## Startup and Shutdown

Startup, before any order:

1. Validates pool against Monad's Uniswap v3 factory (`univ3::definition::fetch_definition`).
2. Refuses accounts with pending transactions.
3. Sweeps any pre-existing active positions on the pool via `v3CancelAll` (`resting_at_startup`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | One `v3CancelAll` for the pool |
| **Shutdown grace** | `shutdown_grace_secs` (default `30` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | `sweep_after_fatal` + `v3CancelAll` |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Expected market-move refusals (`PostOnlyWouldCross`, `OrderNotLive`)** | Reject | Emitted as `LimitRejected` on confirmed receipts (never trigger revert escalation) |
| **Unexpected on-chain revert** | Reject | Mapped to `RejectReason::Reverted` |
| **RPC poll failures** | Retry | Retried by shared [`evm::transport`](../../../crates/venues/src/evm/transport.rs) and [`evm::live`](../../../crates/venues/src/evm/live.rs) worker (off-thread reads, block-cursor polling) |
| **External nonce move or unhealthy state** | Fatal | Runs `sweep_after_fatal` + `v3CancelAll` and stops |

## Configuration

```json
{
  "type": "Univ3",
  "instrument": "UNIV3.143.MONUSDC_3000",
  "tick_size": 0.00001,
  "pool_address": "0x...",
  "executor_address": "0x...",
  "range_tick_spacings": 1,
  "target_base_quantity": 1000.0
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `UNIV3.<chain>.<BASE><QUOTE>_<pips>` |
| `pool_address` | Yes | — | Uniswap v3 pool contract address |
| `executor_address` | Yes | — | Pre-funded `MonteClmmExecutor` contract address |
| `tick_size` | Yes | — | Strategy price step |
| `range_tick_spacings` | No | `1` | Width of LP range orders in `tick_spacing` multiples |
| `target_base_quantity` | Yes | — | Executor base balance held when flat |
| `shutdown_grace_secs` | No | `30` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap |

- **Secrets:** EOA private key (gas `MON` only) + `RPC_URL`.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Contract | `contracts/MonteClmmExecutor.sol` |
| Shared CLMM core | `crates/venues/src/clmm/{math,abi,venue,live}.rs` |
| UNIV3 adapter & runtime | `crates/venues/src/univ3/oe.rs`, `crates/runtime/src/univ3.rs` |
| Simulator | `QueueModel::Clmm` in `crates/simulator/src/simulator/` |
| Gas limits | Swap `350,000` · Place `450,000` · Cancel `400,000` · Replace `650,000` · CancelAll `200,000 + 300,000/order` |
