# Uniswap v4 (UNIV4) Order Entry

Live trading on Uniswap v4 CLMM pools on Monad (chain 143) via `MonteClmmExecutor` calling Monad's `PoolManager` (`0x188d586ddcf52439676ca21a244753fa19f9ea8e`) through `unlock` / `unlockCallback`.

| | |
| --- | --- |
| **Products & IDs** | Monad v4 CLMM spot pools (`UNIV4.143.MONUSDC_500`, `PoolKey` fields) · hooked and dynamic-fee pools refused |
| **Transport** | On-chain txs via `MonteClmmExecutor` (`univ4-oe` worker, `evm/live.rs`) |
| **Auth & gas** | EOA private key + `RPC_URL` · EOA pays gas `MON` (inventory including native `MON` held in executor) |
| **Order types** | IOC swaps (`v4Swap`) and post-only LP range orders (`v4PlaceLimit`, `post_only: true` required for Quoters) |
| **Client order IDs** | Yes (pre-send `u64` `cloid` as v4 position `salt`, pre-ack cancels supported) |
| **Native modify** | Flash-accounting atomic `v4ReplaceLimit` (nets deltas in 1 `unlock()`, refused keeps parent) |
| **Fills** | Swaps: `SwapExecuted` receipt · LP limits: auto-burn/collect receipt |
| **Fees** | Swaps: positive `fee_quote` · LP limits: negative `fee_quote` (maker rebate) |
| **Position & margin** | Spot (`target_base_quantity` required); trading tokens (including native `MON`) pre-funded inside `MonteClmmExecutor` |
| **Startup** | Sweeps pool via `v4CancelAll`; pending tx stops startup |
| **Shutdown** | One `v4CancelAll` for the pool (`shutdown_grace_secs`: `30` s) |
| **Dead-man switch** | None |
| **Reconnect & recovery** | Shared `evm::live` polling (`PoolManager` `Swap` logs trigger auto-burn); fatal error runs `sweep_after_fatal` + `v4CancelAll` |
| **Market data** | [Uniswap v4 Market Data](../market-data/univ4.md) |

::: warning Watch out
- **Quotes use the pre-fee pool price grid:** every `Quoter` must set `post_only: true` (enforced atomically inside `unlockCallback` via `slot0().tick`). Hooked and dynamic-fee pools are refused at startup.
- **Auto-burn race on price reversal:** when any pool `Swap` crosses strictly past a resting range's far edge, the worker submits `v4CancelLimit` to lock in the fill. If price reverses back out before that tx lands, the fill partially or fully unwinds (accrued LP fees are still kept).
- **Pre-funded executor custody isolates native `MON`:** trading `MON` (`currency0 == address(0)`) lives inside `MonteClmmExecutor` so EOA gas payments never drift `venue_position`.
:::

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md) · Comparison: [Order Entry](README.md#comparison).

## Orders

| Order kind | Contract call | Mechanics |
| --- | --- | --- |
| **IOC (`Aggressor`)** | `v4Swap` | `Buy` runs `exactOutput` (`amountSpecified > 0`); `Sell` runs `exactInput` (`amountSpecified < 0`) for named base, capped at `sqrtPriceLimitX96` (net of pool fee). Inverted pools (`currency0` = quote) flip `zeroForOne` (`Buy` = `true`, `Sell` = `false`) and use reciprocal raw price |
| **Limit (`Quoter`, `post_only: true`)** | `v4PlaceLimit` | Single-sided LP range (`salt = bytes32(uint256(cloid))`, width `range_tick_spacings * tick_spacing`, default `1`). Straight pools: `Buy` `tickUpper <= price_tick` (100% `currency1`), `Sell` `tickLower >= price_tick` (100% `currency0`). Inverted pools reverse tick direction (`Buy` `tickLower > currentTick` in `currency0`, `Sell` `tickUpper <= currentTick` in `currency1`, liquidity sized in `currency1`, flipped auto-burn edge). Crossing skips mint and emits `LimitRejected(..., REJECT_POST_ONLY_WOULD_CROSS)` on a confirmed receipt → `PostOnlyWouldCross` |
| **Modify** | `v4ReplaceLimit` | Flash-accounting burn + mint in a single `unlock()`, netting token deltas before settling; refused replace keeps parent resting |
| **Cancel** | `v4CancelLimit` | `u64` `cloid` enables pre-ack cancels; also submitted automatically on full range crossing (auto-burn) |
| **Cancel-all** | `v4CancelAll` | Removes all active positions on the pool in a single `unlock()` |

## Fills and Fees

- **Swaps:** `SwapExecuted` reports exact `(amount0, amount1)`; adapter emits pre-fee average execution price and positive `fee_quote`.
- **LP limit orders:** fills emit on burn/collect (`LimitCanceled` or `LimitReplaced`) using realized `(amount0, amount1, fee0, fee1)`. Accrued LP fees report as a **negative `fee_quote`** (maker rebate).
- **Default simulation fees:** parsed from the instrument's `_<pips>` suffix (`maker = -pips / 100`, `taker = +pips / 100`, e.g. `-5` / `+5` bps for `UNIV4.143.MONUSDC_500`; `default_fee_bps` in `crates/venues/src/fees.rs`). `QueueModel::Clmm` de-grosses recorded fee-inclusive levels/swaps to pre-fee pool prices so simulation matches live.

## Position and Margin

- **Spot:** `target_base_quantity` is required; starting position = executor named-base balance − `target_base_quantity` (inverted pools return `[named_base, named_quote]` so `venue_starting_positions` always tracks the named base).
- **Executor custody:** trading balances live in `MonteClmmExecutor` (`eth_getBalance(executor)` for native `MON` `address(0)`, `balanceOf(executor)` for ERC-20s), while EOA gas `MON` is reported separately via `native_balance`.

## Startup and Shutdown

Startup, before any order:

1. Validates `PoolKey` against `PoolManager` via `univ4::definition::fetch_definition` (refuses hooked or dynamic-fee pools).
2. Refuses accounts with pending transactions.
3. Sweeps any pre-existing active positions on the pool via `v4CancelAll` (`resting_at_startup`).

Shutdown:

| Event | Behavior |
| --- | --- |
| **Graceful shutdown** | One `v4CancelAll` for the pool |
| **Shutdown grace** | `shutdown_grace_secs` (default `30` s) |
| **Dead-man switch** | None |
| **Fatal / drop sweep** | `sweep_after_fatal` + `v4CancelAll` |

## Failures and Recovery

| Condition | Severity | Behavior |
| --- | --- | --- |
| **Expected market-move refusals (`PostOnlyWouldCross`, `OrderNotLive`)** | Reject | Emitted as `LimitRejected` on confirmed receipts (never trigger revert escalation) |
| **Unexpected on-chain revert** | Reject | Mapped to `RejectReason::Reverted` |
| **RPC poll failures** | Retry | Retried by shared [`evm::transport`](../../../crates/venues/src/evm/transport.rs) and [`evm::live`](../../../crates/venues/src/evm/live.rs) worker polling `PoolManager` `Swap` logs filtered to `pool_id` for auto-burn detection |
| **External nonce move or unhealthy state** | Fatal | Runs `sweep_after_fatal` + `v4CancelAll` and stops |

## Configuration

```json
{
  "type": "Univ4",
  "instrument": "UNIV4.143.MONUSDC_500",
  "tick_size": 0.00001,
  "currency0": "0x0000000000000000000000000000000000000000",
  "currency1": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
  "fee": 500,
  "tick_spacing": 10,
  "executor_address": "0x...",
  "range_tick_spacings": 1,
  "target_base_quantity": 1000.0
}
```

### Config fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `instrument` | Yes | — | `UNIV4.<chain>.<BASE><QUOTE>_<pips>` |
| `currency0` | Yes | — | Token0 address (`0x000...000` for native `MON`) |
| `currency1` | Yes | — | Token1 address |
| `fee` | Yes | — | Pool fee in pips |
| `tick_spacing` | Yes | — | Pool tick spacing |
| `executor_address` | Yes | — | Pre-funded `MonteClmmExecutor` contract address |
| `tick_size` | Yes | — | Strategy price step |
| `range_tick_spacings` | No | `1` | Width of LP range orders in `tick_spacing` multiples |
| `target_base_quantity` | Yes | — | Executor named-base balance held when flat |
| `shutdown_grace_secs` | No | `30` | Seconds to wait for shutdown cancels |
| `max_order_quantity` | No | *(none)* | Optional per-order base size cap |
| `max_order_quote_notional` | No | *(none)* | Optional per-order quote notional cap |

- **Secrets:** EOA private key (gas `MON` only) + `RPC_URL`.

## Implementation Notes

| Component | Path / Value |
| --- | --- |
| Contract | `contracts/MonteClmmExecutor.sol` (`PoolManager`: `0x188d586ddcf52439676ca21a244753fa19f9ea8e`) |
| Shared CLMM core | `crates/venues/src/clmm/{math,abi,venue,live}.rs` |
| UNIV4 adapter & runtime | `crates/venues/src/univ4/oe.rs`, `crates/runtime/src/univ4.rs` |
| Simulator | `QueueModel::Clmm` in `crates/simulator/src/simulator/` |
| Gas limits | Swap `350,000` · Place `450,000` · Cancel `400,000` · Replace `650,000` · CancelAll `200,000 + 300,000/order` |
