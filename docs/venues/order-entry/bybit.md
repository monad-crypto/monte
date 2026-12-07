# Bybit Order Entry

- **Bybit order entry trades spot (`category: "spot"`) and linear perpetuals
  (`category: "linear"`).** Orders and cancels go over Bybit V5's Trade
  WebSocket (`wss://stream.bybit.com/v5/trade`), order and fill updates arrive
  on the Private WebSocket (`wss://stream.bybit.com/v5/private`), and startup,
  cancel-all, and recovery use REST (`https://api.bybit.com`).
- **One subaccount and API key per strategy.** Put the HMAC API key and secret
  in `--secrets-env` (`BYBIT_API_KEY` and `BYBIT_API_SECRET` by default, or
  configured via `api_key_env` and `api_secret_env`). Startup locks both the
  API key and the account's Bybit UID (`userID`).
- **Unified Trading Account (UTA), one-way mode.** Linear perpetuals require
  one-way mode (`positionIdx = 0`) and set `leverage` at startup. Spot orders
  trade without borrowing (`isLeverage = 0`) and start from the account's base
  `walletBalance` minus `target_base_quantity`.
- **No native modify.** `price_change_mode: modify` is refused at startup; use
  `cancel_and_submit`, `cancel_then_submit`, or `submit_then_cancel`.
- **Orders off tick, off size step, below `minOrderQty`, or below minimum
  notional fail fast** as local checks (three in a row stop the strategy).
- **A lost connection is recovered; anything that may leave the position wrong
  is fatal:** a fill the strategy did not place, a liquidation or ADL
  (`BustTrade`, `AdlTrade`, `CancelAllBeforeLiq`), or a position/balance
  mismatch after reconnect.

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md).
Comparison with other venues: [Order Entry](README.md#comparison).
Market data: [Bybit Market Data](../market-data/bybit.md).

## Contents

- [Orders](#orders)
- [Fills and Fees](#fills-and-fees)
- [Position and Margin](#position-and-margin)
- [Startup and Shutdown](#startup-and-shutdown)
- [Failures and Recovery](#failures-and-recovery)
- [Timestamps](#timestamps)
- [Configuration](#configuration)
- [Implementation Notes](#implementation-notes)

## Orders

- **Client order IDs (`orderLinkId`):** each order receives a unique
  `orderLinkId` (`b<run_hex>-<seq>`, at most 24 characters) before sending, and
  cancels name it (`orderLinkId`, or `orderId` once known).
- **Pre-ack cancels:** a cancel requested before its submit has left the
  process removes the order locally and emits `CancelAccepted` immediately. A
  cancel sent before the private stream acknowledges the order is retried once
  on ack if Bybit refuses it as unknown (`110001` / `170213`).
- **Batching:** queued submits and cancels are batched into `order.create-batch`
  and `order.cancel-batch` (up to 10 orders per batch on spot, 20 on linear).
- **Order types:** `Limit` with `GTC`, `PostOnly`, or `IOC`. Market orders are
  refused locally; use limit `IOC`.
- **Asynchronous acceptance:** Bybit's Trade WS `order.create` reply (`retCode:
  0`) only confirms gateway receipt; a crossing `PostOnly` order still returns
  `retCode: 0` there and is then rejected on the private `order` stream with
  `EC_PostOnlyWillTakeLiquidity`. The adapter therefore waits for the private
  `order` stream (`New` / `PartiallyFilled` / `Filled`) to emit `Accepted`.
- **IOC expiry:** an IOC that matches nothing (`EC_NoImmediateQtyToFill` /
  `EC_NoEnoughQtyToFill`, or `Cancelled` with no cancel requested) is reported
  as `Expired`, not `Rejected`.
- **Local checks:** prices must be positive multiples of `priceFilter.tickSize`,
  quantities positive multiples of `qty_step` (`basePrecision` on spot,
  `qtyStep` on linear) and at least `minOrderQty`, and order notional at least
  `minOrderAmt` (spot) or `minNotionalValue` (linear). Simulation reads the
  same limits from the recording's market definition (`recorded_size_rules`).
- **No local pacing:** rate-limit refusals (`10006`, `10018`, `10403`, `10429`)
  map to `RejectReason::RateLimited`, triggering the strategy's rate-limit
  backoff.

## Fills and Fees

- **Fills** come from the private `execution.<category>` stream (and
  `/v5/execution/list` during recovery), deduplicated by `execId`.
- **Liquidity:** `isMaker: true` maps to `Passive`, `false` to `Aggressive`.
- **Fees:**
  - **Linear:** `execFee` is reported in the settlement/quote currency (e.g.
    `USDT`; negative for maker rebates) and recorded directly as `fee_quote`.
  - **Spot:** Bybit UTA charges spot Buy fees in the base currency and Sell
    fees in the quote currency. When `feeCurrency` is the base coin, the
    adapter converts `fee_quote = execFee * execPrice` and accounts for the
    base-coin fee deduction in recovery balance reconciliation.
- **No fee config:** `maker_fee_bps` and `taker_fee_bps` are refused because
  fills report their own fees.

## Position and Margin

- **Linear perpetuals:** cross margin, one-way mode (`positionIdx = 0`).
  `leverage` is required in `runtime.json`, validated against
  `leverageFilter`, and set via `POST /v5/position/set-leverage` at startup
  (tolerating `110043` when already set). Starting position is read from
  `GET /v5/position/list`. Hedge mode (`positionIdx != 0`) aborts startup.
- **Spot:** cash trading without margin borrowing (`isLeverage = 0`).
  `target_base_quantity` is required in `runtime.json` for live trading; the
  strategy starts from the Unified account's base `walletBalance` minus
  `target_base_quantity`.

## Startup and Shutdown

Startup, before any order:

1. Validates credentials and reads the account UID via `GET /v5/user/query-api`,
   claiming exclusive host locks on both the API key and the UID.
2. Fetches `/v5/market/instruments-info` for `(category, symbol)`, verifies
   `status == "Trading"`, that the resolved instrument matches `venue.instrument`,
   and that `tick_size` is a multiple of `priceFilter.tickSize`.
3. Lists regular open orders across spot and linear (USDT/USDC) via
   `/v5/order/realtime`: any order on another category or symbol aborts
   startup. Resting orders on our symbol are cancelled via
   `POST /v5/order/cancel-all` and confirmed empty (`resting_at_startup`).
4. For linear: sets leverage and reads starting position. For spot: reads
   starting base `walletBalance`.
5. Opens and authenticates the Private WS (subscribing to `order.<category>`
   and `execution.<category>`) and Trade WS.

Shutdown:

- **Cancel-all:** graceful shutdown sends `POST /v5/order/cancel-all` scoped to
  `(category, symbol)`, clearing even untracked orders while the private `order`
  stream reports each cancelled order as `CancelAccepted`.
- **`shutdown_grace_secs`** (default 10) bounds the wait.
- **Dropping the venue with orders open** runs a final REST `cancel-all` sweep.

## Failures and Recovery

- **Lost or silent connection, or Trade WS `10019` restart:** the worker rejects
  unsent queued requests as `NotSent`, reconnects both Private WS and Trade WS
  with backoff, cancels all open orders via REST `POST /v5/order/cancel-all`,
  settles every open order from `/v5/execution/list` and `/v5/order/realtime` +
  `/v5/order/history`, and confirms the linear position or spot base balance
  matches `initial + fills`.
- **Fatal:** an unknown order update or fill, a liquidation or ADL execution or
  cancel (`BustTrade`, `AdlTrade`, `Delivery`, `CancelAllBeforeLiq`,
  `CancelAllBeforeAdl`), an acknowledged order that recovery cannot settle, or a
  position/balance mismatch after reconnect. On a fatal, the worker runs a REST
  `cancel-all` sweep and stops.

## Timestamps

- **`send_start_ts` / `send_done_ts`:** around writing the frame to the Trade WS
  (or around the REST `cancel-all` request for graceful shutdown).
- **`answer_observed_ts`:** when the `bybit-oe` worker received the Trade WS
  reply or Private WS message.
- **`venue_ts`:** `updatedTime` (or `createdTime`) on `order` updates and
  `execTime` on `execution` messages, in milliseconds. Trade WS error replies
  carry no `venue_ts`.

## Configuration

Linear perpetual:

```json
{
  "strategy_id": "Strategy:bybit_btc_perp",
  "venue": {
    "type": "Bybit",
    "instrument": "BYBIT.BTCUSDTP",
    "tick_size": 0.1,
    "category": "linear",
    "symbol": "BTCUSDT",
    "leverage": 5,
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

Spot:

```json
{
  "strategy_id": "Strategy:bybit_btc_spot",
  "venue": {
    "type": "Bybit",
    "instrument": "BYBIT.BTCUSDT",
    "tick_size": 0.1,
    "category": "spot",
    "symbol": "BTCUSDT",
    "target_base_quantity": 0.5,
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

- **`category`:** `"spot"` or `"linear"`.
- **`symbol`:** Bybit's uppercase symbol (e.g. `BTCUSDT`). Must match
  `instrument` (`BYBIT.<symbol>` for spot, `BYBIT.<symbol>P` for linear).
- **`leverage`:** required for `linear`, refused for `spot`.
- **`target_base_quantity`:** required for live `spot`, refused for `linear`.
- **Optional:** `network` (`mainnet`, the default, or `testnet`),
  `api_key_env` (default `BYBIT_API_KEY`), `api_secret_env` (default
  `BYBIT_API_SECRET`), `shutdown_grace_secs` (10), `max_order_quantity`,
  `max_order_quote_notional`. Unknown fields and fee keys are rejected.

## Implementation Notes

- **Code:** `crates/venues/src/bybit/`: `mod.rs` (market definitions and
  network URLs), `signing.rs` (HMAC-SHA256), `units.rs` (tick/step/notional/leverage
  validation), `orders.rs` and `orders/updates.rs` (order state, batching,
  private stream & fee handling), `live.rs` and `live/recovery.rs` (`bybit-oe`
  worker session and recovery), and `order_entry_tests.rs`. Runtime assembly is
  in `crates/runtime/src/bybit.rs`.
- **Capabilities** (`algo_mm_core::venue_capabilities`, `BYBIT`): client order
  IDs (`orderLinkId`), no native modify (`ModifySupport::Unsupported`),
  `requires_post_only: false`, `fills_report_fees: true`, `cancel_all: true`.
