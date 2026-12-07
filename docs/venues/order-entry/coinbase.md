# Coinbase Order Entry

- **Coinbase order entry trades one spot product** via the Advanced Trade API
  (`POST /api/v3/brokerage/orders` and `POST /api/v3/brokerage/orders/batch_cancel`),
  receiving real-time order updates and fills on the authenticated `user`
  WebSocket channel (`wss://advanced-trade-ws-user.coinbase.com`).
- **Use a dedicated CDP API key and portfolio.** Create a Coinbase Developer
  Platform (CDP) API key with `view` and `trade` permissions on the strategy's
  portfolio, and put its key name in `COINBASE_API_KEY_NAME` (or
  `api_key_name_env`) and private key in `STRATEGY_PRIVATE_KEY` (or
  `private_key_env`). Both Ed25519 (`EdDSA`, recommended) and ECDSA P-256
  (`ES256`) keys are supported and auto-detected.
- **No modify.** Coinbase cancels by exchange-assigned `order_id`, not
  `client_order_id`, and `price_change_mode: modify` is refused. A Quoter
  reprices with `cancel_then_submit` or `submit_then_cancel`.
- **Spot position comes from `target_base_quantity`.** Startup reads the
  account's base balance (`available_balance + hold`) and starts at
  `base_balance - target_base_quantity`, as on KURU2 and Crystal.
- **A lost connection, sequence gap, or ambiguous REST send is recovered;
  anything that may leave the position wrong is fatal:** an order or fill on
  the product that this strategy did not place, an authentication refusal, or a
  base balance that does not match the fills counted after recovery. An order
  resting on another product stops startup.

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md).
Comparison with other venues: [Order Entry](README.md#comparison).
Market data: [Coinbase Market Data](../market-data/coinbase.md).

## Contents

- [Orders](#orders)
- [Fills and Fees](#fills-and-fees)
- [Position and Margin](#position-and-margin)
- [Startup and Shutdown](#startup-and-shutdown)
- [Failures and Recovery](#failures-and-recovery)
- [Configuration](#configuration)
- [Implementation Notes](#implementation-notes)

## Orders

- **Order IDs**: each submit carries a unique `client_order_id` (`cb-<run_ms>-<seq>`)
  for idempotency and WebSocket correlation. Coinbase's `batch_cancel` takes
  exchange-assigned `order_id`s, so an order cannot be cancelled until its
  submit reply (or an earlier `user` WebSocket update) provides its `order_id`
  (`client_order_ids: false` in `algo_mm_core::venue_capabilities`).
- **Order types**:
  - Limit GTC (`OrderType::Limit`, `TimeInForce::Gtc`) sends `limit_limit_gtc`
    with `post_only` as configured.
  - Limit IOC (`OrderType::Limit`, `TimeInForce::Ioc`) sends `sor_limit_ioc`
    (`post_only: true` on IOC is rejected locally).
- **Cancel batching**: cancel requests queued together go out in one
  `POST /api/v3/brokerage/orders/batch_cancel` (up to 50 order IDs per call).
- **No modify**: `price_change_mode: modify` is refused by strategy validation,
  live and in simulation.
- **`post_only` Quoters**: resting orders need not be post-only. A post-only
  order that would cross is refused (`INVALID_LIMIT_PRICE_POST_ONLY` ->
  `PostOnlyWouldCross`), counted toward the
  [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects).
- **Tick and size grids**: startup reads `quote_increment`, `base_increment`,
  `base_min_size`, `base_max_size`, `quote_min_size`, and `quote_max_size` from
  `GET /api/v3/brokerage/products/{product_id}`. `tick_size` must be a positive
  whole multiple of `quote_increment`. Off-grid prices, off-step sizes, or
  orders below the minimums fail fast as local checks (`InvalidPrice`,
  `InvalidSize`, `BelowMinimumValue`).
- **Send times**: each submit or cancel carries `send_start_ts` (after JWT
  signing, immediately before the HTTP request) and `send_done_ts` (when the
  HTTP response returns).
- **Rate limits**: HTTP 429 is rejected as `rate_limited`, triggering the
  strategy's [rate-limit backoff](../../architecture/prod-strategy-architecture.md#rate-limits).

## Fills and Fees

- **Acceptance**: `POST /api/v3/brokerage/orders` returns `order_id` in
  `success_response`, which accepts the order (or a `user` WebSocket update
  matching `client_order_id` if it arrives first).
- **Fills**: the `user` WebSocket channel delivers cumulative order state
  (`cumulative_quantity`, `avg_price`, `filled_value`, `total_fees`). The
  adapter emits an `OrderEvent::Filled` for each positive delta in
  `cumulative_quantity`, computing the incremental fill price and fee delta.
- **Order end**: `FILLED` ends the order once its cumulative quantity is
  applied; `CANCELLED` emits `CancelAccepted` if requested by the strategy,
  `PostOnlyWouldCross` if rejected immediately as post-only, or `Expired`
  otherwise (for example, an IOC's unfilled remainder or self-trade
  prevention).
- **Fees**: reported per fill from the `total_fees` delta in quote currency.
  Fee overrides (`maker_fee_bps`, `taker_fee_bps`) are refused in live config.

## Position and Margin

- **Spot only, no margin**: orders settle against the portfolio's base and
  quote balances (`available_balance + hold` from `GET /api/v3/brokerage/accounts`).
- **One portfolio, one strategy**: use a dedicated portfolio and CDP API key
  per strategy. The wallet lock prevents two local processes from trading the
  same API key or portfolio (`retail_portfolio_id`). Do not share the account
  with another trader or process on the same product: startup, recovery, and
  shutdown/fatal sweeps cancel **every** open order on `product_id`.
- **Starting position**: read from the account's total base balance minus
  `target_base_quantity`; see
  [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Fatal**: an order or fill on the product that this strategy did not place,
  or a base balance that does not match `initial_base + net_filled` after
  recovery.

## Startup and Shutdown

Startup, before any order:

1. Reads `GET /api/v3/brokerage/products/{product_id}`, checks `product_type == SPOT`,
   checks that the market is online and tradable, verifies its derived
   instrument ID matches `instrument`, and verifies `tick_size` is a multiple
   of `quote_increment`.
2. Lists all `OPEN`, `PENDING`, `QUEUED`, and `CANCEL_QUEUED` orders via
   `GET /api/v3/brokerage/orders/historical/batch` (`OPEN` queried separately
   from `PENDING`/`QUEUED`/`CANCEL_QUEUED` per Coinbase API rules). An order
   on any other product stops startup. Cancels any orders resting on
   `product_id` via `batch_cancel` and confirms none remain.
3. Reads the account's base balance (`GET /api/v3/brokerage/accounts`) for
   recovery reconciliation and startup position.
4. Opens `wss://advanced-trade-ws-user.coinbase.com` and subscribes to `user`
   and `heartbeats` for `product_id` with freshly signed CDP JWTs.

Shutdown:

- **Graceful shutdown**: cancels every open order via `batch_cancel` and waits
  for `CANCELLED` updates up to `shutdown_grace_secs` (default 10 s).
- **On a fatal error, or dropping the venue with orders open**: lists open
  orders on `product_id` and cancels them via `batch_cancel`.

## Failures and Recovery

- **Recoverable**: a dropped or silent `user` WebSocket (60 s without frames),
  a `sequence_num` gap on the `user` WebSocket, or a 5xx / timeout / network
  error on a REST send. The worker reconnects the WebSocket, cancels any open
  orders on `product_id`, settles every acknowledged open order from
  `GET /api/v3/brokerage/orders/historical/{id}` and any unacknowledged orders
  from `orders/historical/batch`, rejects unfound unacknowledged orders as
  `NotSent` after the settle deadline, and confirms the base balance matches
  `initial_base + net_filled`.
- **Fatal**: HTTP 401/403 (invalid credentials or permissions), a `user`
  WebSocket error frame, an order or fill on `product_id` that this strategy
  did not place, an acknowledged order that cannot be settled during recovery,
  or a base balance mismatch after recovery.

## Configuration

```json
{
  "strategy_id": "Strategy:coinbase_mon",
  "venue": {
    "type": "Coinbase",
    "instrument": "COINBASE.MONUSD",
    "tick_size": 0.000001,
    "product_id": "MON-USD",
    "target_base_quantity": 1000,
    "max_order_quantity": 5000,
    "max_order_quote_notional": 100
  }
}
```

- **`product_id`**: Coinbase spot product ID (`MON-USD`, `BTC-USD`). Startup
  verifies that Coinbase names it `instrument`.
- **`target_base_quantity`**: base balance held when flat (required to trade
  live).
- **`api_key_name_env`**: optional env var holding the CDP API key name
  (default `COINBASE_API_KEY_NAME`).
- **`private_key_env`**: optional env var holding the CDP API private key
  (default `STRATEGY_PRIVATE_KEY`). Accepts Ed25519 (PKCS#8 PEM or raw 32/64-byte
  base64) or ECDSA P-256 (SEC1 or PKCS#8 PEM; `\n` escapes are normalized).
- **Optional**: `shutdown_grace_secs` (10), `max_order_quantity`,
  `max_order_quote_notional`. Unknown fields and fee fields (`maker_fee_bps`,
  `taker_fee_bps`) are refused.

## Implementation Notes

- **Code**: `crates/venues/src/coinbase/`: `signing.rs` (CDP JWT for Ed25519
  `EdDSA` and P-256 `ES256`, matching `coinbase/coinbase-advanced-py`),
  `units.rs` (`BrokerageProduct`, `MarketUnits`), `orders.rs` (order state,
  reject classification, cumulative fill/fee delta tracking), `live.rs`,
  `live/rest.rs`, `live/recovery.rs`. `crates/venues/src/coinbase.rs` holds the
  market definition shared with the recorder. Runtime wiring is in
  `crates/runtime/src/coinbase.rs`.
- **Capabilities** (`algo_mm_core::venue_capabilities`, `COINBASE`):
  `client_order_ids: false`, `modify: ModifySupport::Unsupported`,
  `requires_post_only: false`, `fills_report_fees: true`, `cancel_all: false`.
- **Tests**: `crates/venues/src/coinbase/order_entry_tests.rs` tests signing,
  startup checks and cancels, order lifecycle, cumulative fees, rejects,
  rate-limit 429s, reconnect recovery, unknown fills, balance mismatch, and
  action timing against a local fake REST + WebSocket server.
- **Not yet checked live**: real-money order placement, post-only crossing
  reject text, `user` WebSocket cumulative fill/fee payloads, startup/shutdown
  cancels, and reconnect recovery against production Coinbase Advanced Trade
  (Coinbase offers no live-behavior trading testnet for Advanced Trade).
