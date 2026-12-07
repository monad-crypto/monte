# Kraken Order Entry

- **Kraken order entry trades one spot pair** over Kraken's authenticated
  WebSocket v2 (`wss://ws-auth.kraken.com/v2`), with no gas. Margin orders
  and derivatives are not traded.
- **Authenticated with an API key and secret.** REST v0 private endpoints
  (`AssetPairs` is public; `GetWebSocketsToken`, `OpenOrders`, `CancelOrder`,
  `QueryOrders`, `TradesHistory`, and `Balance` are private) sign with
  HMAC-SHA512 using the API key (`KRAKEN_API_KEY` by default) and base64 API
  secret (`STRATEGY_PRIVATE_KEY` by default). The WebSocket token expires
  after 15 minutes and is refreshed proactively every 10 minutes.
- **No native modify.** `amend_order` edits an order in place under the same
  order ID and total quantity, while `edit_order` cancels and replaces by
  Kraken's `order_id` only. Quoters in `modify` mode are rejected by strategy
  validation, live and in simulation; use `cancel_and_submit`,
  `cancel_then_submit`, or `submit_then_cancel`.
- **Fees are always paid in quote currency.** Every `add_order` sets
  `fee_preference` to `quote` (overriding Kraken's default of base-currency
  fees on sells), so buy and sell fills alike move the spot base balance by
  exact fill quantity and report their fee in quote.
- **Starting position comes from `target_base_quantity`.** Startup reads the
  account's spot base balance (`Balance` with `assetVersion: 1` in the POST
  body) once resting orders are cancelled and starts the strategy at
  `base_balance - target_base_quantity`.
- **One account per strategy.** Because Kraken Spot REST v0 exposes no stable
  account ID, the local wallet lock claims the API key's fingerprint; do not
  configure two strategies with different API keys from the same Kraken
  account.
- **A lost connection is recovered; anything that may leave the balance
  wrong is fatal:** a fill the strategy did not place, a liquidation, or a
  base balance the fills do not explain after a reconnect. An order resting
  on another pair stops startup.

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md).
Comparison with other venues: [Order Entry](README.md#comparison).
Market data: [Kraken Market Data](../market-data/kraken.md).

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

- **Client order IDs (`cl_ord_id`):** each order gets a 128-bit ID before
  sending (the run's start time in the high 64 bits and a monotonic counter in
  the low 64), formatted as 32 lowercase hex characters (Kraken's Short UUID
  format). Cancels name `cl_ord_id`, so an order can be cancelled before
  Kraken acknowledges it.
- **Cancels before send or ack:** a cancel requested before its `add_order`
  hits the socket removes the order locally and emits `CancelAccepted` with
  nothing sent. If a cancel sent before the placement's reply is refused as
  `Unknown order` while the placement is still in flight, the adapter defers
  it and sends it once more at acknowledgment.
- **Order types and TIF:** `Limit` orders with `Gtc` or `Ioc`. `post_only`
  sets `post_only: true` on `add_order` (cannot be combined with `Ioc`).
- **Requests in flight:** each placement sends one `add_order` and each live
  cancel sends one `cancel_order` carrying a single `cl_ord_id` (so `req_id`
  unambiguously identifies the order even on error replies without a `result`
  object). Up to 64 requests may await replies at once. Best-effort
  shutdown/fatal sweeps batch up to 50 `cl_ord_id`s per `cancel_order`.
- **Local checks:** prices off `tick_size` (`InvalidPrice`), sizes off
  `10^-lot_decimals` or below `ordermin` (`InvalidSize`), and orders below
  `costmin` (`BelowMinimumValue`) are refused locally before sending, and the
  strategy sizes reducing orders by the same limits (`order_rules` live,
  `recorded_size_rules` in simulation).
- **Send times:** each action record carries when its WebSocket frame was
  written (`send_start_ts`, `send_done_ts`; see
  [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps)).

## Fills and Fees

- **Acceptance:** the `add_order` reply (`success: true`) or the `executions`
  channel `new` update accepts the order with Kraken's `order_id`.
- **Fills** come from the `executions` channel (`exec_type: "trade"`),
  deduplicated by `exec_id`. Liquidity is mapped from `liquidity_ind` (`m` ->
  `Maker`, `t` -> `Taker`).
- **Fees** are read from each trade's `fees` array in quote currency. Because
  every order sets `fee_preference: "quote"`, a fee reported in any other
  asset is treated as fatal. `maker_fee_bps` and `taker_fee_bps` are refused
  in `runtime.json`.

## Position and Margin

- **Spot only:** orders set `margin: false` (default). Fund the account with
  both base and quote assets before trading.
- **Starting position:** set `target_base_quantity` to the base balance the
  account holds when flat. Startup cancels resting orders, reads `Balance`
  (`assetVersion: 1`), and starts at `base_balance - target_base_quantity`.
- **Reconciliation:** the adapter tracks `startup_base_balance + net_filled_lots`
  across every fill it counts and checks it against `Balance` after every
  reconnect.

## Startup and Shutdown

Startup, before any order:

1. Reads the pair from public `AssetPairs`, verifies it resolves to
   `instrument`, checks `status == "online"`, and checks that `tick_size` is a
   whole multiple of Kraken's `tick_size`.
2. Lists open orders via private `OpenOrders`. An order resting on any other
   pair stops startup.
3. Cancels any resting orders on the configured pair via `CancelOrder` and
   confirms none remain (`resting_at_startup`).
4. Reads the account's starting base balance via `Balance` (`assetVersion: 1`).
5. Fetches a WebSocket token via `GetWebSocketsToken`, connects to
   `wss://ws-auth.kraken.com/v2`, and subscribes to `executions`
   (`snap_orders: false`, `snap_trades: false`, `order_status: true`).

Shutdown:

- **No pair-scoped cancel-all:** Kraken's `cancel_all` spans the entire
  account, so graceful shutdown cancels the strategy's orders by `cl_ord_id`
  via `cancel_order`.
- **`shutdown_grace_secs`** (default 10) bounds the wait.
- **Dropping the venue with orders still open** sends batched `cancel_order`
  sweeps over the socket (up to 50 IDs each) and sweeps `OpenOrders` over REST.

## Failures and Recovery

- **A lost or silent connection is recovered.** The worker rejects unsent
  queued orders and newly arriving requests with `NotSent`, fetches a fresh
  WebSocket token, reconnects and re-subscribes to `executions`, cancels
  tracked and resting orders over REST, settles every tracked order from
  `QueryOrders` and `TradesHistory` (`consolidate_taker: false`, cursor
  paginated), and confirms the spot base balance via `Balance`.
- **Fatal:** a fill for an order the strategy did not place, a liquidation
  event, a fee in a non-quote currency, an order that cannot be settled within
  the recovery deadline, or a base balance mismatch after recovery. On a fatal
  error, the worker cancels open orders over the socket (if connected) and
  sweeps `OpenOrders` over REST.
- **Nonce window:** wallet telemetry polls `Balance` every 30 seconds while
  the order-entry worker calls private REST endpoints on startup, token
  refresh, and reconnect. The process shares a monotonic microsecond nonce
  counter across threads; setting a small nonce window (e.g. 5000 ms) on the
  Kraken API key avoids occasional out-of-order HTTP arrival races.

## Timestamps

- **A response's `venue_ts` is Kraken's own timestamp:** `time_in` on
  WebSocket `add_order` / `cancel_order` replies, `timestamp` on `executions`
  channel updates (`new`, `trade`, `canceled`, `expired`), and `time` /
  `closetm` on REST recovery (`TradesHistory` / `QueryOrders`).
- Local refusals (and any REST recovery entry without a venue timestamp) carry
  no `venue_ts`.

## Configuration

```json
{
  "strategy_id": "Strategy:kraken_btc",
  "venue": {
    "type": "Kraken",
    "instrument": "KRAKEN.BTCUSD",
    "tick_size": 0.1,
    "native_id": "BTC/USD",
    "target_base_quantity": 0.05,
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

- **`native_id`** is the WebSocket v2 pair (`BTC/USD` for `KRAKEN.BTCUSD`),
  matching the recorder's recorded instruments entry.
- **`target_base_quantity`** is required to trade live; see
  [Position and Margin](#position-and-margin).
- **Credentials in `--secrets-env`:** `KRAKEN_API_KEY` (override with
  `api_key_env`) and `STRATEGY_PRIVATE_KEY` (override with `private_key_env`,
  holding Kraken's base64-encoded API secret). The API key needs permissions
  for *Query Funds*, *Query Open Orders & Trades*, *Query Closed Orders &
  Trades*, and *Create & Modify Orders* / *Cancel & Close Orders*.
- **Optional:** `shutdown_grace_secs` (10), `max_order_quantity`,
  `max_order_quote_notional`, `api_key_env`, `private_key_env`. Unknown fields
  are rejected.
- **No fee keys:** `maker_fee_bps` and `taker_fee_bps` are refused; fills
  report their fee.

## Implementation Notes

- **Code:** `crates/venues/src/kraken.rs` (market definitions, schema v2 with
  `min_base_amount`, `min_quote_amount`, `tick_size`) and
  `crates/venues/src/kraken/`: `signing.rs` (HMAC-SHA512 + monotonic nonce),
  `units.rs`, `rest.rs`, `orders.rs`, `live.rs`, `live/recovery.rs`, and
  `order_entry_tests.rs`. Runtime wiring is in `crates/runtime/src/kraken.rs`.
- **Transport choice & latency benchmark:** Kraken Spot offers WebSocket v2
  (`add_order` / `cancel_order`, plus `batch_add` requiring ≥2 orders) and
  REST (`/0/private/AddOrder`, `/0/private/CancelOrder`). Measured on
  `BTC/USD` from `fal1` (10 far-from-mid cycles each, paced within the
  Starter-tier rate counter):

  | Transport | p50 | p90 | p99 | min | max |
  | :--- | ---: | ---: | ---: | ---: | ---: |
  | WS v2 `add_order` | 25.31 ms | 26.10 ms | 32.39 ms | 24.42 ms | 32.39 ms |
  | WS v2 `cancel_order` | 24.83 ms | 25.09 ms | 25.63 ms | 24.03 ms | 25.63 ms |
  | WS v2 `batch_add(2)` | 25.52 ms | 25.69 ms | 25.82 ms | 24.64 ms | 25.82 ms |
  | REST `AddOrder` | 33.06 ms | 35.15 ms | 40.89 ms | 30.35 ms | 40.89 ms |
  | REST `CancelOrder` | 33.25 ms | 36.06 ms | 38.25 ms | 31.32 ms | 38.25 ms |

  The adapter uses persistent WebSocket v2 single-order `add_order` and
  `cancel_order` (~8 ms faster than REST, tighter tails, and `req_id`
  unambiguously identifies each order on error replies without a `result`
  object). Live `#[ignore]` verification and benchmark tests live in
  `crates/venues/src/kraken/order_entry_tests.rs` (`kraken_live_*`).
- **Crossing `post_only` behavior (observed live):** Kraken WS v2 may reply
  `add_order` `success: true` (`Accepted`) and then cancel the order on
  `executions` ~50–100 µs later (`Expired`), or emit `executions` first
  (`Rejected(PostOnlyWouldCross)`). Both transitions are valid for the order
  manager.
- **Capabilities** (`algo_mm_core::venue_capabilities`, `KRAKEN`):
  `client_order_ids: true`, `modify: ModifySupport::Unsupported`,
  `requires_post_only: false`, `fills_report_fees: true`, `cancel_all: false`.
