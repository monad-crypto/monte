# HelloTrade Order Entry

- **HelloTrade is a cross-margin perpetuals venue on Monad (chain 143).**
  Orders are signed with the strategy key (EIP-712, over the `HelloVault`
  domain) and sent over its trading websocket, with no gas.
- **Fund the wallet in HelloTrade and apply an invite code first,** or
  authentication fails with 4015; the venue never deposits. Some regions are
  refused (`region_restricted`).
- **`leverage` is required and sets the margin each order reserves.** Startup
  sets it on the instrument and stops above its `maxLeverage`; past free
  collateral divided by it, orders reject with `4100 Insufficient margin`.
- **No modify and no local pacing.** Startup rejects a `modify` Quoter, and
  requests over HelloTrade's rate limit come back as `rate_limited`
  rejections (code 4029), which back the strategy off the venue: submits
  muted, or cancels delayed, for growing waits, then `Stopped` mode; see
  [Rate Limits](../../architecture/prod-strategy-architecture.md#rate-limits).
  The limit measured from production rejects is about 20 requests in any 2 s
  (a requote is two: a cancel and a new order).
- **Execution reports carry no fee.** Each fill is charged the configured
  (or default tier 0) fee; higher-tier rebates never show in post-trade.
- **Anything that may leave the position wrong is fatal:** a fill the
  strategy did not place, a liquidation, or a lost connection cancels every
  order on the instrument and stops the venue, with no reconnect. An order on
  another instrument stops startup.

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md).
Comparison with other venues: [Order Entry](README.md).
Market data: [HelloTrade Market Data](../market-data/hellotrade.md).

## Contents

- [Orders](#orders)
- [Fills and Fees](#fills-and-fees)
- [Position and Margin](#position-and-margin)
- [Startup and Shutdown](#startup-and-shutdown)
- [Failures and Recovery](#failures-and-recovery)
- [Configuration](#configuration)
- [Implementation Notes](#implementation-notes)

## Orders

- **Trader order IDs**: each order carries an ID the strategy chooses
  (centiseconds since 2026, so a restart never reuses one), and cancels name
  it. So an order can be canceled before HelloTrade acknowledges it.
- **No modify**: startup rejects a Quoter in `modify` mode. HelloTrade's
  `replaceOrder` keeps the old order's IDs, which the order manager's separate
  old and new orders cannot follow. A reprice is a cancel and a new order.
- **`post_only` Quoters** send HelloTrade post-only orders. One that would
  cross is canceled by HelloTrade and reported as a rejection, which counts
  toward the
  [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects).
- **Tick and size**: price and quantity precision, minimum size, and the
  quantity increment come from the venue's instrument listing at startup.
  `tick_size` must land on that price grid. A price or size with more
  decimals than allowed, or off the increment, is rejected, never rounded.
  The strategy sizes reducing orders by the increment (or the quantity
  precision when the listing gives none) and the minimum size, as strategy
  simulation does from the recording. An increment that is not one over a
  whole number, such as 0.3, fails startup: no size grid expresses it.
- **Send times**: each action record carries when its message was written to
  the socket (`send_start_ts`, `send_done_ts`; see
  [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps)).
  A cancel waiting for its order's placement reply is timed when it goes.
- **Nothing paces requests locally.** HelloTrade allows 20 requests per
  rolling second and 3,000 signed requests per rolling 5 minutes per wallet
  (cancels get twice that); production rejects put the effective limit at
  about 20 requests in any 2 s.
  - Over either limit comes back as a rejection (error 4029 or 4035).
  - A rejected submit counts toward the submit-reject policy, a rejected
    cancel toward the cancel-reject policy.

## Fills and Fees

Execution reports drive order state:

- **An `Add` or first fill** accepts the order.
- **`Executed`** reports fills.
- **`Cancelled`** ends it. A cancel the strategy did not ask for, such as
  self-trade prevention, is reported as an expiry.

Fees:

- **Fees are in bps of notional, from config.** Execution reports carry no
  fee, so each fill's `fee_quote` is computed from `maker_fee_bps` (default
  0) and `taker_fee_bps` (default 2).
- **The defaults are tier 0** (`default_fee_bps` in
  `crates/venues/src/fees.rs`), charged at execution. Higher tiers are
  rebated the next day and do not show in post-trade.
- **The old `maker_fee_rate` and `taker_fee_rate`,** fractions of notional,
  are refused: rename them and multiply by 10,000.

## Position and Margin

- **Cross margin.** `leverage` (a whole number, 5 for 5x) is set as the
  instrument's cross-margin leverage with a signed REST `update_leverage`
  before the session opens.
- **Leverage sets the margin each order reserves,** so free collateral
  divided by it caps what the strategy can hold and quote. Past that, orders
  are rejected with `4100 Insufficient margin`.
- **On cross margin it does not move the liquidation price.**
- **Above the instrument's `maxLeverage`** stops startup.
- **When the account holds a position,** startup waits until the account
  summary shows the new leverage.
- **Starting position** is read from the account; see
  [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Fatal**: a fill the strategy did not place, a busted fill, or a
  liquidation; see [Failures and Recovery](#failures-and-recovery).

## Startup and Shutdown

Startup, before any order:

1. Lists the account's orders on the instrument with the REST `open_orders`.
   An order on another instrument stops startup.
2. Sends one signed `cancelAll` for the instrument over a session of its own,
   and reads the account again.
3. Reads the instrument and sets leverage.
4. Reads the
   [account position](../../operations/live-strategies.md#position-at-startup).
5. Opens the authenticated session the strategy trades on.

Shutdown:

- **A graceful shutdown** cancels with one signed `cancelAll` for the
  instrument rather than a `cancelOrder` per order; each order still ends on
  its `Cancelled` report. An order whose placement is unanswered sends its own
  cancel once acknowledged. An error reply to the `cancelAll` names no order,
  so it is fatal, which cancels everything again.
- **`shutdown_grace_secs`** (default 10) bounds the wait.
- **Dropping the venue with orders still open** also cancels them all.

## Failures and Recovery

- **Fatal**, since the position may no longer match the venue: a fill the
  strategy did not place, a busted fill, a liquidation, an error that names no
  order, or a lost or silent connection.
- **On a fatal**, the venue cancels every order on the instrument (over a new
  session if the connection is gone), then refuses further requests.
- **No reconnect**: execution reports missed while disconnected would leave
  the position wrong.
- **Rate limits**: `rate_limited` rejections (4029, or 4035 for the
  5-minute signed-request limit) back the strategy off the venue, as in
  [Orders](#orders).
- **Margin**: `4100 Insufficient margin` once orders would exceed free
  collateral divided by `leverage`.
- **Account access**: 4015 at authentication means the wallet has no applied
  invite code; `region_restricted` means the host's region is refused.

## Configuration

```json
{
  "strategy_id": "Strategy:hellotrade_btc",
  "venue": {
    "type": "HelloTrade",
    "instrument": "HELLOTRADE.BTCUSDCP",
    "tick_size": 0.5,
    "native_id": "BTC",
    "leverage": 5,
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

- **`native_id`** is HelloTrade's symbol for the instrument (`BTC` for
  `HELLOTRADE.BTCUSDCP`), the same native ID the recorder's recorded
  instruments entry lists.
- **`leverage`** is required; see [Position and Margin](#position-and-margin).
- **`tick_size`** must land on the instrument's price grid; see
  [Orders](#orders).
- **Optional**: `network` (`mainnet`, the default, or `testnet`, HelloTrade's
  staging), `maker_fee_bps` (0), `taker_fee_bps` (2), and
  `shutdown_grace_secs` (10). Unknown fields are rejected.
- **Secrets**: the strategy key (`STRATEGY_PRIVATE_KEY`, or the variable
  the venue's `private_key_env` names) signs orders, and its wallet is the
  account traded. The key may not be shared with another venue.

Funding and account:

- **Cross margin**: fund the wallet in HelloTrade first; the venue does not
  deposit.
- **App access**: the wallet needs an applied invite code, or authentication
  fails with error 4015.
- **Region**: HelloTrade refuses trading connections from some regions
  (`region_restricted`); run from a host it allows.

## Implementation Notes

- **Code**: `crates/venues/src/hellotrade/`: `live.rs` (the session) and
  `live/recovery.rs`, `orders.rs` (how requests and execution reports map to
  order events) with `orders/cancel.rs` and `orders/settle.rs`,
  `instrument.rs` (the startup instrument read), `signing.rs`, and
  `market.rs` (the market definition and naming rule shared with the
  recorder).
- **Endpoints** (`HelloTradeNetwork` in `mod.rs`): trading
  `wss://api.app.hello.trade/ws`, REST `https://api.app.hello.trade/api`;
  testnet (staging) uses `api.staging.hello.trade`.
- **Signing**: EIP-712 over the vault's `HelloVault` domain, version `1`:
  chain 143 and vault `0xe52B14240514E7A05DddA336cFF0D99ce8bB7230` on
  mainnet, chain 10143 and `0xfA6fcb77ACA7F941861F8Ee0Fb40662A5B28B77b` on
  testnet.
- **Instrument parameters** (numeric ID, price and quantity precision,
  minimum size, quantity increment) are read from the public `instruments`
  channel at startup.
- **Capabilities** (`algo_mm_core::venue_capabilities`, `HELLOTRADE`): client
  order IDs, no modify, `fills_report_fees: false`, and `cancel_all: true`.
  The `cancelAll` is signed with `targetScope` `Instrument`, and the adapter
  marks every order it covers as cancel-requested (`cancel_all_of`), so each
  `Cancelled` report ends it as `CancelAccepted` rather than an unrequested
  expiry.
- **Tests**: `crates/venues/src/hellotrade/tests.rs`. Live-gated (`#[ignore]`)
  tests run against a real deployment:
  `live_deployment_accepts_our_authentication_signature`,
  `live_deployment_takes_our_signed_orders_and_cancels`,
  `live_deployment_round_trips_an_order_through_the_venue`,
  `live_deployment_rejects_a_crossing_post_only_order`, and
  `live_deployment_reports_each_order_a_cancel_all_removes`, which pins that
  each order a `cancelAll` removes gets its own `Cancelled` report on
  mainnet.
- **Checked live**: real orders have been sent through this adapter. This
  page does not keep a dated list of which behaviours were confirmed live
  (fills, rejects, rate-limit codes, shutdown cancels); treat the live tests
  above as the record, and that record may be out of date.
