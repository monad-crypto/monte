# HelloTrade Live

- **HelloTrade is a cross-margin perpetuals venue.** Orders are signed with
  the strategy key (EIP-712) and sent over its trading websocket, with no gas.
  No funded order has been placed through the adapter yet.
- **Fund the wallet in HelloTrade and apply an invite code first,** or
  authentication fails with 4015; the venue never deposits. Some regions are
  refused (`region_restricted`).
- **`leverage` is required and sets the margin each order reserves.** Startup
  sets it on the instrument and stops above its `maxLeverage`; past free
  collateral divided by it, orders reject with `4100 Insufficient margin`.
- **No modify and no local pacing.** Startup rejects a `modify` Quoter, and
  requests over HelloTrade's rate limits come back as rejections that count
  toward the reject policies.
- **Anything that may leave the position wrong is fatal:** a fill the
  strategy did not place, a liquidation, or a lost connection cancels every
  order on the instrument and stops the venue, with no reconnect. An order on
  another instrument stops startup.

Venue-neutral steps: [Running Live Strategies](../live-strategies.md).
Comparison with other venues: [Live Venues](README.md).

## Contents

- [Config](#config)
- [Funding And Account](#funding-and-account)
- [Startup Checks](#startup-checks)
- [Orders](#orders)
- [Fills](#fills)
- [Failures](#failures)

## Config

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
- **`leverage`** is required: a whole number (5 for 5x).
  - Startup sets it as the instrument's cross-margin leverage with a signed
    REST `update_leverage`, before opening the session.
  - It sets the margin each order reserves, so free collateral divided by it
    caps what the strategy can hold and quote. Past that, orders are rejected
    with `4100 Insufficient margin`.
  - On cross margin it does not move the liquidation price.
  - Above the instrument's `maxLeverage` stops startup.
  - When the account holds a position, startup waits until the account
    summary shows the new leverage.
- **Instrument parameters** (numeric ID, price and quantity precision, minimum
  size, quantity increment) are read from the public `instruments` channel at
  startup. `tick_size` must land on that price grid. A price or size with more
  decimals than allowed, or off the increment, is rejected, never rounded.
- **Optional**: `network` (`mainnet`, the default, or `testnet`, HelloTrade's
  staging), `maker_fee_bps` (0), `taker_fee_bps` (2), and
  `shutdown_grace_secs` (10). Unknown fields are rejected.
- **Fees** are in bps of notional. Execution reports carry no fee, so each
  fill's `fee_quote` is computed from them. The defaults are tier 0
  (`default_fee_bps` in `crates/venues/src/fees.rs`), charged at execution;
  higher tiers are rebated the next day and do not show in post-trade. The
  old `maker_fee_rate` and `taker_fee_rate`, fractions of notional, are
  refused: rename them and multiply by 10,000.
- **`post_only` Quoters** send HelloTrade post-only orders. One that would
  cross is canceled by HelloTrade and reported as a rejection, which counts
  toward the
  [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects).

## Funding And Account

- **Cross margin**: fund the wallet in HelloTrade first; the venue does not
  deposit.
- **App access**: the wallet needs an applied invite code, or authentication
  fails with error 4015.
- **Region**: HelloTrade refuses trading connections from some regions
  (`region_restricted`); run from a host it allows.

## Startup Checks

1. Lists the account's orders on the instrument with the REST `open_orders`.
   An order on another instrument stops startup.
2. Sends one signed `cancelAll` for the instrument over a session of its own,
   and reads the account again.
3. Reads the instrument and sets leverage.
4. Reads the [account position](../live-strategies.md#position-at-startup).
5. Opens the authenticated session the strategy trades on.

## Orders

- **Trader order IDs**: each order carries an ID the strategy chooses
  (centiseconds since 2026, so a restart never reuses one), and cancels name
  it. So an order can be canceled before HelloTrade acknowledges it.
- **No modify**: startup rejects a Quoter in `modify` mode. HelloTrade's
  `replaceOrder` keeps the old order's IDs, which the order manager's separate
  old and new orders cannot follow.
- **Nothing paces requests locally.** HelloTrade allows 20 requests per
  rolling second and 3,000 signed requests per rolling 5 minutes per wallet
  (cancels get twice that).
  - Over either limit comes back as a rejection (error 4029 or 4035).
  - A rejected submit counts toward the submit-reject policy, a rejected
    cancel toward the cancel-reject policy.

## Fills

Execution reports drive order state:

- An `Add` or first fill accepts the order.
- `Executed` reports fills.
- `Cancelled` ends it. A cancel the strategy did not ask for, such as
  self-trade prevention, is reported as an expiry.

## Failures

- **Fatal**, since the position may no longer match the venue: a fill the
  strategy did not place, a busted fill, a liquidation, an error that names no
  order, or a lost or silent connection.
- **On a fatal**, the venue cancels every order on the instrument (over a new
  session if the connection is gone), then refuses further requests.
- **No reconnect**: execution reports missed while disconnected would leave
  the position wrong.
- **Dropping the venue with orders still open** also cancels them all.
