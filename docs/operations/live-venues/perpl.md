# Perpl Live

- **Perpl is an on-chain perpetuals venue,** on the same on-chain transport
  and worker as [Crystal](crystal.md). Every order opens or adds to a position
  on its side; there are no reduce-only orders.
- **`leverage` is required, with no default,** because the exchange reads zero
  as its own maximum. Every order is placed at it.
- **A new market needs a commit:** order entry looks the instrument up in
  `crates/market_data/config/perpl-market-ids.json`, and startup refuses one
  that is not there.
- **The wallet needs a Perpl account with collateral deposited,** used only
  by this strategy; the venue neither creates one nor deposits. Every
  `Quoter` must set `post_only: true`.
- **Startup cancels the account's orders on the perpetual,** and refuses a
  paused market, a missing or frozen account, pending transactions, or an
  order on another perpetual. A manual transaction from the wallet stops the
  run.

Venue-neutral steps: [Running Live Strategies](../live-strategies.md).
Comparison with other venues: [Live Venues](README.md).

## Contents

- [Config](#config)
- [Funding And Account](#funding-and-account)
- [Startup Checks](#startup-checks)
- [Orders](#orders)
- [Fills](#fills)
- [Failures](#failures)
- [Tests](#tests)

## Config

```json
{
  "strategy_id": "Strategy:perpl_mon",
  "venue": {
    "type": "Perpl",
    "instrument": "PERPL.MONAUSDP",
    "tick_size": 0.000001,
    "leverage": 5,
    "max_order_quantity": 10000,
    "max_order_quote_notional": 200
  },
  "post_trade": {"jsonl_path": "/data/post_trade/perpl_mon/events.jsonl"}
}
```

- **`leverage`** is required: every order is placed at it, and it sets the
  collateral each order locks.
  - It must be a whole number of hundredths (5, 2.5).
  - There is no default, because the exchange reads zero as its own maximum.
  - Leverage above the market's cap comes back as an order rejection.
- **The market ID (`perpId`) is not configured.** Order entry looks the
  instrument up in `crates/market_data/config/perpl-market-ids.json`; trading
  a new Perpl market means adding it there.
  - The chain cannot supply it: Perpl's contracts list no markets, and a
    relisted asset (`SOL_v2`) carries the same name as its older listing.
  - Startup refuses an instrument not in that file, or one whose symbol on
    chain, version dropped, does not begin the instrument's (`MON` for
    `PERPL.MONAUSDP`).
- **Price, size, and collateral decimals** are read from the exchange at
  startup. `tick_size` must land on the price grid. A price or size with more
  decimals than the market allows is rejected, never rounded.
- **Optional**: `exchange_address` (default: Perpl's mainnet exchange),
  `pending_timeout_secs` (30; must exceed 22), and `shutdown_grace_secs` (30).
  Unknown fields are rejected.
- **Every `Quoter` must set `post_only: true`**; validation refuses a Perpl
  strategy that does not. IOCs take liquidity.

## Funding And Account

- The wallet needs a Perpl account with collateral deposited; the venue
  neither creates one nor deposits.
- Use a wallet that trades only this strategy.

## Startup Checks

- **Refuses** a paused market, or an account that does not exist, is frozen,
  or has pending transactions.
- **Cancels the account's orders on the perpetual**, found through its order
  locks.
  - A lock's ID is `perp_id << 16 | order_id`, which the exchange does not
    document, so each order is read back with `getOrder` and must be the
    account's before it is canceled.
  - An order on another perpetual, or collateral still locked after the
    cancels, stops startup.
- **Reads the [account position](../live-strategies.md#position-at-startup).**

## Orders

Sending, polling in chain order, the 250 ms poll, retries, and reorg handling
work as on [Crystal](crystal.md).

- **No reduce-only orders, no expiry.** Every order opens or adds to a
  position on its side, which also reduces or flips one on the other side.
- **One order per transaction**: each request is one `execOrders` transaction,
  sent with `revertOnFail` false.
  - A request the exchange refuses does not revert but logs why, for example
    `OrderPostFailed` for a post-only order that would cross. That reason comes
    back in the rejection.
  - A reverted transaction, such as out of gas, is also a rejection.
  - Both count toward the
    [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects).
- **Modify**: one `Change` request moves the resting order to the new price
  and size under the same exchange order ID.
  - Both orders are reported once the change's block executes; until then
    neither can be canceled or modified.
  - A fill before execution is the old order's, after it the new order's.
  - A change that would cross fails, leaves the old order resting, and comes
    back as a rejected new order.
- **Gas limits** come from mainnet simulation; an IOC's 1,500,000 matches at
  most 8 makers.

## Fills

Perpl's events index no field, so polling reads every maker fill and order
removal on the exchange and keeps this account's.

- **Maker fills** carry their fee.
- **An IOC** is accepted when its transaction executes and reports one fill
  per maker taken, with the taker fee split between them by size. Whatever it
  did not fill expires.
- **An order the exchange removes without a request** (a clearing, a failed
  maker settlement, or an admin or liquidator cancel) is reported as expired,
  after any fill the same transaction logs for it.

## Failures

- **The account nonce moving under the venue stops it.**
- **Reused order numbers.** The exchange numbers resting orders itself and
  reuses a number once its order leaves the book, so the venue finds an order
  by number only while it rests.
  - A cancel that lands after the order filled, on a later order of this
    account that took its number, cancels that one instead, reported as its
    expiry.
  - A change that lands that way would move the later order, which the venue
    cannot report, so it stops the strategy.
- **Once unhealthy, the venue refuses every request**, including shutdown
  cancels, so a fatal error can leave orders resting. The next start cancels
  them; check the account if the strategy stays down.

## Tests

Two ignored test sets check the venue against mainnet:

- **`crates/venues/src/perpl/simulate_tests.rs`** runs its calls in simulation
  (`eth_simulateV1`) and needs no key.
- **`crates/venues/src/perpl/live_tests.rs`** trades for real on the funded
  account in `PERPL_TEST_KEY`. It places, changes, and cancels a post-only MON
  order far from the market, and buys and sells 100 MON with IOCs. On mainnet
  each step was reported within about a second, and the IOC round trip's
  reported fees and prices matched the account's change in collateral exactly.
