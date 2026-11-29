# Crystal Live

- **Crystal is an on-chain spot venue,** and no funded order has been placed
  through the adapter yet.
- **`deposited_balances` is required** and decides how the account is funded:
  `true` settles from Crystal deposited balances, `false` from the wallet
  through a router approval.
- **Every `Quoter` must set `post_only: true`,** and prices have at most five
  significant figures; validation refuses a Crystal strategy without
  post-only.
- **Startup refuses an account with pending transactions or a cloid order in
  another market,** and cancels the account's cloid orders in this one.
- **The wallet must be used only by the strategy.** A manual transaction
  moves the account nonce and stops the run, and once unhealthy the venue
  refuses even shutdown cancels, so orders can be left resting until the next
  start.

Venue-neutral steps: [Running Live Strategies](../live-strategies.md).
Comparison with other venues: [Live Venues](README.md).

## Contents

- [Config](#config)
- [Startup Checks](#startup-checks)
- [Orders](#orders)
- [Modify](#modify)
- [Fills](#fills)
- [Failures](#failures)

## Config

```json
{
  "strategy_id": "Strategy:crystal_monusdc",
  "venue": {
    "type": "Crystal",
    "instrument": "CRYSTAL.MONUSDC",
    "tick_size": 0.000001,
    "market_address": "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc",
    "deposited_balances": true,
    "target_base_quantity": 2000,
    "max_order_quantity": 500,
    "max_order_quote_notional": 20
  }
}
```

- **`deposited_balances`** is required: `true` settles from Crystal deposited
  balances, `false` from the wallet through a router approval. They need
  different funding, so neither is a default.
- **`target_base_quantity`**: required; see
  [Position At Startup](../live-strategies.md#position-at-startup).
- **Optional**: `router_address` (default: Crystal's mainnet router),
  `pending_timeout_secs` (30; must exceed 22, the longest a send can run),
  and `shutdown_grace_secs` (30).
- **Unknown fields are rejected**, including `confirmations` and
  `gas_limit_cap`, which older configs set: Crystal no longer waits for
  confirmations or estimates gas.
- **Market parameters** (scale factor, tick, minimum size, token decimals) are
  read from the router at startup.
- **`tick_size`** is the price step the strategy rounds to; startup rejects
  one off the market's price grid.
- **Prices have at most five significant figures.** At MON/USDC near 0.03,
  use a tick of `0.000001`; raise it tenfold if the price passes 0.1. A price
  the chain would reject comes back as an order rejection.
- **Every `Quoter` must set `post_only: true`**; validation refuses a Crystal
  strategy that does not.

## Startup Checks

- Reads the market parameters.
- Refuses an account with pending transactions.
- Cancels the account's cloid orders in the market. The router lists cloid
  orders across markets, so one in another market stops startup instead.

## Orders

- **One thread per transaction**: each is sent through one
  `eth_sendRawTransactionSync` call, as on Kuru (see
  [Sending](../../architecture/prod-strategy-architecture.md#sending) and
  [Nonces](../../architecture/prod-strategy-architecture.md#nonces)). So
  `rpc_submit_start_ts` and `rpc_submit_done_ts` in `actions.csv` are the
  call's start and receipt times.
- **No gas estimate**: a call that would revert, such as a post-only order
  that would cross, reverts on chain and comes back as a rejection.
- **Refused before sending** (off tick, below minimum size): also a rejection,
  not a fatal error, since nothing was sent. Both kinds count toward the
  [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects).
- **Cancel before the ack**: the cloid is chosen at submit, so a cancel can be
  sent while the submit is still pending.
  - The account's later nonce lands it after the submit.
  - If the submit reverts, the cancel finds nothing under the cloid
    (`cancelOrder` then succeeds with no event), and only the rejection is
    reported.
  - The cloid stays reserved until the cancel's receipt.

## Modify

One `replaceOrder` cancels the old order and rests the new one under the same
cloid.

- **Both are reported once the replace's block executes.** Until then the old
  order cannot be canceled or modified.
- **The new order can be canceled by the cloid.** If the replace reverts, that
  cancel removes the old order instead, which is reported expired.
- **The old order owns the cloid until then**: a fill before is the old
  order's, after is the new order's.
- **A replace that reverts or changes nothing** rejects the new order and
  leaves the old one resting, for the Quoter to keep or reprice.

## Fills

Fills come from the venue's own log polling, filtered to this account. The
strategy process does not derive fills from live stream trades as on Kuru, which would
count each fill twice.

- **Chain order**: polling loads blocks in order and never past one a send
  still in flight could land in, so own receipts and other users' fills apply
  in chain order.
- **Cadence**: it polls when a send returns, otherwise every 250 ms.
- **Reads off the worker**: polling's reads run on their own thread, so an
  order request goes out between any two of them instead of waiting for the
  whole poll.
- **Missing blocks**: a node answers an empty log list for a block it does not
  have yet. So an empty answer for the newest block waits for the next block,
  and a block missing this account's own logs is read again.
- **No confirmations**: orders are reported as soon as their block executes.

## Failures

- **The account nonce moving under the venue stops it**, so a manual
  transaction from the same wallet ends the run.
- **Any send error the node returns**, including a nonce error, stops the
  strategy.
- **A reorg after reporting is not undone**: polling detects it and fails.
- **A failed poll is retried**; 20 consecutive failures stop the order-entry worker with an execution error.
- **Once unhealthy, the venue refuses every request**, including shutdown
  cancels, so a fatal error can leave orders resting. The next start cancels
  them; check the account if the strategy stays down.
