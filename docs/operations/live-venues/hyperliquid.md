# Hyperliquid Live

- **Hyperliquid order entry trades one main-dex perp, cross margin.** Orders
  are L1 actions signed with the strategy key and sent as `post`s on
  Hyperliquid's websocket, with no gas. No funded order has been placed
  through the adapter yet; signatures are checked against the live testnet.
- **Sign with an API wallet, not the account's own key.** Approve a fresh API
  wallet for the account in Hyperliquid, put its key in `STRATEGY_PRIVATE_KEY`,
  and the account in `account_address`. Never approve an API wallet address
  again once it has been replaced: Hyperliquid may prune its nonce state, so
  actions it signed before could be replayed.
- **`leverage` is required.** Startup sets it on the coin and stops above
  the coin's `maxLeverage`.
- **Mind the address request budget.** Hyperliquid allows each account
  10,000 actions plus one per USDC it has traded, then one every 10 seconds.
  Every order and cancel counts, batched or not. Startup logs how much is
  spent. A quoter that requotes far more than it trades will run out.
- **No local pacing.** Requests over Hyperliquid's limits come back as
  rejections that count toward the reject policies. A `modify` Quoter spends
  one action per reprice where `cancel_and_submit` spends two.
- **A lost connection is recovered; anything that may leave the position
  wrong is fatal:** a fill the strategy did not place, a liquidation, or a
  position the fills do not explain after a reconnect. An order on another
  coin stops startup.

Venue-neutral steps: [Running Live Strategies](../live-strategies.md).
Comparison with other venues: [Live Venues](README.md).

## Contents

- [Config](#config)
- [Funding And Account](#funding-and-account)
- [Startup Checks](#startup-checks)
- [Orders](#orders)
- [Fills](#fills)
- [Nonces](#nonces)
- [Failures](#failures)

## Config

```json
{
  "strategy_id": "Strategy:hyperliquid_btc",
  "venue": {
    "type": "Hyperliquid",
    "instrument": "HYPERLIQUID.BTCUSDCP",
    "tick_size": 1,
    "native_id": "BTC",
    "leverage": 5,
    "account_address": "0x...",
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

- **`native_id`** is the perp's coin (`BTC` for `HYPERLIQUID.BTCUSDCP`), the
  same native ID the recorder's recorded instruments entry lists. Startup
  checks that Hyperliquid names the coin `instrument`. Spot pairs (`@107`)
  and builder-dex perps (`xyz:TSLA`) are refused.
- **`account_address`** is the account traded, when the key is an API wallet.
  Unset, the key's own address is the account. Startup claims both the key
  and the account, so no second strategy can share either.
- **`tick_size`** must fit Hyperliquid's price grid: at most `6 - szDecimals`
  decimals, and at most five significant figures unless the price is a whole
  number. So BTC (5 size decimals) quotes whole dollars, and a tick of 0.5
  fails near 60,000 (60,000.5 has six significant figures). Startup checks
  the multiples of the tick next to the current mid; a price that drifts off
  the grid later is rejected, never rounded.
- **`leverage`** is required: a whole number (5 for 5x), set as the coin's
  cross-margin leverage with a signed `updateLeverage` before the session
  opens.
- **Optional**: `network` (`mainnet`, the default, or `testnet`) and
  `shutdown_grace_secs` (10). Unknown fields are rejected.
- **Fees** come from each fill's `fee`, negative for a maker rebate, so
  there is no fee config: `maker_fee_bps` or `taker_fee_bps` is refused.
- **`post_only` Quoters** send `Alo` orders. One that would cross is
  rejected by Hyperliquid, which counts toward the
  [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects).

## Funding And Account

- **Cross margin**: fund the account's perp balance with USDC first; the
  venue does not deposit or transfer.
- **API wallet**: approve one per strategy from the account (Hyperliquid's
  API page), and keep its key only in the strategy's `--secrets-env` file.
  It can trade but not withdraw.
- **Subaccounts and vaults** are not supported: actions are signed for the
  account itself.

## Startup Checks

1. Reads the coin from `meta`, checks its instrument ID, leverage, and the
   tick against the mid.
2. Lists the account's orders with `openOrders`. An order on another coin
   stops startup.
3. Cancels the coin's orders by `oid` and reads the account again.
4. Sets leverage, reads the
   [account position](../live-strategies.md#position-at-startup), and logs
   the request budget used.
5. Opens the websocket and subscribes to the account's `orderUpdates` and
   `userFills`.

## Orders

- **Cloids**: each order carries a 128-bit client order ID the venue picks
  before sending it (the run's start time, then a counter), and cancels name
  it (`cancelByCloid`). So an order can be cancelled before Hyperliquid
  acknowledges it; the cancel waits for the acknowledgment, so it can never
  reach the exchange first.
- **Batching**: requests that queue together go out as one action per kind,
  one cancel action and one order action per time in force, each with one
  signature. The address budget still counts every order in it.
- **Modify**: a replace is one `batchModify` entry. It names the old order
  by cloid and gives the new order its own cloid, so the venue cancels the
  one and rests the other under a new `oid`: the order manager's parent and
  child. All of this was measured on testnet:
  - A modify can name the new order of a modify not yet answered; the venue
    applies it to whichever order holds that cloid when it arrives
    ([pipelined modifies](../../concepts/order-management.md#pipelined-modifies)).
  - Modifies sent together can land out of order. One that overtakes the
    modify it names finds no order (`Cannot modify canceled or filled
    order`) and rolls back, leaving that order to arrive and rest; it never
    leaves an older price resting in place of a newer one.
  - A post-only new order that would cross is refused after the venue has
    cancelled the old one (`Error placing new order during modify`): the new
    order is rejected and the old order's own update ends it as cancelled.
  - A modify of an order already gone places nothing.
- **An IOC that matches nothing expires.** Hyperliquid calls it a rejection,
  but it is not counted toward the submit-reject policy.
- **A price off the tick or an order under the minimum value fails fast.**
  Hyperliquid refuses an order worth less than 10 USDC, or priced off its
  tick, the same way every time, so these count as local checks: three in a
  row stop the strategy. The strategy sizes no reducing order under 10 USDC,
  so a position too small to close does not trip it.
- **Nothing paces requests locally.** Over Hyperliquid's limits comes back as
  a rejection. At most 64 posts wait for replies at once; more wait in the
  venue.

## Fills

- The placement reply or the first order update accepts an order.
- `userFills` reports fills, counted once each by trade ID. Fills name only
  the venue's `oid`, so one that arrives before its order's acknowledgment
  waits for it.
- An order update that ends an order says how much of it filled; the order
  ends only once its fills add up to that. A cancel the strategy did not ask
  for, such as self-trade prevention or margin, is reported as an expiry.

## Nonces

Two nonces must never repeat, and neither does:

- **The action nonce** (milliseconds), Hyperliquid's replay guard, comes
  from one counter per signer that only goes up, so every action takes a
  fresh one. The wallet lock keeps a second process off the same key.
- **The ECDSA nonce `k`** of each signature is derived from the key and the
  signed digest (RFC 6979), never drawn at random. Two signatures that shared
  `k` over different digests would give away the key. Our signatures match
  eth_account's byte for byte, and every signature is checked against the
  recent ones: one that reuses an earlier one's `r` over a different digest
  is never sent and stops the venue.

## Failures

- **A lost or silent connection is recovered.** The venue reconnects,
  cancels every open order by cloid, settles each from `orderStatus` and the
  fill history, and checks the account's position against the fills it
  counted. Submits meanwhile are rejected. Hyperliquid drops connections
  without notice, so this is routine.
- **Fatal**, since the position may no longer match the venue: a fill the
  strategy did not place, a liquidation of the account (a fill against
  another user's liquidation is an ordinary fill), an order update or fill the order
  state cannot explain, a recovery that cannot settle an acknowledged order,
  or a position the fills do not add up to.
- **On a fatal**, the venue cancels its orders by cloid over the socket, if
  it still has one, then cancels whatever still rests on the coin over REST,
  and refuses further requests. The REST sweep catches an order whose
  placement landed after the cancel.
- **Dropping the venue with orders still open** cancels them the same way.
