# Hyperliquid Order Entry

- **Hyperliquid order entry trades one main-dex perp, cross margin.** Orders
  are L1 actions signed with the strategy key and sent as `post`s on
  Hyperliquid's websocket, with no gas. Spot pairs and builder-dex perps,
  which the recorder does record, cannot be traded.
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
  `rate_limited` rejections, which back the strategy off the venue: submits
  muted, or cancels delayed, for growing waits, then `Stopped` mode; see
  [Rate Limits](../../architecture/prod-strategy-architecture.md#rate-limits).
  That covers the address budget ("Too many cumulative requests sent") and
  the congestion limit: while Hyperliquid's L1 is congested, an account may
  use only its previous day's maker share of block space ("L1 is congested.
  Rate limited based on master account maker share."), which a burst of
  reprices in a fast market can hit. A `modify` Quoter spends one action per
  reprice where `cancel_and_submit` spends two.
- **Orders under 10 USDC, or off the tick, fail fast** and count as local
  checks: three in a row stop the strategy.
- **A lost connection is recovered; anything that may leave the position
  wrong is fatal:** a fill the strategy did not place, a liquidation, or a
  position the fills do not explain after a reconnect. An order on another
  coin stops startup.

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md).
Comparison with other venues: [Order Entry](README.md).
Market data: [Hyperliquid Market Data](../market-data/hyperliquid.md).

## Contents

- [Orders](#orders)
- [Fills and Fees](#fills-and-fees)
- [Position and Margin](#position-and-margin)
- [Startup and Shutdown](#startup-and-shutdown)
- [Failures and Recovery](#failures-and-recovery)
- [Timestamps](#timestamps)
- [Configuration](#configuration)
- [Implementation Notes](#implementation-notes)
  - [Nonces](#nonces)

## Orders

- **Cloids**: each order carries a 128-bit client order ID the venue picks
  before sending it (the run's start time, then a counter), and cancels name
  it (`cancelByCloid`). So a cancel goes out at once, without waiting for
  Hyperliquid to acknowledge the order: one round trip instead of two. It
  never goes out before its order's placement (a cancel requested before the
  placement is sent follows it in the same flush). On testnet, 80 of 80
  cancels sent right behind their order landed after it. In case one lands
  first, a cancel sent before the acknowledgment and refused as never
  placed, while the order has not ended, is sent once more, at the
  acknowledgment if there is none yet.
- **Batching**: requests that queue together go out as one action per kind,
  one cancel action and one order action per time in force, each with one
  signature. The address budget still counts every order in it.
- **`post_only` Quoters** send `Alo` orders. One that would cross is
  rejected by Hyperliquid, which counts toward the
  [submit-reject policy](../../architecture/prod-strategy-architecture.md#submit-rejects).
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
- **Tick**: at most `6 - szDecimals` decimals, and at most five significant
  figures unless the price is a whole number. So BTC (5 size decimals)
  quotes whole dollars, and a tick of 0.5 fails near 60,000 (60,000.5 has
  six significant figures). A price that drifts off the grid is rejected,
  never rounded.
- **A price off the tick or an order under the minimum value fails fast.**
  Hyperliquid refuses an order worth less than 10 USDC, or priced off its
  tick, the same way every time, so these count as local checks: three in a
  row stop the strategy. The strategy sizes no reducing order under 10 USDC,
  so a position too small to close does not trip it, and sizes reducing
  orders in whole lots of `10^-szDecimals`, read at startup. Strategy
  simulation applies the same minimum and lots.
- **Send times**: each action record carries when its post was written to
  the socket (`send_start_ts`, `send_done_ts`; see
  [Latency Timestamps](../../core-workflow/post-trade-analysis.md#latency-timestamps)).
  The post's reply is the venue's answer, `answer_observed_ts`. Which
  responses carry Hyperliquid's own time: [Timestamps](#timestamps).
- **Nothing paces requests locally.** Over Hyperliquid's limits comes back as
  a rejection. At most 64 posts wait for replies at once; more wait in the
  venue.

## Fills and Fees

- **Acceptance**: the placement reply or the first order update accepts an
  order.
- **Fills** come from `userFills`, counted once each by trade ID. Fills name
  only the venue's `oid`, so one that arrives before its order's
  acknowledgment waits for it.
- **Order end**: an order update that ends an order says how much of it
  filled; the order ends only once its fills add up to that. A cancel the
  strategy did not ask for, such as self-trade prevention or margin, is
  reported as an expiry.
- **Fees** come from each fill's `fee`, negative for a maker rebate, so
  there is no fee config: `maker_fee_bps` or `taker_fee_bps` is refused.

## Position and Margin

- **Cross margin.** `leverage` is a whole number (5 for 5x), set as the
  coin's cross-margin leverage with a signed `updateLeverage` before the
  session opens. Above the coin's `maxLeverage` stops startup.
- **Starting position** is read from the account; see
  [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Fatal**: a fill the strategy did not place, a liquidation of the account
  (a fill against another user's liquidation is an ordinary fill), or a
  position the fills do not add up to after a reconnect; see
  [Failures and Recovery](#failures-and-recovery).

## Startup and Shutdown

Startup, before any order:

1. Reads the coin from `meta`, checks its instrument ID, leverage, and the
   tick against the mid (the multiples of the tick next to the current mid
   must fit the price grid).
2. Lists the account's orders with `openOrders`. An order on another coin
   stops startup.
3. Cancels the coin's orders by `oid` and reads the account again.
4. Sets leverage, reads the
   [account position](../../operations/live-strategies.md#position-at-startup),
   and logs the request budget used.
5. Opens the websocket and subscribes to the account's `orderUpdates` and
   `userFills`.

Shutdown:

- **No cancel-all.** Hyperliquid's `cancel` and `cancelByCloid` name each
  order, and `scheduleCancel` is a dead man's switch, not an immediate
  cancel, so a shutdown cancels order by order, by cloid.
- **`shutdown_grace_secs`** (default 10) bounds the wait.
- **Dropping the venue with orders still open** cancels them as a fatal does
  (below).

## Failures and Recovery

- **A lost or silent connection is recovered.** The venue reconnects,
  cancels every open order by cloid, settles each from `orderStatus` and the
  fill history, and checks the account's position against the fills it
  counted. Submits meanwhile are rejected. Hyperliquid drops connections
  without notice, so this is routine.
- **Fatal**, since the position may no longer match the venue: a fill the
  strategy did not place, a liquidation of the account (a fill against
  another user's liquidation is an ordinary fill), an order update or fill
  the order state cannot explain, a recovery that cannot settle an
  acknowledged order, or a position the fills do not add up to.
- **On a fatal**, the venue cancels its orders by cloid over the socket, if
  it still has one, then cancels whatever still rests on the coin over REST,
  and refuses further requests. The REST sweep catches an order whose
  placement landed after the cancel.
- **Dropping the venue with orders still open** cancels them the same way.
- **Rate limits**: no local pacing; a request over the address budget or
  the congestion limit is a `rate_limited` rejection that backs the strategy
  off the venue, as in the introduction. Hyperliquid has no code for them,
  so the adapter matches their text (`is_rate_limited`); any other refusal
  is a `venue_error`, counted toward the reject policies.
- **A signature that would reuse an earlier one's `r`** is never sent and
  stops the venue; see [Nonces](#nonces).

## Timestamps

- **A response's `venue_ts` is Hyperliquid's own time,** in whole
  milliseconds: a fill's `time`, and the `statusTimestamp` of the order
  update that accepted, ended, or rejected the order. A reply to a post
  carries no time, so a rejection or cancel rejection in one has none.
- **The post's reply accepts the order at once, on our clock;** its venue
  time comes with the order's `open` update, and its `accepted` record is
  written once it does. An update that has not come within 200 ms of the
  reply, or comes after a fill or the order's end, leaves the record with no
  `venue_ts`.
- **That time is on the clock Hyperliquid stamps its market data with,** so
  `venue_ts` minus the action's `send_start_ts` is the trip to the venue,
  given a host clock in sync.
- **Plain cancels reach the venue later than modifies;** the cause is not
  yet known.

## Configuration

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
- **`tick_size`** must fit Hyperliquid's price grid; see [Orders](#orders).
- **`leverage`** is required; see [Position and Margin](#position-and-margin).
- **Optional**: `network` (`mainnet`, the default, or `testnet`) and
  `shutdown_grace_secs` (10). Unknown fields are rejected.
- **No fee keys**: `maker_fee_bps` and `taker_fee_bps` are refused; fills
  report their fee.

Funding and account:

- **Cross margin**: fund the account's perp balance with USDC first; the
  venue does not deposit or transfer.
- **API wallet**: approve one per strategy from the account (Hyperliquid's
  API page), and keep its key only in the strategy's `--secrets-env` file.
  It can trade but not withdraw.
- **Subaccounts and vaults** are not supported: actions are signed for the
  account itself.

## Implementation Notes

- **Code**: `crates/venues/src/hyperliquid/`: `live.rs` and
  `live/recovery.rs` (session and reconnect), `orders.rs` with
  `orders/modify.rs`, `orders/replies.rs`, and `orders/settle.rs`,
  `signing.rs`, `wire.rs`, `units.rs`, and `mod.rs` (the naming rule shared
  with the recorder). Tests are in `order_entry_tests.rs`.
- **Capabilities** (`algo_mm_core::venue_capabilities`, `HYPERLIQUID`):
  client order IDs, modify supported with `ModifyPipelining::Unordered`,
  `rejected_modify_keeps_parent: false` (a post-only replacement that would
  cross cancels the old order and rests nothing), fills report fees, and no
  cancel-all.
- **Testnet-gated tests** (`#[ignore]`):
  `hyperliquid_testnet_takes_our_signed_orders_and_cancels`,
  `hyperliquid_testnet_takes_our_modifies`, and
  `hyperliquid_testnet_recovers_our_signer_from_our_signature`. Signatures
  are checked against the live testnet; the modify behaviour under
  [Orders](#orders) and the 80-of-80 cancel ordering were measured there.
- **Checked live**: real orders have been sent through this adapter. The
  page keeps no dated list of what has been confirmed on mainnet, so treat
  the testnet tests above as the record; it may be out of date.

### Nonces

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
