# Travix Order Entry

- **Travix order entry trades one perpetual market.** Authentication uses the
  strategy's EVM wallet private key (`private_key_env`) via EIP-191
  `personal_sign` (`POST /api/v1/auth/nonce` + `POST /api/v1/auth/connect`) to
  obtain a Bearer JWT. Orders and cancels go over REST (`/api/v1/order`,
  `DELETE /api/v1/order/{id}`), while order updates, position updates, and
  liquidations stream over the authenticated WebSocket (`v1_orders`,
  `v1_positions`).
- **One wallet, one strategy.** Travix's wallet lock claims the strategy's
  derived EVM wallet address so two processes cannot share the same account.
  Open orders on another contract pair stop startup.
- **No modify.** `price_change_mode: modify` is refused at startup; Quoters
  reprice with cancel + new order.
- **No venue-routed client order IDs for cancels.** Cancels address orders by
  venue-assigned `order_id` (`client_order_ids: false`). `OrderManager` waits
  for `Accepted` (carrying `venue_order_id`) before issuing a cancel.
- **Unconfirmed default fees.** Travix has not published a public fee schedule,
  so `default_fee_bps` in `crates/venues/src/fees.rs` is `None`. Live fills
  read exact `actual_fee`, `actual_rebate`, and `fee_balance_delta` from
  `GET /api/v1/order/trades`; simulations must set explicit `fees_bps`.
- **A lost connection is recovered; anything that may leave the position wrong
  is fatal:** a fill the strategy did not place, a `position_liquidated` event
  on `v1_positions`, or a position the fills do not explain after a reconnect.

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md).
Comparison with other venues: [Order Entry](README.md#comparison).
Market data: [Travix Market Data](../market-data/travix.md).

## Contents

- [Orders](#orders)
- [Fills and Fees](#fills-and-fees)
- [Position and Margin](#position-and-margin)
- [Startup and Shutdown](#startup-and-shutdown)
- [Failures and Recovery](#failures-and-recovery)
- [Configuration](#configuration)
- [Implementation Notes](#implementation-notes)

## Orders

- **Submission**: `POST /api/v1/order` with `pair_name`, `side` (`1` buy, `2`
  sell), `is_market: false`, decimal `price` and `quantity`, `lever`,
  `margin_type` (`1` isolated, `2` cross), `time_in_force` (`1` GTC, `2` IOC,
  `4` Post-Only), `idempotency_key`, and `client_order_id`.
- **Cancellation**: `DELETE /api/v1/order/{order_id}?contract_pair_id={pair_id}`.
  Because `client_order_ids: false`, `OrderManager` holds cancels until the
  submit acknowledgement supplies `venue_order_id`; a direct cancel for an
  unacknowledged order is rejected locally with `RejectReason::InvalidOrder`.
- **No modify.** `price_change_mode: modify` is rejected at startup.
- **`post_only` Quoters** send `time_in_force: 4`. Resting orders need not be
  post-only.
- **Tick and size checks**: `tick_size` must be an integer multiple of the
  market's `price_tick`. Prices off the tick (`InvalidPrice`), quantities off
  `quantity_step` or outside `[min_quantity, max_quantity]` (`InvalidSize`),
  and orders below `min_notional` (`BelowMinimumValue`) fail fast locally
  before any HTTP request is sent.
- **Send times**: every submitted or cancelled request records `send_start_ts`
  and `send_done_ts` around the REST call (or marks `sent: false` on local
  rejection) so post-trade latency accounting is complete.
- **Reject classification**: HTTP 429 or rate-limit messages map to
  `RejectReason::RateLimited`; post-only crosses map to `PostOnlyWouldCross`;
  already-filled / not-live cancels map to `OrderAlreadyFilled` /
  `OrderNotLive`; price/size/notional rejections map to `InvalidPrice`,
  `InvalidSize`, and `BelowMinimumValue`; insufficient margin and other venue
  rejections map to `VenueError`.

## Fills and Fees

- **Acceptance**: the `POST /api/v1/order` acknowledgement (or an earlier
  `v1_orders` WebSocket update) accepts the order.
- **Fills and exact fees**: `v1_orders` updates signal partial or full fills
  and trigger a `GET /api/v1/order/trades` reconciliation query so each fill
  emits with its venue `trade_id`, execution price/quantity, venue
  timestamp, and exact net fee (`actual_fee - actual_rebate`, or
  `fee_balance_delta`).
- **Order end**: terminal `v1_orders` statuses (`filled`, `cancelled`,
  `expired`, `rejected`) close the tracked order once fills are reconciled.
  Unsolicited venue cancellations are reported as expiries.

## Position and Margin

- **Margin mode and leverage**: configured via `margin_type` (`2` cross,
  default, or `1` isolated) and `leverage` (optional; defaults to the
  contract's `default_leverage`, validated against `max_leverage`).
- **Starting position** is read from `GET /api/v1/position` at startup (long
  positive, short negative); see
  [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Wallet telemetry**: reads account collateral (`GET /api/v1/account/balance`)
  and the market's open position (`GET /api/v1/position`).
- **Fatal**: a fill on an unknown order, a `position_liquidated` event on
  `v1_positions`, or a post-reconnect position mismatch against expected fills.

## Startup and Shutdown

Startup, before any order:

1. Resolves the contract pair via `GET /api/v1/contract/pairs` and
   `GET /api/v1/contract/pairs/{id}`, checking `instrument`, `tick_size`, and
   `leverage <= max_leverage`.
2. Authenticates the strategy's EVM wallet via `POST /api/v1/auth/nonce` +
   EIP-191 `personal_sign` + `POST /api/v1/auth/connect`.
3. Queries `GET /api/v1/order` (open orders): refuses to start if any open
   order belongs to another contract pair, and cancels all resting orders on
   the configured market.
4. Snapshots existing trade IDs (`GET /api/v1/order/trades`) and starting
   position (`GET /api/v1/position`), then connects and authenticates the
   private WebSocket (`{"type":"auth","token":"<jwt>"}`).

Shutdown:

- Cancels all active orders by `order_id` over REST, then performs a final
  `GET /api/v1/order` sweep on the configured market.
- On a fatal error, performs the same REST cancel sweep before exiting so
  resting orders are not left behind.

## Failures and Recovery

- **WebSocket disconnect or auth expiry**: the worker re-authenticates via
  wallet login, reconnects the private WebSocket, fetches `GET /api/v1/order`,
  `GET /api/v1/order/trades`, and `GET /api/v1/position`, reconciles any fills
  or order closures that occurred during the outage, and verifies the venue
  position matches expected fills. Any unexplained position drift is fatal.
- **Resting orders on another market**: fatal at startup.
- **Liquidation**: `position_liquidated` on `v1_positions` is immediately
  fatal.

## Configuration

```json
{
  "venue": {
    "type": "Travix",
    "network": "mainnet",
    "pair_name": "MON-USDC",
    "instrument": "TRAVIX.MONUSDCP",
    "tick_size": 0.00001,
    "private_key_env": "TRAVIX_PRIVATE_KEY",
    "leverage": 5,
    "margin_type": 2,
    "shutdown_grace_secs": 10
  }
}
```

- `network`: `"mainnet"` (default: `https://beta.perp.travix.finance`,
  `wss://beta.perp.travix.finance/ws`) or `"staging"`
  (`https://perp.travix.so`, `wss://perp.travix.so/ws`).
- `rest_url` / `websocket_url`: optional URL overrides.
- `pair_name`: Travix contract pair symbol (e.g. `"MON-USDC"`, `"BTC-USDC"`).
- `private_key_env`: environment variable holding the hex EVM private key
  (defaults to `STRATEGY_PRIVATE_KEY`).
- `leverage`: optional positive integer (`<= max_leverage`); defaults to the
  market's `default_leverage`.
- `margin_type`: `2` (cross, default) or `1` (isolated).
- `maker_fee_bps` / `taker_fee_bps`: refused (fees come from venue trade
  records).

## Implementation Notes

- Worker thread: `travix-oe` (`crates/venues/src/travix/live.rs`).
- EIP-191 login signing: `crates/venues/src/travix/signing.rs`.
- Order state machine and reconciliation: `crates/venues/src/travix/orders.rs`.
- REST client and reject classification: `crates/venues/src/travix/rest.rs`.
- Unit validation and formatting: `crates/venues/src/travix/units.rs`.
- Runtime wiring: `crates/runtime/src/travix.rs`.
- **Verification**: tested against an in-process fake Travix REST + private
  WebSocket server (`crates/venues/src/travix/order_entry_tests.rs`) covering
  startup cancels, foreign-market refusal, local/venue rejects, submit/fill/fee
  reconciliation, cancel, action timing, reconnect recovery, shutdown cancel,
  and fatal liquidation. Live funded-account order entry has not yet been run.
