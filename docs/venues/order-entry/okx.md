# OKX Order Entry

- **OKX order entry trades one spot pair (`cash` mode) or one linear perpetual
  swap (`cross` margin, `net_mode`).** Orders are sent over OKX's v5 private
  WebSocket (`wss://ws.okx.com/ws/v5/private`, or Demo Trading
  `wss://wspap.okx.com/ws/v5/private`) on the `okx-oe` worker thread.
- **API credentials (HMAC-SHA256).** Put the API key, secret, and passphrase in
  `OKX_API_KEY`, `OKX_API_SECRET`, and `OKX_API_PASSPHRASE` in the strategy's
  `--secrets-env` file (or override the env var names with `api_key_env`,
  `api_secret_env`, and `api_passphrase_env`). Each strategy should use its own
  sub-account and API key; startup claims exclusive locks on both the hashed
  API key and the OKX account `uid` (from `/api/v5/account/config`).
- **Perps require `leverage` and `net_mode`; spot requires
  `target_base_quantity`.** Startup checks `net_mode` and sets cross-margin
  leverage on perps, and refuses to start if the account rests orders on
  another instrument.
- **Swap sizes are converted between base units and contracts.** The strategy
  works in base units (matching OKX market data); the adapter divides by
  `ctVal` on the wire and multiplies back on fills and positions.
- **In-place modifies (`batch-amend-orders`, `cxlOnFail: false`).** An amend
  keeps the order's `ordId` and `clOrdId`; when an amend is refused, the parent
  order stays resting.
- **A lost connection is recovered; anything that may leave the position wrong
  is fatal:** a fill or order the strategy did not place, a liquidation or ADL
  event, or a position/balance mismatch after reconnect.

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md).
Comparison with other venues: [Order Entry](README.md#comparison).
Market data: [OKX Market Data](../market-data/okx.md).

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

- **Client order IDs (`clOrdId`):** each order gets a 29-character alphanumeric
  `clOrdId` before it is sent (`o` + 16 hex digits of the session start
  timestamp + 12 hex digits of a sequence counter). Cancels and amends name it
  directly, so a cancel can be sent before OKX acknowledges the order. A cancel
  requested before placement is sent removes the order locally with nothing on
  the wire. If an early cancel sent before acknowledgment is refused as
  not-found (`51400`), it is retried once when the placement is
  acknowledged.
- **Batching:** queued requests are flushed in chunks of up to 20 per WebSocket
  frame (`batch-cancel-orders`, `batch-amend-orders`, `batch-orders`), cancels
  first, then amends, then placements. At most 64 frames await replies at once.
- **Order types:** `Gtc` + `post_only: true` sends `post_only`; `Gtc` +
  `post_only: false` sends `limit`; `Ioc` sends `ioc`. Market orders and
  `Ioc` + `post_only` are refused locally.
- **`post_only` orders that would cross:** OKX pushes `state: "canceled"` with
  `cancelSource: "31"` directly without `state: "live"` on the `orders` channel
  (and rejects crossing post-only amends with `51511`); both are reported as
  `PostOnlyWouldCross`. Other immediate cancellations (such as self-trade
  prevention `cancelSource: "32"` or system cancels) are reported as `Expired`.
- **IOC orders that match nothing** expire (`OrderEvent::Expired`), not
  counted as submit rejections.
- **Modify:** a replace sends one `batch-amend-orders` entry with
  `cxlOnFail: false`, `newPx`, and `newSz` (total size including already-filled
  lots). `batch-amend-orders` `sCode: "0"` only acknowledges gateway receipt;
  the amend resolves from the `orders` channel push carrying its `reqId`:
  `amendResult: "0"` transitions the order's internal ID from parent to child
  (`CancelAccepted(parent)` + `Accepted(child)`), while `amendResult: "-1"` or
  a non-zero `sCode` keeps the parent resting (`CancelRejected(parent,
  BatchRolledBack)` + `Rejected(child)`). A cancel targeting the child while an
  amend is in flight is held until the amend resolves, then flushed if the
  amend succeeded. Modifies are not pipelined (`ModifyPipelining::None`).
- **Grid and minimums:** prices must be whole multiples of `tickSz` (never
  silently rounded; off-tick is `InvalidPrice`). Sizes must be whole multiples
  of `lotSz * ctVal` and at least `minSz * ctVal` (off-grid or below minimum is
  `InvalidSize`). Simulation reads the same `lot_size`, `min_size`, and
  `contract_value` from OKX segment headers (`recorded_size_rules`).

## Fills and Fees

- **Acceptance:** for plain `limit` orders, the `batch-orders` reply
  (`sCode: "0"`) or the first `orders` push accepts the order and records OKX's
  `ordId`. For `post_only` and `ioc` orders, acceptance waits for the `orders`
  channel push so a crossing `post_only` order is rejected cleanly without a
  spurious `Accepted`.
- **Fills** come from the `orders` WebSocket channel (and `GET /api/v5/trade/fills`
  during reconnect recovery), deduplicated by `tradeId`. `execType` `"M"` maps
  to `Passive`, `"T"` to `Aggressive`.
- **Fees** come from each fill's `fillFee` / `fee` (OKX reports fees as
  negative when paid and positive for rebates; the adapter negates them to
  match `OrderEvent::Filled.fee_quote`). On spot buys where OKX charges the fee
  in the base currency (`fillFeeCcy == base`), `fee_quote` is converted at the
  fill price (`-raw_fee * fill_price`). Fee config overrides (`maker_fee_bps`,
  `taker_fee_bps`) are refused.

## Position and Margin

- **Perpetual swaps (`-SWAP`):** `cross` margin (`tdMode: "cross"`), `net_mode`
  only (hedge `long_short_mode` is refused at startup). `leverage` is required
  and set at startup via `POST /api/v5/account/set-leverage`. Starting position
  is read from `GET /api/v5/account/positions` (`pos * ctVal`).
- **Spot pairs:** `cash` mode (`tdMode: "cash"`). `leverage` is refused.
  Starting position is read from `GET /api/v5/account/balance` (`cashBal` of
  the base asset) minus `target_base_quantity`.

## Startup and Shutdown

Startup, before any order:

1. Claims exclusive locks on the hashed API key and, after reading
   `GET /api/v5/account/config`, on the OKX account `uid` (refusing to start if
   `uid` is missing) before any account mutation.
2. Resolves `native_id` from `GET /api/v5/public/instruments` and verifies it
   maps to `instrument` and that `tick_size` is a multiple of `tickSz`.
3. For perps, verifies `leverage <= lever` and checks `GET /api/v5/account/config`
   for `posMode == "net_mode"`.
4. Lists all open orders on the account via `GET /api/v5/trade/orders-pending`.
   Any resting order on another instrument stops startup. Resting orders on the
   configured instrument are cancelled in batches of 20 through
   `resting_at_startup`.
5. For perps, sets cross-margin leverage and reads the starting position; for
   spot, reads the starting base balance.
6. Opens the private WebSocket, sends `login`, and subscribes to the `orders`
   channel for the instrument.

Shutdown:

- **No cancel-all for spot or swap:** OKX's `mass-cancel` is options-only and
  `cancel-all-after` is a dead man's switch, so shutdown cancels order by order
  in batches of 20 (`batch-cancel-orders`).
- **`shutdown_grace_secs`** (default 10) bounds the wait.
- **Dropping the venue with orders still open** cancels them over the socket
  and sweeps `GET /api/v5/trade/orders-pending` over REST.

## Failures and Recovery

- **A lost or silent connection is recovered.** The worker rejects unsent
  queued commands as `NotSent`, reconnects with backoff, logs in and
  resubscribes to `orders`, cancels open orders via REST `cancel-batch-orders`,
  settles each open order from `GET /api/v5/trade/order` and
  `GET /api/v5/trade/fills`, and confirms the account's position (perps) or base
  balance (spot) matches the counted fills.
- **Fatal:** a liquidation, ADL, or delivery event (`full_liquidation`,
  `partial_liquidation`, `adl`, `delivery`), an order or fill on another
  instrument or a `clOrdId` the strategy did not place, an acknowledged order
  that vanishes during recovery, a recovery timeout, or a position/balance
  mismatch after reconnect. Ambiguous request timeouts (`50004`, `51149`)
  trigger reconnect recovery to reconcile order state over REST.
- **On a fatal**, the worker cancels open orders over the socket (if connected)
  and sweeps remaining resting orders on the instrument over REST.
- **Rate limits:** `50011`, `50013`, and `51513` map to `RateLimited` for the
  strategy's rate-limit backoff.

## Timestamps

- **Send times (`send_start_ts`, `send_done_ts`):** around each WebSocket text
  frame write; locally refused or unsent requests receive default timing via
  `UntimedRequests`.
- **`venue_ts`:** OKX's millisecond timestamp (`ts` on order/amend replies,
  `fillTime` on fills, `cTime` / `uTime` on `orders` channel updates). Local
  refusals and replies without a timestamp leave `venue_ts` empty.

## Configuration

Perpetual swap example:

```json
{
  "strategy_id": "Strategy:okx_btc_perp",
  "venue": {
    "type": "Okx",
    "instrument": "OKX.BTCUSDTP",
    "native_id": "BTC-USDT-SWAP",
    "tick_size": 0.1,
    "leverage": 5,
    "network": "mainnet",
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

Spot example:

```json
{
  "strategy_id": "Strategy:okx_btc_spot",
  "venue": {
    "type": "Okx",
    "instrument": "OKX.BTCUSDT",
    "native_id": "BTC-USDT",
    "tick_size": 0.1,
    "target_base_quantity": 0.05,
    "network": "mainnet",
    "max_order_quantity": 0.01,
    "max_order_quote_notional": 1000
  }
}
```

- **`native_id`:** OKX `instId` (`BTC-USDT` for spot, `BTC-USDT-SWAP` for
  perpetual swap). Must match the kind of `instrument`.
- **`leverage`:** required for perps (whole number >= 1); refused on spot.
- **`target_base_quantity`:** required at live startup for spot; refused on
  perps.
- **`network`:** `mainnet` (default) or `testnet` (OKX Demo Trading:
  `wss://wspap.okx.com/ws/v5/private` and `x-simulated-trading: 1`).
- **`api_key_env`, `api_secret_env`, `api_passphrase_env`:** optional env var
  names; default to `OKX_API_KEY`, `OKX_API_SECRET`, `OKX_API_PASSPHRASE`.
- **`shutdown_grace_secs`:** optional (default 10).
- **No fee keys:** `maker_fee_bps` and `taker_fee_bps` are refused.

## Implementation Notes

- **Code:** `crates/venues/src/okx/`: `mod.rs` (market definitions and network
  URLs), `signing.rs` (RFC 2104 HMAC-SHA256 + Base64), `units.rs` (spot and
  swap contract/lot/tick conversions), `orders.rs` with `orders/replies.rs` and
  `orders/settle.rs`, `live.rs` with `live/recovery.rs`, and
  `order_entry_tests.rs`. Runtime wiring is in `crates/runtime/src/okx.rs`.
- **Capabilities** (`algo_mm_core::venue_capabilities`, `OKX`):
  `client_order_ids: true`, `modify: ModifySupport::Supported`,
  `rejected_modify_keeps_parent: true`, `modify_pipelining: None`,
  `requires_post_only: false`, `fills_report_fees: true`, `cancel_all: false`.
