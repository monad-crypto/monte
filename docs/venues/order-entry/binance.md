# Binance Live Order Entry

Live trading on Binance Spot and USD-M perpetuals over Binance's WebSocket API
and User Data Streams.

- **Spot** uses one WebSocket API connection (`wss://ws-api.binance.com:443/ws-api/v3`)
  for both order requests and the User Data Stream (subscribed via
  `userDataStream.subscribe.signature`; Spot `listenKey` streams were retired
  by Binance).
- **USD-M perpetuals** use the Futures WebSocket API
  (`wss://ws-fapi.binance.com/ws-fapi/v1`) for order requests, REST for
  cancel-all (`DELETE /fapi/v1/allOpenOrders`), and a `listenKey` User Data
  Stream (`wss://fstream.binance.com/private/ws/<listenKey>`, extended every
  30 minutes) for `ORDER_TRADE_UPDATE` events.
- **Auth:** API key (`BINANCE_API_KEY`) and secret (`BINANCE_API_SECRET`),
  supporting both HMAC-SHA256 secrets and Ed25519 PKCS#8 PEM private keys.

## Orders

- **Client order IDs:** every order gets a run-scoped `newClientOrderId`
  (`algo_<run_hex>_<seq>`, <= 26 ASCII characters) before it is sent. Cancels
  and modifies name it via `origClientOrderId`, so an order can be cancelled
  before its placement acknowledgement arrives. If an early cancel races ahead
  of its placement (`-2011 Unknown order sent`), the adapter defers it and
  sends it again as soon as the placement is acknowledged.
- **Order types and time in force:**
  - Resting GTC limit orders: `type=LIMIT, timeInForce=GTC` on both Spot and
    USD-M.
  - Post-only limit orders: `type=LIMIT_MAKER` (no `timeInForce`) on Spot;
    `type=LIMIT, timeInForce=GTX` on USD-M.
  - IOC orders: `type=LIMIT, timeInForce=IOC` on both Spot and USD-M.
- **Native modifies (`price_change_mode: modify`):**
  - **Spot** sends `order.cancelReplace` with `cancelReplaceMode=STOP_ON_FAILURE`,
    cancelling the parent's `origClientOrderId` and placing the child under a
    new `newClientOrderId`. If a `LIMIT_MAKER` child would cross (`-2010`), the
    parent is cancelled and the child is rejected with `PostOnlyWouldCross`.
  - **USD-M perpetuals** send `order.modify` in place, keeping the parent's
    `orderId` and `clientOrderId` and transferring them to the child on
    acceptance. Because Binance's `order.modify` `quantity` is the order's
    total `origQty` (including already-filled quantity), the adapter sends
    cumulative fills plus the requested remaining size. A `GTX` modify that
    would cross comes back as success with `status: CANCELED` (measured on
    testnet; `-5022` is only for new orders): Binance cancels the order, so
    the parent is cancelled and the child is rejected with
    `PostOnlyWouldCross`. A new quantity at or below what has filled also
    cancels the order, and the child is rejected with `InvalidSize`. A modify
    to the price and quantity already resting gets `-5027` ("No need to
    modify the order"), and the child takes over the unchanged order. The
    User Data Stream reports an applied modify as `x: AMENDMENT`, which can
    arrive before the modify's reply; the child takes over the order then, so
    later fills land on it. A fill the parent could not hold (past its total,
    or completing the order short of it) shows the same. After a reconnect,
    an order query whose total only the modify could have set does too.
- **Local filter checks:** prices, quantities, and quote notionals are checked
  against `PRICE_FILTER`, `LOT_SIZE`, and `NOTIONAL` / `MIN_NOTIONAL` from
  `exchangeInfo` before signing, rejecting locally as `InvalidPrice`,
  `InvalidSize`, or `BelowMinimumValue`.
- **Cancel-all:** scoped to the configured `symbol` (`openOrders.cancelAll` on
  Spot WS API; `DELETE /fapi/v1/allOpenOrders` on USD-M REST).

## Fills And Fees

- Every fill arrives with its exact commission (`n`) and commission asset (`N`)
  on the User Data Stream (`executionReport` on Spot, `ORDER_TRADE_UPDATE` on
  USD-M) and on REST trade history during reconnect recovery (`/api/v3/myTrades`
  / `/fapi/v1/userTrades`), deduplicated by Binance trade ID (`t` / `id`).
- Commissions denominated in the quote asset are recorded directly;
  commissions denominated in the base asset (standard on Spot buy fills) are
  converted to quote at the fill price. On Spot buys, base-asset commissions
  reduce the account's actual base balance relative to `Filled.quantity`, so
  the strategy's tracked inventory drifts slightly above exchange balance over
  long sessions (recovery accounts for base-asset commissions when verifying
  Spot balance, and restarting re-seeds from the actual balance).
- Disable BNB fee discounts on strategy accounts so fees are always denominated
  in base or quote. If a fill still reports commission in a third asset (such
  as `BNB`), the adapter logs a warning and falls back to the venue's default
  fee schedule rather than silently booking zero fees.
- Because Binance fills report their own fees (`fills_report_fees: true`),
  `maker_fee_bps` and `taker_fee_bps` are rejected in `runtime.json`.

## Position And Margin

- **Spot:** starting position is read from `GET /api/v3/account` as the total
  (`free + locked`) base balance minus `target_base_quantity`.
- **USD-M perpetuals:** starting position is read from `GET /fapi/v2/account`
  (`positions[].positionAmt` for `positionSide=BOTH`). Startup verifies the
  account is in **One-way mode** (`GET /fapi/v1/positionSide/dual`, refusing
  Hedge mode) and sets the configured `leverage` via `POST /fapi/v1/leverage`.
- Wallet telemetry polls the same endpoints every 30 seconds and reports
  `[base, quote]` (`deposited`) on Spot and `[collateral, position]`
  (`deposited collateral` from `totalWalletBalance` / `position`) on USD-M.

## Startup And Shutdown

At startup, before trading:

1. Claims an exclusive process lock on the API key's fingerprint (a SHA-256 prefix) and on the
   account's numeric `uid`, so two live strategies cannot share one key or one
   account. Only Spot's `/api/v3/account` returns `uid`, so a perp reads it
   there with the same key; Spot and USD-M wallets are separate, so each
   category has its own account lock. A key that cannot read the Spot account
   (a futures-only key, such as a USD-M testnet key) leaves a perp with only
   the API key lock, and it logs so.
2. Fetches `exchangeInfo`, verifies `status == "TRADING"`, confirms the
   configured `instrument` matches Binance's naming rule, and confirms
   `tick_size` is a whole multiple of `PRICE_FILTER.tickSize`.
3. On USD-M perpetuals, verifies One-way position mode and sets `leverage`.
4. Reads all open orders across the account (`GET /api/v3/openOrders` or
   `GET /fapi/v1/openOrders`). Refuses to start if any order rests in another
   symbol. Cancels any orders resting on the configured symbol and confirms
   none remain (`resting_at_startup`).
5. Reads the starting position / base balance and opens the WebSocket session(s).

On graceful shutdown (`shutdown_grace_secs`, default `10` s), the strategy sends
cancel-all for the symbol and waits for every open order to end. If orders
remain open when the venue is dropped or after a fatal error, the worker sends
a final REST cancel-all sweep for the symbol.

## Failures And Recovery

- **Rate limits:** `-1003`, `-1015`, HTTP `429`, and HTTP `418` map to
  `RejectReason::RateLimited`, handled by the strategy's rate-limit backoff.
- **Clock sync & `recvWindow`:** startup, reconnect recovery, and planned
  socket rotations sync the local clock offset against `/api/v3/time` (Spot) or
  `/fapi/v1/time` (USD-M), and signed REST calls include `recvWindow=5000` to
  avoid `-1021` timestamp rejections.
- **Planned 24 h rotation:** Binance closes WebSocket connections after 24 h.
  At 23 h, once no WS API requests are in flight, the worker opens fresh
  socket(s) before dropping the existing ones so resting orders stay on the
  book without triggering cancel-all recovery. Events Binance sent on the old
  socket(s) while the new ones connected are still there unread, so the
  worker then closes the old socket(s) and applies everything on them before
  they end (for at most 5 s); an event that also came on the new socket is
  applied once.
- **Disconnects and silence:** WebSocket pings run every 20 s, with independent
  60 s silence timers on the order WebSocket API and the USD-M User Data
  Stream; silence on either socket, a socket close, repeated `listenKey`
  keepalive failures, `listenKeyExpired`, or `eventStreamTerminated` /
  `serverShutdown` triggers reconnect recovery:
  1. Reconnects the WebSocket API (and re-subscribes Spot User Data Stream or
     creates a fresh USD-M `listenKey` + User Data Stream).
  2. Cancels all open orders on the symbol over REST.
  3. Queries every tracked open order (`/api/v3/order` or `/fapi/v1/order`) and
     pages trade history forward via `fromId` (`limit=1000`, `/api/v3/myTrades`
     or `/fapi/v1/userTrades`), emitting any missed fills (deduplicated by trade
     ID) and closing terminal orders.
  4. Confirms the account's perp position or spot base balance matches startup
     plus fills (accounting for base-denominated Spot commissions). Any
     unexplained mismatch is fatal.
- **Fatal conditions:** any fill for an order this strategy did not place, any
  fill on another symbol, any USD-M liquidation or ADL (`x=CALCULATED`,
  `autoclose-*`, `adl_autoclose`), or a failed recovery.

## Configuration

Spot example (`runtime.json`):

```json
{
  "venue": {
    "type": "Binance",
    "instrument": "BINANCE.BTCUSDT",
    "tick_size": 0.01,
    "symbol": "BTCUSDT",
    "target_base_quantity": 0.5,
    "network": "mainnet",
    "max_order_quantity": 0.05,
    "max_order_quote_notional": 5000
  }
}
```

USD-M perpetual example (`runtime.json`):

```json
{
  "venue": {
    "type": "Binance",
    "instrument": "BINANCE.BTCUSDTP",
    "tick_size": 0.1,
    "symbol": "BTCUSDT",
    "leverage": 5,
    "network": "mainnet",
    "max_order_quantity": 0.05,
    "max_order_quote_notional": 5000
  }
}
```

Secrets (`secrets.env`):

- `BINANCE_API_KEY` (override with `api_key_env`)
- `BINANCE_API_SECRET` (override with `api_secret_env`): HMAC-SHA256 secret
  string or Ed25519 PKCS#8 PEM private key (`-----BEGIN PRIVATE KEY-----`)

Optional fields: `category` (`"spot"` or `"perp"`, inferred from `instrument`
when omitted), `network` (`"mainnet"` default, or `"testnet"`),
`shutdown_grace_secs` (default `10`), `api_key_env`, `api_secret_env`.

## Implementation Notes

- Worker thread: `binance-oe` (`crates/venues/src/binance/live.rs`, sharing
  `live_session` and `WorkerVenue`).
- Pure order state machine: `crates/venues/src/binance/orders.rs` (`replies.rs`,
  `events.rs`, `settle.rs`).
- Signing: `crates/venues/src/binance/signing.rs` (pure Rust RFC 2104
  HMAC-SHA256 on `sha2::Sha256` and `ed25519-dalek` for Ed25519 PEM keys).
- Filters & grid formatting: `crates/venues/src/binance/units.rs`; recorded
  size rules in `crates/market_data/src/replay/size_rules.rs` (`MarketDefinition`
  schema v2).
- Runtime wiring: `crates/runtime/src/binance.rs`, `worker_venue.rs`,
  `venue_position.rs`, `wallet_lock.rs`, `wallet_telemetry.rs`, and
  `crates/venues/src/wallet_balances.rs`.
