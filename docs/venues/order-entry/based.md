# Based (Atlas) Order Entry

Live order entry for **Based** on **Atlas** (LayerZero's Zero chain) through the
Based REST API and `listenKey` User Data Stream (`docs.based.trade`). Focuses on
USD-M perpetuals (`/fapi/v1/*`, `/fapi/v2/*`); spot config and endpoints
(`/api/v3/*`) are wired for future spot support once listed by Based API.

## Orders

- **Transport:** Because Based API does not expose Binance's `ws-fapi` WebSocket
  order API, order requests run concurrently over signed HTTPS REST
  (`POST /fapi/v1/order`, `DELETE /fapi/v1/order`, `PUT /fapi/v1/order`,
  `DELETE /fapi/v1/allOpenOrders`) on the dedicated `based-oe` worker thread,
  while real-time order updates and fills stream over the `listenKey` WebSocket
  (`wss://api.based.trade/ws/<listenKey>`).
- **Order types and time in force:** Limit orders with `GTC`, `IOC`, and
  post-only `GTX` (`newOrderRespType=RESULT`). Every order is assigned a client
  order ID (`monte_<run_hex>_<seq>`) before sending and sets
  `selfTradePreventionMode=EXPIRE_MAKER` (Atlas's wallet-wide self-trade
  prevention mode).
- **Modifies (`PUT /fapi/v1/order`):** Runs Atlas's atomic one-step replace
  under the same `orderId` and `clientOrderId`, sending the new total quantity
  including fills already executed. If Atlas refuses a modify (for example
  `-5022` when a post-only `GTX` order would cross), **the parent order remains
  resting untouched** (`rejected_modify_keeps_parent: true`) and the adapter
  emits `CancelRejected(BatchRolledBack)` for the parent and `Rejected` for the
  child. Because `clientOrderId` is shared, modifies are not pipelined.
- **Cancel-all:** `DELETE /fapi/v1/allOpenOrders` scoped to the configured
  `symbol`. Each removed order reports `CANCELED` on `ORDER_TRADE_UPDATE`.

## Fills and Fees

- Every fill arrives via `ORDER_TRADE_UPDATE` (`x == "TRADE"`, with `n`/`N` fee
  in quote asset `USDT`) and is reconciled on reconnect via
  `GET /fapi/v1/userTrades` (paginated at Based's 500-row page limit using
  `fromId`).
- Because fills report their actual fee (`fills_report_fees: true`), live venue
  configs forbid `maker_fee_bps` / `taker_fee_bps` overrides.
- Base-tier (U0) perpetual default fees in `crates/venues/src/fees.rs` are
  `1.5` bps maker / `4.5` bps taker (`docs.based.trade/concepts/fees`, 2026-12).

## Position and Margin

- **Position mode:** One-way (`BOTH`) only; verified at startup via
  `GET /fapi/v1/positionSide/dual`.
- **Leverage cap:** Required for perpetuals (`venue.leverage`, whole integer)
  and applied at startup via `POST /fapi/v1/leverage`.
- **Starting position:** Read from `GET /fapi/v2/account` (`positionAmt` for
  `positionSide == "BOTH"`) on perpetuals, or from `target_base_quantity` on
  spot.

## Startup and Shutdown

1. Sync server clock via `GET /fapi/v1/time` (`recvWindow=5000`).
2. Read `GET /fapi/v1/exchangeInfo`, verify `TRADING` status, canonical
   instrument ID, and `tick_size` multiple of `PRICE_FILTER.tickSize`, and build
   `OrderSizeRules` from `LOT_SIZE` and `MIN_NOTIONAL`.
3. Verify one-way mode and set `leverage` (perpetuals).
4. Inspect `GET /fapi/v1/openOrders`: refuse startup if any order rests on
   another symbol; cancel any resting orders on the configured symbol via
   `DELETE /fapi/v1/allOpenOrders` (`resting_at_startup`).
5. Read starting position, create `listenKey` (`POST /fapi/v1/listenKey`), open
   the User Data Stream WebSocket, and arm the per-symbol server-side dead-man
   switch (`POST /fapi/v1/countdownCancelAll`, 30 s horizon, refreshed every
   15 s).
6. On graceful shutdown or fatal error: sweep open orders with
   `DELETE /fapi/v1/allOpenOrders`, disarm `countdownCancelAll` (`0`) only after
   a clean sweep, and call `DELETE /fapi/v1/listenKey`.

## Failures and Recovery

- Reconnect recovery is triggered by User Data Stream disconnect/silence (>60 s),
  `listenKeyExpired`, incomplete `userStreamResync` (`c: false`), dead-man
  switch refresh failure, or an ambiguous REST outcome (`-1006`, `-1007`,
  transport error, or 5xx other than 503/`-1008`).
- Recovery aborts in-flight REST tasks, drains untimed records, rejects queued
  commands, re-syncs time, opens a fresh `listenKey` stream, re-arms
  `countdownCancelAll`, sweeps open orders with `DELETE /fapi/v1/allOpenOrders`,
  settles tracked orders via `GET /fapi/v1/order` and `GET /fapi/v1/userTrades`,
  and confirms the ending position matches startup + fills.
- Any fill for an unknown order, fill on another symbol, liquidation/ADL
  (`CALCULATED` / `autoclose-*` / `adl_autoclose`), authentication error
  (`-2014` / `-2015` / `-1022`), or unexplained position mismatch is fatal.
- WebSocket connections are proactively rotated every 23 h before Based's 24 h
  connection limit.

## Configuration

```json
{
  "venue": {
    "type": "Based",
    "instrument": "BASED.BTCUSDTP",
    "category": "perp",
    "symbol": "BTCUSDT",
    "tick_size": 1.0,
    "leverage": 10,
    "network": "mainnet",
    "api_key_env": "BASED_API_KEY",
    "api_secret_env": "BASED_API_SECRET",
    "shutdown_grace_secs": 10
  }
}
```

- `api_key_env` defaults to `BASED_API_KEY` and `api_secret_env` defaults to
  `BASED_API_SECRET` (supports both HMAC-SHA256 secrets and Ed25519 PKCS#8 PEM
  keys).
- `network` defaults to `"mainnet"` (`https://api.based.trade` /
  `wss://api.based.trade`); `"testnet"` points at
  `https://api-testnet.based.trade` / `wss://api-testnet.based.trade`.

## Implementation Notes

- Code lives in `crates/venues/src/based/` (`mod.rs`, `signing.rs`, `units.rs`,
  `orders.rs`, `orders/{events,replies,settle}.rs`, `live.rs`,
  `live/{rest,recovery}.rs`, `order_entry_tests.rs`) and
  `crates/runtime/src/based.rs`.
- Reuses `crates/venues/src/binance/signing.rs` (`BinanceSigner`) and pins both
  HMAC-SHA256 and Ed25519 signing against Based's published test vectors from
  `docs.based.trade/authentication`.
- Error mapping classifies `-5022` as `PostOnlyWouldCross`,
  `-1003`/`-1015`/`-1008` as `RateLimited`, `-2025` as `NoFreeSlot`,
  `-4001`/`-4002`/`-4014`/`-4024` as `InvalidPrice`, `-4003`/`-4004`/`-4005` as
  `InvalidSize`, and `-4164` as `BelowMinimumValue`.
- Live order-entry verification note: order entry has been tested end-to-end
  against the local fake Based server (`crates/venues/src/based/order_entry_tests.rs`);
  live mainnet/testnet order placement requires a funded Based API key with
  `TRADE` permission.
