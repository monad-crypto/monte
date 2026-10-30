# Running Live Strategies

Operator runbook for `algo_mm_bot`: shadow mode, live mode, secrets, wallets,
pre-trade checks, per-venue setup, and the strategy log file. For how the live
process works (threads, sending, order events, rejects, shutdown), see
[Prod Strategy Architecture](../architecture/prod-strategy-architecture.md).

| Mode | Flag | Orders |
| --- | --- | --- |
| Shadow | `--shadow-live` | Never sent. A local client acknowledges them. |
| Live | `--live` | Signed and sent to the venue `runtime.json` names: on chain, or over HelloTrade's websocket. |

- Only the execution client differs between modes; both load in `Stopped`
  unless `--initial-strategy-mode normal` is passed.
- `--live` reads `venue.type` from `runtime.json` (`Kuru`, `Kuru2`, `Crystal`,
  `Perpl`, or `HelloTrade`); there is no per-venue flag.

## Contents

- [Shadow Mode](#shadow-mode)
  - [Run](#run)
  - [Smoke Test](#smoke-test)
  - [Records](#records)
- [Live Mode](#live-mode)
  - [Strategy Directory](#strategy-directory)
  - [Secrets](#secrets)
  - [One Wallet Per Strategy](#one-wallet-per-strategy)
  - [Check Before Trading](#check-before-trading)
  - [Orders Resting At Startup](#orders-resting-at-startup)
  - [Position At Startup](#position-at-startup)
- [Venues](#venues)
  - [Kuru Live](#kuru-live)
  - [Kuru2 Live](#kuru2-live)
  - [Crystal Live](#crystal-live)
  - [Perpl Live](#perpl-live)
  - [HelloTrade Live](#hellotrade-live)
- [Strategy Log File](#strategy-log-file)

## Shadow Mode

Runs a strategy on the live stream without sending orders; run it before
enabling real execution. The client acknowledges submits, cancels, and
modifies locally and never invents fills.

### Run

Start the recorders with live NATS enabled
(`MARKET_DATA_NATS_URL=nats://127.0.0.1:4222`), then on the same host:

```sh
target/release/algo_mm_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --prod-strategy-id 0 \
  --shadow-live \
  --nats-url nats://127.0.0.1:4222
```

Subjects are derived from `strategy.feeds` (for example
`md.kuru.xaut0usdc.default`); pass `--subject` one or more times to override.

### Smoke Test

- `--max-messages 0` validates config, post-trade sinks, strategy assembly,
  and subjects without connecting to NATS:

  ```sh
  target/release/algo_mm_bot \
    --config /path/to/runtime.json \
    --strategy /path/to/strategy.json \
    --shadow-live \
    --max-messages 0
  ```

- A positive `--max-messages` runs a finite live test and prints per-instrument
  counts.

### Records

Action records go to `post_trade.jsonl_path`; there are no fill records.

## Live Mode

Every venue runs on one live loop; [Venues](#venues) covers only what
differs.

### Strategy Directory

Keep each strategy's files in a dedicated host-local directory:

```text
/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/
  strategy.json
  runtime.json
  secrets.env
```

- What each file holds:
  [Artifacts](../architecture/prod-strategy-architecture.md#artifacts).
- `secrets.env`: owned by the strategy service user, mode `0600`.
- Version-control `strategy.json` and `runtime.json`, never `secrets.env`; see
  [Tracking Production Strategies](strategy-repo.md).

### Secrets

`--secrets-env` loads `secrets.env` over the process environment. Names are
the same on every venue:

| Variable | Venues | Required | When unset |
| --- | --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | All | Yes | |
| `RPC_URL` | Kuru, Kuru2, Crystal, Perpl | Yes | |
| `MAX_FEE_PER_GAS_WEI` | Kuru, Kuru2, Crystal, Perpl | No | Network gas price |
| `MAX_PRIORITY_FEE_PER_GAS_WEI` | Kuru, Kuru2, Crystal, Perpl | No | Network gas price |

- Fees: Monad charges `gas_limit * min(max_fee, base_fee + priority_fee)`.
  - Neither set: pay the network gas price (`eth_gasPrice`, refreshed every
    second).
  - `MAX_FEE_PER_GAS_WEI` alone: pay the network price, capped.
  - Both set: fixed fees. Startup rejects a priority fee above the max fee.
- Venue-prefixed names (`KURU_RPC_URL`, `CRYSTAL_MAX_FEE_PER_GAS_WEI`, ...)
  are still read with a rename warning; both names set to different values is
  a startup error.

### One Wallet Per Strategy

- Every strategy trades with its own wallet (two on one wallet race for nonces
  and net their positions); `STRATEGY_PRIVATE_KEY` has no shared fallback.
- Live startup takes an exclusive lock on the signer address under
  `/run/lock/algo-mm-wallets` (override with `ALGO_MM_WALLET_LOCK_DIR`). A
  second strategy with the same key, or a startup check run while that
  wallet's strategy is live, refuses to start and names the holder.

### Check Before Trading

1. Offline, without secrets or network:

   ```sh
   algo_mm_bot --config runtime.json --strategy strategy.json --dry-run
   ```

2. Against the venue: takes the wallet lock and runs the venue's startup
   checks, without sending an order or connecting to NATS.

   ```sh
   algo_mm_bot --config runtime.json --strategy strategy.json \
     --secrets-env secrets.env --live --max-messages 0
   ```

3. Run live:

   ```sh
   target/release/algo_mm_bot \
     --config /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/runtime.json \
     --strategy /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/strategy.json \
     --secrets-env /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/secrets.env \
     --prod-strategy-id 0 \
     --live \
     --nats-url nats://127.0.0.1:4222
   ```

4. It loads `Stopped`; check it in LiveViewer, then set `Normal`.

### Orders Resting At Startup

A run that stops without its cancels landing leaves orders on the book. Before
a KURU2, Crystal, Perpl, or HelloTrade strategy trades, startup cancels every
order its account rests in the strategy's market and rereads the account, up
to three rounds a second apart; orders still resting stop startup. It logs
what it cancelled:

  ```text
  KURU2: cancelling 2 orders resting at startup: [OccupiedSlot { slot: 4, order_id: 700001 }, ...]
  KURU2: no orders rest after 2 startup cancels
  ```

It refuses without cancelling anything when it finds:

- **an order in another market**: the wallet is shared or misconfigured
  (KURU2 reads only its own market, so it does not catch this);
- **a pending transaction**: it could land after the cancels and place an
  unknown order. Reconcile it first.

Kuru does not do this: after any stop other than a clean graceful shutdown,
check the account's resting orders and cancel any the bot does not know about.
Code: `crates/venues/src/resting_at_startup.rs`.

### Position At Startup

A strategy counts position from its own fills, so a restart alone would quote
as if flat.

- Perps (Perpl, HelloTrade): after cancelling resting orders, startup reads the
  account's position (HelloTrade's `account_summary`, Perpl's `getPosition`)
  and starts from it, for `max_position`, skew, and PnL. It replaces any
  `starting_position` or `starting_positions` entry for the instrument, and
  the log says when they differ:

  ```text
  HELLOTRADE.BTCUSDCP: starting from the account's position -0.00339206, not the strategy config's 0
  ```

- A failed read stops startup.
- Spot venues (Kuru, KURU2, Crystal) start from the strategy config.
- Code: `crates/runtime/src/venue_position.rs`.

## Venues

|  | Kuru | Kuru2 | Crystal | Perpl | HelloTrade |
| --- | --- | --- | --- | --- | --- |
| Product | Spot | Spot | Spot | Perpetual | Perpetual (cross margin) |
| Order entry | On chain: Kuru signer + send workers | As Kuru | On chain, `crystal-oe` thread | On chain, `perpl-oe` thread (as Crystal) | EIP-712 signed, websocket, `hellotrade-oe` thread |
| Secrets | Key + `RPC_URL` | Key + `RPC_URL` | Key + `RPC_URL` | Key + `RPC_URL` | Key only (no gas) |
| Funds | — | AccountCore deposit | Deposits or wallet (`deposited_balances`) | Perpl account collateral | HelloTrade account |
| Gas limits | Submit/IOC 375,000; cancel 315,000 | Packed 420,000 + 100,000 per order; IOC 600,000 | Limit/replace 350,000; cancel 250,000; IOC 600,000 | Place 450,000; change 400,000; cancel 300,000; IOC 1,500,000 | None |
| Modify | Cancel + submit (`batchUpdate`) | As Kuru, in one `replaceBySlotPacked` | One `replaceOrder`, same cloid | One `Change`, same order ID | Cancel + new order |
| Maker fills | Live stream trades | `KURU2` live stream (must be in `feeds`) | Venue log polling | Venue log polling | Execution reports |
| Taker fills | Receipt | Receipt, with fee share | Receipt, applied in chain order by polling | One fill per maker, fee split by size | Execution reports |
| Resting orders at startup | Not cancelled; check by hand | Cancelled (own market only) | Cancelled | Cancelled | Cancelled |
| Position at startup | Config | Config | Config | Account | Account |
| `post_only` required | No | No | Yes | Yes | No |
| Shutdown grace | 5 s | 5 s | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (10) |

Kuru2, Crystal, Perpl, and HelloTrade take optional `max_order_quantity` and
`max_order_quote_notional` order caps in `venue`, and reject unknown `venue`
fields, so a misspelt cap fails validation rather than disabling the limit.
Where the table gives `shutdown_grace_secs`, it is an optional `venue` field
with that default.

### Kuru Live

- **Config**: `venue.type` `Kuru`.
- **Optional `secrets.env` tuning**:
  - `KURU_CHAIN_ID`: read from the RPC (`eth_chainId`) when unset.
  - `KURU_GAS_LIMIT`: gas limit for a single submit or cancel. Batches ignore
    it.
  - `KURU_RECEIPT_POLL_LIMIT`: most pending receipts polled per round
    (default 256).
- **Startup checks**: fetches the market's parameters.
- **Orders, fills, rejects**: the reference path in
  [Order Submission And Order Events](../architecture/prod-strategy-architecture.md#order-submission-and-order-events).

### Kuru2 Live

KURU2 is Kuru's second-generation spot protocol on Monad: the Kuru runtime
with a different order encoding.

- **Config**:

  ```json
  {
    "strategy_id": "Strategy:kuru2_monusdc",
    "venue": {
      "type": "Kuru2",
      "instrument": "KURU2.MONUSDC",
      "tick_size": 0.000001,
      "market_address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D",
      "max_order_quantity": 2000,
      "max_order_quote_notional": 50
    },
    "post_trade": {"jsonl_path": "/data/post_trade/kuru2_monusdc/events.jsonl"}
  }
  ```

  - Market addresses are in
    `crates/market_data/config/kuru2-market-data.json`.
  - Optional: `account_id`, the AccountCore account to trade (default: the
    signer's root account).
  - `tick_size` must be a whole multiple of the chain tick.
  - `feeds` must include the strategy's own `KURU2` instrument.
- **Optional `secrets.env` tuning** (not `KURU_GAS_LIMIT`):
  `KURU2_PACKED_BASE_GAS` plus `KURU2_PACKED_OP_GAS` per order in a packed
  call, and `KURU2_IOC_GAS` for an IOC. Monad charges the limit, not gas used.
- **Funding and account**: deposit into AccountCore
  (`0x264123a9B96Cc1193944cC25C188f1bD3dFa670e`) before the first run; the bot
  never deposits. The signer needs the trade permission on the account
  (`isAuthorizedAccountSignerById`).
- **Startup checks**: refuses to start if the signer may not trade the
  account, the market is not active, or `tick_size` is off the chain tick, then
  frees all 62 of the account's order slots in one `replaceBySlotPacked`.
- **Orders**:
  - Resting orders and cancels go out as one `replaceBySlotPacked` per batch.
    A slot is reused only after its order has left the book and no unsettled
    transaction names it.
  - IOC orders use the market's native `batch` with `tif = IOC`.
  - Rejected before sending (the rest of the batch still goes): a price off
    the chain tick, an order below the market minimum (10 USDC), or no free
    slot.
  - A cancel of an order already off the book is rejected with
    `order already filled`; a crossing post-only order with
    `post-only order would cross`.
- **Fills**: maker fills from the live stream also free their slots. Fill ids
  are `kuru2:<tradeId>` from either source.

### Crystal Live

- **Config**:

  ```json
  {
    "strategy_id": "Strategy:crystal_monusdc",
    "venue": {
      "type": "Crystal",
      "instrument": "CRYSTAL.MONUSDC",
      "tick_size": 0.000001,
      "market_address": "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc",
      "deposited_balances": true,
      "max_order_quantity": 500,
      "max_order_quote_notional": 20
    },
    "post_trade": {"jsonl_path": "/data/post_trade/crystal_monusdc/events.jsonl"}
  }
  ```

  - `deposited_balances` is required, with no default: `true` settles from
    Crystal deposited balances, `false` from the wallet through a router
    approval.
  - Optional: `router_address` (default: Crystal's mainnet router),
    `pending_timeout_secs` (30; must exceed 22).
  - Market parameters are read from the router at startup; startup rejects a
    `tick_size` off the price grid.
  - Prices have at most five significant figures: at MON/USDC near 0.03 use a
    tick of `0.000001`, and ten times that above 0.1.
- **Startup checks**: refuses an account with pending transactions, and
  cancels the account's cloid orders in the market; one in another market
  stops startup.
- **Orders**:
  - Sent as on Kuru (see
    [Sending](../architecture/prod-strategy-architecture.md#sending) and
    [Nonces](../architecture/prod-strategy-architecture.md#nonces)), so
    `rpc_submit_start_ts` and `rpc_submit_done_ts` in `actions.csv` are the
    call's start and receipt times.
  - A crossing post-only order reverts on chain; a request refused before
    sending (off tick, below minimum size) is not fatal. Both are rejections
    counting toward the
    [submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects).
  - Modify: until the `replaceOrder` block executes, neither order can be
    cancelled or modified, and a fill is the old order's. A replace that
    reverts or changes nothing rejects the new order and leaves the old one
    resting.
- **Fills**: from the venue's log polling, filtered to this account, not from
  live stream trades.
  - Polling never reads past a block an in-flight send could land in, so own
    receipts and other users' fills apply in chain order.
  - Orders are reported when their block executes, without confirmations.
- **Failures**:
  - The venue stops if the account nonce moves under it, so a manual
    transaction from the same wallet ends the run.
  - A reorg after reporting is not undone: polling detects it and fails.
  - A failed poll is retried; 20 consecutive failures stop the runner.
  - Once unhealthy, the venue refuses every request, including shutdown
    cancels, so a fatal error can leave orders resting. The next start cancels
    them; check the account if the strategy stays down.
- **Status**: no funded order has been placed through the adapter yet.

### Perpl Live

- **Config**:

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

  - `leverage` is required (no default, since the exchange reads zero as its
    maximum): every order is placed at it, setting the collateral it locks. A
    whole number of hundredths (5, 2.5); above the market's cap is an order
    rejection.
  - The market ID (`perpId`) comes from
    `crates/market_data/config/perpl-market-data.json`, the list the recorder
    and replay use. Startup refuses an instrument not on it, or whose on-chain
    symbol does not match.
  - `tick_size` must land on the exchange's price grid; a price or size with
    too many decimals is rejected, never rounded.
  - Optional: `exchange_address` (default: Perpl's mainnet exchange),
    `pending_timeout_secs` (30; must exceed 22).
- **Funding and account**: the wallet needs a Perpl account with collateral
  deposited; the venue neither creates one nor deposits.
- **Startup checks**: refuses a paused market, or an account that does not
  exist, is frozen, or has pending transactions. It cancels the account's
  orders on the perpetual (found through its order locks and checked with
  `getOrder`); an order on another perpetual, or collateral still locked after
  the cancels, stops startup. Then it reads the
  [account position](#position-at-startup).
- **Orders**: same transport, polling, and failure handling as Crystal.
  - No reduce-only orders, no expiry.
  - Each request is one `execOrders` transaction with `revertOnFail` false: a
    refused request logs why (for example `OrderPostFailed` for a crossing
    post-only order) instead of reverting, and that reason is the rejection. A
    reverted transaction is also a rejection. Both count toward the
    [submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects).
  - Modify: as on Crystal; a change that would cross leaves the old order
    resting and rejects the new one.
  - An IOC's gas limit matches at most 8 makers.
- **Fills**: polling reads every maker fill and order removal on the exchange
  and keeps this account's. An IOC's unfilled remainder expires. An order the
  exchange removes without a request (clearing, failed settlement, admin or
  liquidator cancel) is reported as expired.
- **Failures**:
  - The exchange reuses an order number once its order leaves the book. A
    late cancel that hits a later order with that number is reported as that
    order's expiry; a late change that would move it stops the strategy.
  - Once unhealthy, the venue refuses every request, including shutdown
    cancels, so a fatal error can leave orders resting. The next start cancels
    them; check the account if the strategy stays down.
- **Tests** (ignored, against mainnet):
  `crates/venues/src/perpl/simulate_tests.rs` uses `eth_simulateV1` and needs
  no key; `crates/venues/src/perpl/live_tests.rs` trades real post-only and
  IOC MON orders on the funded account in `PERPL_TEST_KEY`.

### HelloTrade Live

- **Config**:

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
    },
    "post_trade": {"jsonl_path": "/data/post_trade/hellotrade_btc/events.jsonl"}
  }
  ```

  - `native_id` is HelloTrade's symbol for the instrument, as the recorder's
    market config maps it.
  - `leverage` is required: a whole number that startup sets as the
    instrument's cross-margin leverage (REST `update_leverage`). Free
    collateral divided by it caps what the strategy can hold and quote; past
    that, orders are rejected with `4100 Insufficient margin`. Above the
    instrument's `maxLeverage` stops startup.
  - `tick_size` must land on the instrument's price grid; a price or size off
    its precision or increment is rejected, never rounded.
  - Optional: `network` (`mainnet`, the default, or `testnet`),
    `maker_fee_rate` (0), and `taker_fee_rate` (0.0002). Execution reports
    carry no fee, so each fill's `fee_quote` is computed from these; next-day
    tier rebates do not show in post-trade.
  - A crossing post-only order is cancelled by HelloTrade and reported as a
    rejection, counting toward the
    [submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects).
- **Funding and account**: fund the wallet in HelloTrade first (the venue does
  not deposit). The wallet needs app access (an applied invite code), or
  authentication fails with error 4015. Some regions are refused
  (`region_restricted`).
- **Startup checks**: cancels the account's orders on the instrument with one
  signed `cancelAll` (an order on another instrument stops startup), sets
  leverage, reads the [account position](#position-at-startup), and opens the
  trading session.
- **Orders**:
  - Each order carries a strategy-chosen trader order ID that cancels name, so
    an order can be cancelled before HelloTrade acknowledges it.
  - Nothing paces requests locally. HelloTrade allows 20 requests per rolling
    second and 3,000 signed requests per rolling 5 minutes per wallet (cancels
    twice that); over either is a rejection (error 4029 or 4035) counting
    toward the reject policies.
- **Fills**: execution reports drive order state. A cancel the strategy did not
  ask for, such as self-trade prevention, is reported as an expiry.
- **Failures**:
  - Fatal, since the position may no longer match the venue: a fill the
    strategy did not place, a busted fill, a liquidation, an error that names
    no order, or a lost or silent connection.
  - On a fatal the venue cancels every order on the instrument (over a new
    session if the connection is gone), then refuses further requests; it
    does not reconnect and carry on.
  - Dropping the venue with orders still open also cancels them all.
- **Status**: no funded order has been placed through the adapter yet.

## Strategy Log File

Both modes write the batches published on `strategy.<id>.log` (every venue
ack, fill, reject, and runtime error) to a file, the durable copy of what the
viewer shows.

- Path, one file per run:

  ```text
  <dir of post_trade.jsonl_path>/strategy_log/<session_id>.jsonl
  ```

- The session id is the one in the status payload. The bot prints the path at
  startup.
- `--strategy-log-dir DIR` puts the files elsewhere; `--strategy-log-dir none`
  writes none.
- Each line is one entry, tagged with the sequence of its batch:

  ```json
  {"sequence":2,"timestamp_ns":1792269268122029568,"kind":"cancel_ack","internal_order_id":"Strategy:test|Quoter:q|buy|1","instrument":"KURU.XAUT0USDC","side":"buy","price":3300.84,"quantity":0.05,"message":null,"transaction_hash":"0x5d0c...e41a"}
  ```

- `kind` is `ack`, `cancel_ack`, `modify_ack`, `fill`, `reject`,
  `cancel_reject`, `modify_reject`, `error`, `warn`, or `info`. Acks are
  logged when the venue answers, with the carrying transaction where there is
  one. A modify logs once, as the new order's `modify_ack` or `modify_reject`.
- A full telemetry queue drops a whole batch, from the file as well as the
  bus, so a jump in `sequence` means missing entries.
- The status publisher, not the trading loop, writes the file. A failed write
  is reported once and the run continues without the file.
