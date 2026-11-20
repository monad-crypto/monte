# Running Live Strategies

Operator runbook for `algo_mm_bot`: shadow mode, live mode, secrets, wallets,
pre-trade checks, per-venue setup, and the strategy log file. For how the live
process works (threads, sending, order events, rejects, shutdown), see
[Prod Strategy Architecture](../architecture/prod-strategy-architecture.md).

| Mode | Flag | Orders |
| --- | --- | --- |
| Shadow | `--shadow-live` | Never sent. A local client acknowledges them. |
| Live | `--live` | Signed and sent to the venue `runtime.json` names: on chain, or over HelloTrade's websocket. |

- Both modes share the runtime config, signal graph, actor logic, post-trade
  action records, and `VenueEventLoop::process_live_packet` path; only the
  execution client differs.
- Both load in `Stopped` unless `--initial-strategy-mode normal` is passed.
- There is no per-venue flag: `--live` reads `venue.type` from `runtime.json`
  (`Kuru2`, `Crystal`, `Perpl`, or `HelloTrade`). `Kuru` still loads, but the
  venue is retired; see [Kuru Live (retired)](#kuru-live-retired).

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
  - [Kuru Live (retired)](#kuru-live-retired)
  - [Kuru2 Live](#kuru2-live)
  - [Crystal Live](#crystal-live)
  - [Perpl Live](#perpl-live)
  - [HelloTrade Live](#hellotrade-live)
- [Strategy Log File](#strategy-log-file)

## Shadow Mode

Runs a strategy on the live stream without sending real orders. Run it before
enabling real execution for a strategy config.

- The client generates local accepted and cancel-accepted events, and
  acknowledges a modify as the old order's cancel and the new order's accept.
- It never talks to the venue and does not invent fills.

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

Subjects are derived from `strategy.feeds`; pass `--subject` one or more times
to override. For the XAUT strategy the derived subjects are:

```text
md.binance.xautusdtp.default
md.kuru.xaut0usdc.default
md.okx.xauusdtp.default
```

### Smoke Test

- `--max-messages 0` validates config loading, post-trade sink opening,
  strategy assembly, and subject derivation without connecting to NATS:

  ```sh
  target/release/algo_mm_bot \
    --config /path/to/runtime.json \
    --strategy /path/to/strategy.json \
    --shadow-live \
    --max-messages 0
  ```

- A positive `--max-messages` runs a finite live test, then prints packet
  counts, order requests, action records, fills, and last event timestamps by
  instrument.

### Records

Action records go to `post_trade.jsonl_path`. Fill records stay empty, since
shadow mode creates no fills.

## Live Mode

Every venue runs on one live loop (live stream, control and status, post-trade
records, reject policies, graceful shutdown); see
[Prod Strategy Architecture](../architecture/prod-strategy-architecture.md).
[Venues](#venues) covers only what differs.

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
  Compare `strategy.json` hashes across simulation and live runs.
- `runtime.json` does not embed or point at `strategy.json`; pass it with
  `--strategy`.
- `secrets.env` should be owned by the strategy service user with restrictive
  permissions, such as `0600`.
- Version-control `strategy.json` and `runtime.json`, never `secrets.env`, in a
  team repo; see [Tracking Production Strategies](strategy-repo.md).

### Secrets

`--secrets-env` loads `secrets.env` over the process environment. Names are
the same on every venue:

| Variable | Venues | Required | When unset |
| --- | --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | All | Yes | |
| `RPC_URL` | Kuru, Kuru2, Crystal, Perpl | Yes | |
| `MAX_FEE_PER_GAS_WEI` | Kuru, Kuru2, Crystal, Perpl | No | Network gas price |
| `MAX_PRIORITY_FEE_PER_GAS_WEI` | Kuru, Kuru2, Crystal, Perpl | No | Network gas price |

- An on-chain strategy needs only `STRATEGY_PRIVATE_KEY` and `RPC_URL`; a
  HelloTrade strategy only the key.
- Fees: Monad charges `gas_limit * min(max_fee, base_fee + priority_fee)`.
  - Neither set: pay the network gas price (`eth_gasPrice`, refreshed every
    second).
  - `MAX_FEE_PER_GAS_WEI` alone: pay the network price, capped.
  - Both set: fixed fees. Startup rejects a priority fee above the max fee.
- Old venue-prefixed names (`KURU_RPC_URL`, `CRYSTAL_RPC_URL`,
  `KURU_MAX_FEE_PER_GAS_WEI`, `CRYSTAL_MAX_PRIORITY_FEE_PER_GAS_WEI`, and so on)
  are still read, with a warning to rename. Both names set to different values
  is a startup error.
- Optional venue tuning variables are listed per venue below.

### One Wallet Per Strategy

- Every strategy trades with its own wallet; `STRATEGY_PRIVATE_KEY` has no
  fallback to a shared key.
- Why: two strategies on one wallet race for nonces and net their positions
  into one balance, so neither knows what it holds.
- Live startup takes an exclusive lock on the signer address under
  `/run/lock/algo-mm-wallets` (override with `ALGO_MM_WALLET_LOCK_DIR`). A
  second strategy with the same key, or a startup check run while that
  wallet's strategy is live, refuses to start and names the holder.
- KURU2 trades an AccountCore account that keys other than the signer can be
  granted, so it also locks the account. Through Kuru Relay, a strategy's key
  and its funds are separate; see [Kuru2 Live](#kuru2-live).

### Check Before Trading

1. Offline: builds the strategy and opens the post-trade output, without
   secrets or network.

   ```sh
   algo_mm_bot --config runtime.json --strategy strategy.json --dry-run
   ```

2. Against the venue: loads secrets, takes the wallet lock, and runs the
   venue's startup checks (see [Venues](#venues)), without sending an order or
   connecting to NATS.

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

A run that stops without its cancels landing (say, a fatal venue error while
the RPC is down) leaves orders on the book. Before a KURU2, Crystal, Perpl, or
HelloTrade strategy trades, startup:

- cancels every order its account rests in the strategy's market;
- reads the account again and refuses to start unless it is empty;
- repeats up to three rounds, a second apart, since a cancel can miss an order
  a fill changed meanwhile; orders that keep coming back stop startup;
- logs what it cancelled:

  ```text
  KURU2: cancelling 2 orders resting at startup: [OccupiedSlot { slot: 4, order_id: 700001 }, ...]
  KURU2: no orders rest after 2 startup cancels
  ```

It refuses without cancelling anything, for an operator to look at, when it
finds:

- **an order in another market**: one wallet trades one strategy, so this
  means the wallet is shared or misconfigured. KURU2 reads only its own market,
  so it does not catch this;
- **a pending transaction**: one the earlier run sent can land after the
  cancels have looked, placing an order nothing knows of. Reconcile it first.

KURU2 through Relay also sweeps at graceful shutdown, after the strategy's own
cancels: it stops signing, waits until no intent of the run can still land,
and cancels whatever the account rests, so an order whose Relay reply was lost
does not outlive the run (see `crates/venues/src/kuru/v2/RELAY.md`). A lost
reply no longer ends the run by itself: the key waits out the intent's
deadline and reads from the chain whether it ran. Only a reply the chain
cannot settle is fatal.

Kuru (the first protocol) never gained this, and is retired. The policy is in
`crates/venues/src/resting_at_startup.rs`; each venue supplies only how to
read and cancel its resting orders.

### Position At Startup

A strategy counts position from its own fills, so a restart alone would quote
as if flat. Once its resting orders are cancelled, startup reads the account
and starts from it; with nothing resting, no fill can move it between the read
and the first quote. The Quoter's position limits and skew act on it, and PnL
counts it as the starting position.

- Perps (Perpl, HelloTrade): the account's position in the instrument.
- Spot (KURU2, Crystal): the account's base balance minus the venue's
  `target_base_quantity` in `runtime.json`, the base balance it holds when
  flat.
  - A fill moves the base balance by exactly its size, so a restart resumes
    the inventory the last run left. Quote deposits and price moves do not
    move it.
  - A base deposit or withdrawal does: change `target_base_quantity` by the
    same amount in the same change.
  - Required: a spot strategy without it does not start live. To start flat
    on the current balances, set it to the account's base balance.
  - The balance counts funds reserved by resting orders (KURU2) or locked in
    them (Crystal deposits); after the startup cancels there are none.
- The read is the one the dashboard's wallet balances use (HelloTrade's
  `account_summary`, Perpl's `getPosition`, KURU2 AccountCore balances,
  Crystal deposited or wallet balances). The log shows it:

  ```text
  WETH: base balance 0.046 less target_base_quantity 0.04
  KURU2.WETHUSDC: starting from the account's position 0.006
  ```

- A failed read stops startup.
- The strategy config no longer sets a starting position: `starting_position`
  and `starting_positions` still load at `0`, with a warning to delete them.
- Code: `crates/runtime/src/venue_position.rs`.

## Venues

Kuru (the first protocol) is **retired**: no strategy trades it, and its
recorder no longer runs. KURU2 replaced it on the same markets. The Kuru
column and section stay below because KURU2 inherited the runtime and because
Kuru's archived segments still replay.

|  | Kuru (retired) | Kuru2 | Crystal | Perpl | HelloTrade |
| --- | --- | --- | --- | --- | --- |
| Product | Spot | Spot | Spot | Perpetual | Perpetual (cross margin) |
| Order entry | On chain: Kuru signer + send workers | Kuru Relay: signed intents, one `kuru2-relay-<n>` thread per trading key (or as Kuru with `order_entry` `direct`) | On chain, `crystal-oe` thread | On chain, `perpl-oe` thread (as Crystal) | EIP-712 signed, websocket, `hellotrade-oe` thread |
| Secrets | Key + `RPC_URL` | Key + `RPC_URL` (no gas through Relay) | Key + `RPC_URL` | Key + `RPC_URL` | Key only (no gas) |
| Funds | — | AccountCore deposit | Deposits or wallet (`deposited_balances`) | Perpl account collateral | HelloTrade account |
| Gas limits | Submit/IOC 375,000; cancel 315,000 | Relay pays; direct: packed 420,000 + 100,000 per order, IOC 600,000 | Limit/replace 350,000; cancel 250,000; IOC 600,000 | Place 450,000; change 400,000; cancel 300,000; IOC 1,500,000 | None |
| Modify | None: rejected at startup | None: rejected at startup | One `replaceOrder`, same cloid | One `Change`, same order ID | None: rejected at startup |
| Maker fills | Live stream trades | `KURU2` live stream (must be in `feeds`) | Venue log polling | Venue log polling | Execution reports |
| Taker fills | Receipt | Receipt, with fee share | Receipt, applied in chain order by polling | One fill per maker, fee split by size | Execution reports |
| Resting orders at startup | Not cancelled; check by hand | Cancelled (own market only) | Cancelled | Cancelled | Cancelled |
| Position at startup | Config | Config | Config | Account | Account |
| `post_only` required | No | No | Yes | Yes | No |
| Shutdown grace | 5 s | 5 s | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (30) | `shutdown_grace_secs` (10) |

Kuru2, Crystal, Perpl, and HelloTrade take optional `max_order_quantity` and
`max_order_quote_notional` order caps in `venue`. Each section below follows
the same order: config, funding and account, startup checks, orders, fills,
failures.

### Kuru Live (retired)

Nothing trades Kuru any more. Use [Kuru2 Live](#kuru2-live) instead; what
follows describes the path as it was, since KURU2 shares most of it.

- **Config**: `venue.type` `Kuru`.
- **Optional `secrets.env` tuning**:
  - `KURU_CHAIN_ID`: read from the RPC (`eth_chainId`) when unset.
  - `KURU_GAS_LIMIT`: gas limit for a single submit or cancel (default
    375,000 and 315,000). Batches size their own limit and ignore it.
  - `KURU_RECEIPT_POLL_LIMIT`: most pending receipts polled per round
    (default 256).
- **Startup checks**: connects to the RPC and fetches the market's parameters.
  Does not cancel resting orders (see
  [Orders Resting At Startup](#orders-resting-at-startup)).
- **Orders, fills, rejects**: the reference path in
  [Order Submission And Order Events](../architecture/prod-strategy-architecture.md#order-submission-and-order-events).

### Kuru2 Live

KURU2 is Kuru's second-generation spot protocol on Monad. It is the Kuru
runtime with a different order encoding, sent through
[Kuru Relay](https://docs.kuru.io/api/relay/rest) by default: same secrets,
guardrails, and shutdown.

- **Config**:

  ```json
  {
    "strategy_id": "Strategy:kuru2_monusdc",
    "venue": {
      "type": "Kuru2",
      "instrument": "KURU2.MONUSDC",
      "tick_size": 0.000001,
      "market_address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D",
      "order_entry": "relay",
      "account_id": 54,
      "target_base_quantity": 10000,
      "max_order_quantity": 2000,
      "max_order_quote_notional": 50
    },
    "post_trade": {"jsonl_path": "/data/post_trade/kuru2_monusdc/events.jsonl"}
  }
  ```

  - A market's address is its native ID: the one its recorded instruments
    entry and its segments' `market_definition` name (the segment index and
    Data Dashboard list recorded markets). `symbol` is not needed.
  - `order_entry`: `relay` (the default) or `direct`; see **Order entry**
    below.
  - `account_id`: the AccountCore account to trade. Required for `relay`,
    whose trading key owns no account; validation refuses a Relay config
    without it. With `direct` it defaults to the signer's own root account.
  - `target_base_quantity`: required; see
    [Position At Startup](#position-at-startup).
  - The order caps are optional. Unknown fields are rejected, so a misspelt
    cap fails validation rather than disabling the limit.
  - `tick_size` must be a whole multiple of the chain tick, such as
    `0.000001` on MON/USDC.
  - `feeds` must include the strategy's own `KURU2` instrument (maker fills
    come from it); validation refuses a config without it.
- **Order entry** (`venue.order_entry`; the bot refuses to start while the
  old `KURU2_ORDER_ENTRY` environment variable is still set):
  - `relay` (default): each call is an EIP-712 intent a trading key signs
    as a `KuruTradingWallet`, submitted to Kuru Relay, which pays the gas.
    Each `BROADCAST` transaction's receipt is polled from `RPC_URL` as a
    direct send's is. Each trading key keeps one call in flight, since Relay
    does not keep one wallet's transactions in order; more keys allow more
    calls in flight. A Relay refusal is fatal, as a refused direct send is;
    `RATE_LIMITED` and other retryable refusals are retried up to 3 times
    first, and an expired token logs in again once. How ordering, keys,
    slots, and receipts work:
    [KURU2 Order Entry Through Kuru Relay](../../crates/venues/src/kuru/v2/RELAY.md).
  - `direct`: the strategy key sends its own transactions to the market and
    pays its own gas, as before Relay.
  - `KURU2_ADDITIONAL_TRADING_KEYS` (in `secrets.env`, `relay` only):
    extra trading keys for the same
    account, comma-separated, each onboarded like the first. Each adds one
    call in flight; useful up to about the number of order groups the
    strategy updates independently.
  - `KURU_RELAY_URL`: Relay's base URL (default: mainnet for chain 143,
    testnet for 10143).
  - `KURU_RELAY_DEADLINE_SECS`: how long a signed intent stays valid
    (default 10).
- **Keys and accounts through Relay**: each strategy has two keys and its
  own root account.
  - The **owner key** owns the AccountCore root account that holds the
    strategy's funds. It alone deposits, withdraws, and grants. It stays off
    the trading host and pays gas only for deposits and withdrawals.
  - The **trading key** (`STRATEGY_PRIVATE_KEY`, plus any in
    `KURU2_ADDITIONAL_TRADING_KEYS`) is a separate EOA,
    delegated to `KuruTradingWallet`, with `TRADE` on that account. It signs
    order intents only, and holds no funds and no MON. AccountCore will not
    grant an owner on its own account, so the keys must differ.
  - Give each strategy its own root (its own owner key), not a subaccount of
    a shared one. Grants cover a root and all its subaccounts, so a shared
    root lets every strategy's key trade every other's funds, and any grant
    or revocation stops every strategy on it (see below). It also gives each
    strategy its own Relay rate limit.
  - Set `venue.account_id` to the owner's root; startup refuses Relay without
    it. The bot logs in with it as `uid`, which gets the account's rate limit
    (250 requests a second) instead of one a second per wallet.
  - Startup locks the account as well as the key (`kuru2-<chain>-account-<id>`
    under the wallet lock directory), so two strategies cannot share one
    balance.
- **Onboarding** (once per trading key, run by whoever holds the owner key,
  not on the trading host):
  1. Deposit into AccountCore with the owner key; the first deposit creates
     its root account.
  2. Put `RPC_URL`, `KURU2_OWNER_PRIVATE_KEY`, and the new
     `STRATEGY_PRIVATE_KEY` in an env file, then check the plan:
     `kuru2_onboard --secrets-env onboard.env`.
  3. Run it with `--submit`. One Relay request carries the owner's `TRADE`
     grant (no expiry) and, for a fresh key, its EIP-7702 delegation; Relay
     pays the gas. The command waits for the receipt, reads back the
     delegation and the permission, and prints the `account_id` to configure.
  - A key already delegated to another contract is refused: use a fresh one.
  - Optional overrides: `KURU_RELAY_URL`, `KURU_ACCOUNT_CORE`,
    `KURU_TRADING_WALLET_DELEGATE` (required on a chain other than Monad
    mainnet or testnet).
- **Rotating or retiring a trading key**: stop the strategy, onboard the new
  key, revoke the old one with the owner key, and restart. Revoking does not
  cancel orders; the shutdown and startup cancels do. To retire a strategy,
  stop it, revoke its key, and withdraw with the owner key.
- **Authorization epoch**: every grant or revocation on a root advances its
  authorization epoch, which every intent signs. A strategy whose intent
  reverts with `StaleAuthorizationEpoch` stops with an error saying to
  restart; on restart it reads the new epoch.
- **Optional `secrets.env` tuning** (direct order entry only): gas limits are
  per call, not `KURU_GAS_LIMIT`: `KURU2_PACKED_BASE_GAS` (default 420,000)
  plus `KURU2_PACKED_OP_GAS` (100,000) per order in a packed call, and
  `KURU2_IOC_GAS` (600,000) for an IOC. Monad charges the limit, not gas used.
- **Funding and account**: funds live in AccountCore
  (`0x264123a9B96Cc1193944cC25C188f1bD3dFa670e`), not the wallet. Deposit
  through AccountCore before the first run; the bot never deposits. The signer
  must be authorized to trade the account (AccountCore's
  `isAuthorizedAccountSignerById` with the trade permission).
- **Startup checks**: reads the market's scales and minimum notional, resolves
  the account, and refuses to start if the signer may not trade it, the market
  is not active, or `tick_size` is off the chain tick. Through Relay it also
  refuses a signer that is not EIP-7702 delegated, reads the wallet's last
  intent nonce and the account's authorization epoch, and logs in. It then
  reads the account's 62 order slots in the market and cancels any that hold
  an order, in one `replaceBySlotPacked`, so every slot starts free. Through
  Relay, that cancel's nonce is above any intent an earlier run left in
  flight, so once it lands those revert rather than place orders.
- **Orders**:
  - Resting orders and cancels go out as one `replaceBySlotPacked` per batch,
    on slots the venue picks. A replaced order's new order takes its slot in
    the same op. A slot is otherwise reused only after its order has left the
    book and no sent transaction naming it is still unsettled.
  - IOC orders use the market's native `batch` with `tif = IOC`.
  - Rejected before sending, with the reason, like any venue reject (the rest
    of the batch is still sent): a price off the chain tick, an order worth
    less than the market minimum (10 USDC on every market), or a placement with
    no free slot.
  - A cancel of an order already off the book is rejected with
    `order already filled`, without a send when the venue already knows it is
    gone.
  - A post-only order that would cross is rejected with
    `post-only order would cross` rather than reverting the batch.
- **Fills**: taker fills from the receipt, with the fill's share of the taker
  fee; maker fills from the `KURU2` live stream, with the maker fee. That
  stream also frees the slots of filled orders. Fill ids are
  `kuru2:<tradeId>` from either source.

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
      "target_base_quantity": 2000,
      "max_order_quantity": 500,
      "max_order_quote_notional": 20
    },
    "post_trade": {"jsonl_path": "/data/post_trade/crystal_monusdc/events.jsonl"}
  }
  ```

  - `deposited_balances` is required: `true` settles from Crystal deposited
    balances, `false` from the wallet through a router approval. They need
    different funding, so neither is a default.
  - `target_base_quantity`: required; see
    [Position At Startup](#position-at-startup).
  - Optional: `router_address` (default: Crystal's mainnet router),
    `pending_timeout_secs` (30; must exceed 22, the longest a send can run),
    `shutdown_grace_secs` (30). Unknown fields are rejected, including
    `confirmations` and `gas_limit_cap`, which older configs set: Crystal no
    longer waits for confirmations or estimates gas.
  - Market parameters (scale factor, tick, minimum size, token decimals) are
    read from the router at startup. `tick_size` is the price step the
    strategy rounds to; startup rejects one off the market's price grid.
  - Prices have at most five significant figures. At MON/USDC near 0.03, use
    a tick of `0.000001`; raise it tenfold if the price passes 0.1. A price the
    chain would reject comes back as an order rejection.
  - Every `Quoter` must set `post_only: true`; validation refuses a Crystal
    strategy that does not.
- **Startup checks**: reads the market parameters, refuses an account with
  pending transactions, and cancels the account's cloid orders in the market.
  The router lists cloid orders across markets, so one in another market stops
  startup instead.
- **Orders**:
  - Each transaction is sent on its own thread through one
    `eth_sendRawTransactionSync` call, as on Kuru (see
    [Sending](../architecture/prod-strategy-architecture.md#sending) and
    [Nonces](../architecture/prod-strategy-architecture.md#nonces)), so
    `rpc_submit_start_ts` and `rpc_submit_done_ts` in `actions.csv` are the
    call's start and receipt times.
  - No gas estimate: a call that would revert, such as a post-only order that
    would cross, reverts on chain and comes back as a rejection. A request
    Crystal refuses before sending (off tick, below minimum size) is also a
    rejection, not a fatal error, since nothing was sent. Both count toward the
    [submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects).
  - Cancel before the ack: the cloid is chosen at submit, so a cancel can be
    sent while the submit is still pending. The account's later nonce lands it
    after the submit. If the submit reverts, the cancel finds nothing under
    the cloid (`cancelOrder` then succeeds with no event) and only the
    rejection is reported. The cloid stays reserved until the cancel's receipt.
  - Modify: one `replaceOrder` cancels the old order and rests the new one
    under the same cloid. Both are reported once the replace's block executes;
    until then the old order cannot be cancelled or modified. The new order
    can be cancelled by the cloid: if the replace reverts, that cancel removes
    the old order instead, which is reported expired. The
    old order owns the cloid until then: a fill before is the old order's,
    after is the new order's. A replace that reverts or changes nothing
    rejects the new order and leaves the old one resting, for the Quoter to
    keep or reprice.
- **Fills**: from the venue's own log polling, filtered to this account. The
  runner does not derive fills from live stream trades as on Kuru, which would
  count each fill twice.
  - Polling loads blocks in order and never past one a send still in flight
    could land in, so own receipts and other users' fills apply in chain
    order.
  - It polls when a send returns, otherwise every 250 ms.
  - A node answers an empty log list for a block it does not have yet, so an
    empty answer for the newest block waits for the next block, and a block
    missing this account's own logs is read again.
  - Orders are reported as soon as their block executes, without waiting for
    confirmations.
- **Failures**:
  - The venue stops if the account nonce moves under it, so a manual
    transaction from the same wallet ends the run.
  - Any send error the node returns, including a nonce error, stops the
    strategy.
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

  - `leverage` is required: every order is placed at it, and it sets the
    collateral each order locks. It must be a whole number of hundredths (5,
    2.5). The exchange reads zero as its own maximum, so there is no default;
    leverage above the market's cap comes back as an order rejection.
  - The market ID (`perpId`) is not configured: order entry looks the
    instrument up in `crates/market_data/config/perpl-market-ids.json`. The
    chain cannot supply it: Perpl's contracts list no markets, and a relisted
    asset (`SOL_v2`) carries the same name as its older listing. Startup
    refuses an instrument not in that file, or one whose symbol on chain,
    version dropped, does not begin the instrument's (`MON` for
    `PERPL.MONAUSDP`). Trading a new Perpl market means adding it there.
  - Price, size, and collateral decimals are read from the exchange at
    startup. `tick_size` must land on the price grid; a price or size with
    more decimals than the market allows is rejected, never rounded.
  - Optional: `exchange_address` (default: Perpl's mainnet exchange),
    `pending_timeout_secs` (30; must exceed 22), `shutdown_grace_secs` (30).
    Unknown fields are rejected.
  - Every `Quoter` must set `post_only: true`; validation refuses a Perpl
    strategy that does not. IOCs take liquidity.
- **Funding and account**: the wallet needs a Perpl account with collateral
  deposited; the venue neither creates one nor deposits. Use a wallet that
  trades only this strategy.
- **Startup checks**: reads the market and refuses a paused market, or an
  account that does not exist, is frozen, or has pending transactions. It then
  cancels the account's orders on the perpetual, found through its order
  locks: a lock's ID is `perp_id << 16 | order_id`, which the exchange does not
  document, so each order is read back with `getOrder` and must be the
  account's before it is cancelled. An order on another perpetual, or
  collateral still locked after the cancels, stops startup. Then it reads the
  [account position](#position-at-startup).
- **Orders**: same on-chain transport and worker as Crystal (sends, polling in
  chain order, 250 ms poll, retries, reorg handling).
  - Every order opens or adds to a position on its side, which also reduces or
    flips one on the other side; no reduce-only orders, no expiry.
  - Each request is one `execOrders` transaction holding one order, sent with
    `revertOnFail` false: a request the exchange refuses does not revert but
    logs why (for example `OrderPostFailed` for a post-only order that would
    cross), and that reason comes back in the rejection. A reverted
    transaction, such as out of gas, is also a rejection. Both count toward the
    [submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects).
  - Modify: one `Change` request moves the resting order to the new price and
    size under the same exchange order ID. Both orders are reported once the
    change's block executes; until then neither can be cancelled or modified.
    A fill before execution is the old order's, after it the new order's. A
    change that would cross fails, leaves the old order resting, and comes back
    as a rejected new order.
  - Gas limits come from mainnet simulation; an IOC's 1,500,000 matches at
    most 8 makers.
- **Fills**: Perpl's events index no field, so polling reads every maker fill
  and order removal on the exchange and keeps this account's.
  - Maker fills carry their fee.
  - An IOC is accepted when its transaction executes and reports one fill per
    maker taken, with the taker fee split between them by size; whatever it
    did not fill expires.
  - An order the exchange removes without a request (a clearing, a failed
    maker settlement, or an admin or liquidator cancel) is reported as
    expired, after any fill the same transaction logs for it.
- **Failures**:
  - The venue stops if the account nonce moves under it.
  - The exchange numbers resting orders itself and reuses a number once its
    order leaves the book, so the venue finds an order by number only while it
    rests. A cancel that lands after the order filled, on a later order of
    this account that took its number, cancels that one instead, reported as
    its expiry. A change that lands that way would move the later order, which
    the venue cannot report, so it stops the strategy.
  - Once unhealthy, the venue refuses every request, including shutdown
    cancels, so a fatal error can leave orders resting. The next start cancels
    them; check the account if the strategy stays down.
- **Tests**: two ignored test sets check the venue against mainnet.
  - `crates/venues/src/perpl/simulate_tests.rs` runs its calls in simulation
    (`eth_simulateV1`) and needs no key.
  - `crates/venues/src/perpl/live_tests.rs` trades for real on the funded
    account in `PERPL_TEST_KEY`: places, changes, and cancels a post-only MON
    order far from the market, and buys and sells 100 MON with IOCs. On
    mainnet each step was reported within about a second, and the IOC round
    trip's reported fees and prices matched the account's change in collateral
    exactly.

### HelloTrade Live

Orders are signed with the strategy key (EIP-712) and sent over HelloTrade's
trading websocket. No gas is spent.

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

  - `native_id` is HelloTrade's symbol for the instrument (`BTC` for
    `HELLOTRADE.BTCUSDCP`), as the recorder's market config maps it.
  - `leverage` is required: a whole number (5 for 5x) that startup sets as the
    instrument's cross-margin leverage with a signed REST `update_leverage`,
    before opening the session. It sets the margin each order reserves, so
    free collateral divided by it caps what the strategy can hold and quote;
    past that, orders are rejected with `4100 Insufficient margin`. On cross
    margin it does not move the liquidation price. Above the instrument's
    `maxLeverage` stops startup. When the account holds a position, startup
    waits until the account summary shows the new leverage.
  - The instrument's numeric ID, price and quantity precision, minimum size,
    and quantity increment are read from the public `instruments` channel at
    startup. `tick_size` must land on that price grid. A price or size with
    more decimals than allowed, or off the increment, is rejected, never
    rounded.
  - Optional: `network` (`mainnet`, the default, or `testnet`, HelloTrade's
    staging), `maker_fee_rate` (0), `taker_fee_rate` (0.0002), and
    `shutdown_grace_secs` (10). Unknown fields are rejected.
  - Fee rates are fractions of notional. Execution reports carry no fee, so
    each fill's `fee_quote` is computed from them. The defaults are tier 0,
    charged at execution; higher tiers are rebated the next day and do not
    show in post-trade.
  - `post_only` Quoters send HelloTrade post-only orders. One that would cross
    is cancelled by HelloTrade and reported as a rejection, which counts
    toward the
    [submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects).
- **Funding and account**: orders are cross margin; fund the wallet in
  HelloTrade first (the venue does not deposit). The wallet needs app access
  (an applied invite code), or authentication fails with error 4015.
  HelloTrade refuses trading connections from some regions
  (`region_restricted`); run from a host it allows.
- **Startup checks**: lists the account's orders on the instrument with the
  REST `open_orders`, sends one signed `cancelAll` for the instrument over a
  session of its own, and reads the account again. An order on another
  instrument stops startup instead. Then it reads the instrument, sets
  leverage, reads the [account position](#position-at-startup), and opens the
  authenticated session the strategy trades on.
- **Orders**:
  - Each order carries a trader order ID the strategy chooses (centiseconds
    since 2026, so a restart never reuses one), and cancels name it, so an
    order can be cancelled before HelloTrade acknowledges it.
  - No modify: startup rejects a Quoter in `modify` mode. HelloTrade's
    `replaceOrder` keeps the old order's IDs, which the order manager's
    separate old and new orders cannot follow.
  - Nothing paces requests locally. HelloTrade allows 20 requests per rolling
    second and 3,000 signed requests per rolling 5 minutes per wallet (cancels
    get twice that). Over either limit comes back as a rejection (error 4029
    or 4035): a submit counts toward the submit-reject policy, a cancel toward
    the cancel-reject policy.
- **Fills**: execution reports drive order state: an `Add` or first fill
  accepts the order, `Executed` reports fills, `Cancelled` ends it. A cancel
  the strategy did not ask for, such as self-trade prevention, is reported as
  an expiry.
- **Failures**:
  - Fatal, since the position may no longer match the venue: a fill the
    strategy did not place, a busted fill, a liquidation, an error that names
    no order, or a lost or silent connection.
  - On a fatal the venue cancels every order on the instrument (over a new
    session if the connection is gone), then refuses further requests. It
    does not reconnect and carry on, because execution reports missed while
    disconnected would leave the position wrong.
  - Dropping the venue with orders still open also cancels them all.
- **Status**: no funded order has been placed through the adapter yet.

## Strategy Log File

Both modes write every venue ack, fill, reject, and runtime error to a file:
the same batches published on `strategy.<id>.log` for the viewer. The viewer
holds only what it saw live, so this file is the durable copy.

- Path, one file per run:

  ```text
  <dir of post_trade.jsonl_path>/strategy_log/<session_id>.jsonl
  ```

- The session id is the one in the status payload, which the viewer shows when
  it notes a restart, so a file lines up with a run. The bot prints the path at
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
- The status-publisher thread writes and flushes the file after each batch,
  never the trading loop: a slow or full disk costs telemetry, not trading. A
  failed write is reported once and the run continues without the file.
