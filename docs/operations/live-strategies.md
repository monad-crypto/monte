# Running Live Strategies

`algo_mm_bot` runs a strategy against the live market-data bus in one of two
modes:

| Mode | Flag | Orders |
| --- | --- | --- |
| Shadow | `--shadow-live` | Never sent. A local client acknowledges them. |
| Live | `--live` | Signed and sent to the venue `runtime.json` names: on chain, or over HelloTrade's websocket. |

There is no per-exchange flag. `--live` reads `venue.type` from `runtime.json`
(`Kuru`, `Kuru2`, `Crystal`, `Perpl`, or `HelloTrade`) and sets up that venue's order entry and fill
handling.

Both modes use the same runtime config, signal graph, actor logic, post-trade
action records, and `VenueEventLoop::process_live_packet` path. Only the
execution client differs. Both load with the strategy in `Stopped` mode unless
`--initial-strategy-mode normal` is passed.

This page covers running the bot. For how the live runner works, including
order sending, order events, rejects, and shutdown, see
[Prod Strategy Architecture](../architecture/prod-strategy-architecture.md).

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
- [Kuru Live](#kuru-live)
- [Kuru2 Live](#kuru2-live)
- [Crystal Live](#crystal-live)
- [Perpl Live](#perpl-live)
- [HelloTrade Live](#hellotrade-live)
- [Strategy Log File](#strategy-log-file)

## Shadow Mode

Shadow mode runs a strategy on live feed-publisher data without sending real
orders. Its client generates local accepted and cancel-accepted order events,
and acknowledges a modify as the old order's cancel and the new order's
accept. It never talks to the venue and does not invent fills.

Run shadow mode before enabling real execution for a strategy config.

### Run

Start the feed publishers with live NATS enabled:

```sh
export MARKET_DATA_NATS_URL=nats://127.0.0.1:4222
```

Then run the bot on the same host:

```sh
target/release/algo_mm_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --prod-strategy-id 0 \
  --shadow-live \
  --nats-url nats://127.0.0.1:4222
```

If no `--subject` is supplied, `algo_mm_bot` derives subjects from
`strategy.feeds`. For the XAUT strategy this subscribes to:

```text
md.binance.xautusdtp.default
md.kuru.xaut0usdc.default
md.okx.xauusdtp.default
```

Pass `--subject` one or more times to override the derived subjects.

### Smoke Test

Use `--max-messages 0` to validate config loading, post-trade sink opening,
strategy assembly, and NATS subject derivation without connecting to NATS:

```sh
target/release/algo_mm_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --shadow-live \
  --max-messages 0
```

For a finite live smoke test, pass a positive `--max-messages`. The process
prints a summary with packet counts, order requests, action records, fills, and
last event timestamps by instrument before exiting.

### Records

Shadow live writes action records to the configured `post_trade.jsonl_path`.
Because it never creates fills, fill records should remain empty unless a later
shadow execution model explicitly adds simulated fills.

## Live Mode

Every venue runs on one live loop: NATS market data, strategy control and
status, post-trade records, the reject policies, and graceful shutdown, as
[Prod Strategy Architecture](../architecture/prod-strategy-architecture.md)
describes. The venue sections below cover only what differs.

### Strategy Directory

Keep each strategy's runtime config and secrets in a dedicated host-local
directory:

```text
/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/
  strategy.json
  runtime.json
  secrets.env
```

`strategy.json` is the behavior-only strategy definition shared by simulation
and prod. It contains Actors, Signals, feeds, PnL mark, and PnL monitor
parameters. Its canonical JSON hash is the strategy identity to compare across
simulation and live runs.

`runtime.json` is the non-secret prod wrapper. It contains prod/runtime concerns
such as venue address, post-trade output paths, tick size, and live order
guardrails. It does not embed or point at `strategy.json`; pass the strategy file
to `algo_mm_bot` with `--strategy`.

`secrets.env` is host-local and should be owned by the strategy service user
with restrictive permissions, for example `0600`.

Version-control `strategy.json` and `runtime.json`, never `secrets.env`, in a
team repo; see [Tracking Production Strategies](strategy-repo.md).

### Secrets

`--secrets-env` loads `secrets.env` over the process environment. The names are
the same on every venue:

| Variable | Venues | Required | When unset |
| --- | --- | --- | --- |
| `STRATEGY_PRIVATE_KEY` | All | Yes | |
| `RPC_URL` | Kuru, Kuru2, Crystal, Perpl | Yes | |
| `MAX_FEE_PER_GAS_WEI` | Kuru, Kuru2, Crystal, Perpl | No | Network gas price |
| `MAX_PRIORITY_FEE_PER_GAS_WEI` | Kuru, Kuru2, Crystal, Perpl | No | Network gas price |

So an on-chain strategy needs only:

```text
STRATEGY_PRIVATE_KEY=...
RPC_URL=https://...
```

and a HelloTrade strategy only the key.

Monad charges `gas_limit * min(max_fee, base_fee + priority_fee)`. With both
fees unset the bot pays the network gas price (`eth_gasPrice`, refreshed every
second). `MAX_FEE_PER_GAS_WEI` alone caps that: the bot pays the network price,
never more than the cap. Set both to fix the fees; startup rejects a priority
fee above the max fee.

The venue-prefixed names these replace (`KURU_RPC_URL`, `CRYSTAL_RPC_URL`,
`KURU_MAX_FEE_PER_GAS_WEI`, `CRYSTAL_MAX_PRIORITY_FEE_PER_GAS_WEI`, and so on)
are still read, with a warning to rename them. Both names set to different
values is a startup error. Optional venue tuning, such as Kuru gas limits, is
in each venue's section.

### One Wallet Per Strategy

Every strategy trades with its own wallet. `STRATEGY_PRIVATE_KEY` has no
fallback to a shared key. Two strategies on one wallet race for nonces and net
their positions into one balance, so neither knows what it holds. Live startup
takes an exclusive lock on the signer address under `/run/lock/algo-mm-wallets`
(override with `ALGO_MM_WALLET_LOCK_DIR`). A second strategy started with the
same key, or a startup check run while that wallet's strategy is live, refuses
to start and names the holder.

### Check Before Trading

Check the setup offline, then against the venue:

```sh
algo_mm_bot --config runtime.json --strategy strategy.json --dry-run
algo_mm_bot --config runtime.json --strategy strategy.json \
  --secrets-env secrets.env --live --max-messages 0
```

The first builds the strategy and opens the post-trade output, without secrets
or network. The second loads the secrets, takes the wallet lock, and runs the
venue's startup checks, without sending an order or connecting to NATS. Each
venue section says what its startup checks.

Then run live mode with the strategy's secrets file:

```sh
target/release/algo_mm_bot \
  --config /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/runtime.json \
  --strategy /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/strategy.json \
  --secrets-env /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/secrets.env \
  --prod-strategy-id 0 \
  --live \
  --nats-url nats://127.0.0.1:4222
```

### Orders Resting At Startup

A run that stops without its cancels landing, such as a fatal venue error
while the RPC is down, leaves its orders on the book. Before a KURU2, Crystal,
Perpl, or HelloTrade strategy trades, startup cancels every order its account
rests in the strategy's market, reads the account again, and refuses to start
unless it is empty. It cancels up to three rounds, a second apart, since a
cancel can miss an order a fill changed meanwhile; orders that keep coming back
stop startup. The log names what it cancelled:

```text
KURU2: cancelling 2 orders resting at startup: [OccupiedSlot { slot: 4, order_id: 700001 }, ...]
KURU2: no orders rest after 2 startup cancels
```

Startup still refuses, without cancelling anything, in two cases that are for
an operator to look at:

- **An order in another market.** One wallet trades one strategy, so an order
  elsewhere means the wallet is shared or misconfigured. KURU2 reads only the
  strategy's own market, so it does not catch this.
- **A pending transaction.** One the earlier run sent can still land after the
  cancels have looked, placing an order nothing knows of. Reconcile it first.

Kuru (the first protocol) does not do this yet; see [Kuru Live](#kuru-live).
The policy lives in `crates/venues/src/resting_at_startup.rs`; each venue
supplies only how to read its resting orders and how to cancel them.

### Position At Startup

A strategy counts its position from its own fills, so on its own a restart
would forget what the last run left on and quote as if flat. Once the resting
orders are cancelled, a Perpl or HelloTrade strategy reads the account's
position in its instrument and starts from it: the Quoter's `max_position` and
skew act on it, and PnL counts it as the starting position. With nothing resting,
no fill can move the position between the read and the first quote.

The read is the one the dashboard's wallet balances use (HelloTrade's
`account_summary`, Perpl's `getPosition`). The account's position replaces any
`starting_position` or `starting_positions` entry the strategy config sets for
the instrument, and the log says so when they differ:

```text
HELLOTRADE.BTCUSDCP: starting from the account's position -0.00339206, not the strategy config's 0
```

A failed read stops startup. Spot venues (Kuru, KURU2, Crystal) start from the
strategy config: a spot account's token balances are not a position. The step lives
in `crates/runtime/src/venue_position.rs`.

## Kuru Live

`--live` trades Kuru when `runtime.json` names a `Kuru` venue, swapping the
on-chain Kuru client in for shadow mode's local one. Its startup check connects
to the RPC and fetches the market's parameters.

Optional Kuru tuning in `secrets.env`:

- `KURU_CHAIN_ID`: read from the RPC (`eth_chainId`) when unset.
- `KURU_GAS_LIMIT`: the gas limit for a single submit or cancel (default
  375,000 and 315,000). Batches size their own limit and ignore it.
- `KURU_RECEIPT_POLL_LIMIT`: the most pending receipts polled per round
  (default 256).

After any stop other than a clean graceful shutdown, check the account's resting
orders on the book and cancel any the bot does not know about. A new process
does not learn about orders from an earlier run. See
[Risk And Shutdown Behavior](../architecture/prod-strategy-architecture.md#9-risk-and-shutdown-behavior).

## Kuru2 Live

`--live` trades KURU2, Kuru's second-generation spot protocol on Monad, when
`runtime.json` names a `Kuru2` venue. It is the Kuru runtime with a different
order encoding: the same transport, secrets, guardrails, and shutdown as
[Kuru Live](#kuru-live).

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

- Market addresses for the nine USDC markets are in
  `crates/market_data/config/kuru2-market-data.json`. `symbol` is not needed.
- Optional: `account_id`, the AccountCore account to trade. It defaults to the
  signer's own root account. `max_order_quantity` and
  `max_order_quote_notional` are optional caps. Unknown fields are rejected, so
  a misspelt cap fails validation rather than disabling the limit.
- `tick_size` must be a whole multiple of the chain tick, for example
  `0.000001` on MON/USDC.

Gas limits are set per call rather than from `KURU_GAS_LIMIT`, by optional
`secrets.env` variables: `KURU2_PACKED_BASE_GAS` (default 420,000) plus
`KURU2_PACKED_OP_GAS` (100,000) per order in a packed call, and
`KURU2_IOC_GAS` (600,000) for an IOC. Monad charges the limit, not gas used.

Funds live in AccountCore (`0x264123a9B96Cc1193944cC25C188f1bD3dFa670e`), not
in the wallet. Deposit through AccountCore before the first run; the bot never
deposits. The signer must be authorized to trade the account: AccountCore's
`isAuthorizedAccountSignerById` with the trade permission.

At startup the venue reads the market's scales and minimum notional, resolves
the account, and refuses to start if the signer may not trade it, the market is
not active, or `tick_size` is off the chain tick. It then reads the account's
62 order slots in the market and cancels any that hold an order, in one
`replaceBySlotPacked` (see [Orders Resting At Startup](#orders-resting-at-startup)),
so every slot starts free.

Resting orders and cancels go out as one `replaceBySlotPacked` call per batch,
on slots the venue picks. A slot is reused only after its order has left the
book and no sent transaction naming it is still unsettled. IOC orders use the
market's native `batch` with `tif = IOC`. A cancel of an order that has already
left the book is rejected with `order already filled`, without a send when the
venue already knows it is gone. A post-only order that would cross is rejected
with `post-only order would cross` rather than reverting the batch.

A price off the chain tick, an order worth less than the market's minimum
(10 USDC on every market), or a placement with no free slot is rejected before
sending, with the reason, like any venue reject; the rest of the batch is
still sent.

Taker fills come from the transaction receipt, with the fill's share of the
taker fee. Maker fills come from the `KURU2` market-data feed, with the maker
fee, so the strategy's `feeds` must include its own `KURU2` instrument;
validation refuses a config without it. That feed is also how slots of filled
orders are freed. Fill ids are
`kuru2:<tradeId>` from either source.

## Crystal Live

`--live` trades Crystal when `runtime.json` names a Crystal venue:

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

- `deposited_balances` is required. `true` settles from Crystal deposited
  balances and `false` from the wallet through a router approval; the two need
  different funding, so neither is a default.
- Optional: `router_address` (defaults to Crystal's mainnet router),
  `pending_timeout_secs` (30; it must exceed 22, the longest a send can run),
  and `shutdown_grace_secs` (30). Unknown fields
  are rejected, including `confirmations` and `gas_limit_cap`, which older
  configs set: Crystal no longer waits for confirmations or estimates gas.
- Market parameters (scale factor, tick, minimum size, token decimals) are read
  from the router at startup rather than configured. `tick_size` is the price
  step the strategy rounds to; startup rejects one that is not on the market's
  price grid.
- Crystal prices also have at most five significant figures. At MON/USDC prices
  near 0.03, use a tick of `0.000001`; raise it tenfold if the price passes 0.1.
  A price the chain would reject comes back as an order rejection.
- Every `Quoter` must set `post_only: true`; validation refuses a Crystal
  strategy that does not.

The venue stops if the account nonce moves under it, so a manual transaction
from the same wallet ends the run. Its startup check reads the market
parameters, refuses an account with pending transactions, and cancels the
account's cloid orders in the market (see
[Orders Resting At Startup](#orders-resting-at-startup)). The router lists cloid
orders across markets, so one in another market stops startup instead.

A Quoter in `modify` mode reprices with one `replaceOrder` transaction, which
cancels the old order and rests the new one under the same cloid. Both are
reported once the replace's block executes, and until then neither order can
be cancelled or modified again, so the Quoter waits for the ack. The old order
owns the cloid until the replace executes: a fill before it is the old
order's, one after it the new order's. A replace that reverts or changes
nothing rejects the new order and leaves the old one resting, for the Quoter to
keep or reprice on its next decision.

At run time Crystal order entry runs on its own thread (`crystal-oe`), and
transactions go out as on Kuru (see
[Sending](../architecture/prod-strategy-architecture.md#sending) and
[Nonces](../architecture/prod-strategy-architecture.md#nonces)): each on its
own thread, through one `eth_sendRawTransactionSync` call, so
`rpc_submit_start_ts` and `rpc_submit_done_ts` in `actions.csv` are the call's
start and receipt times. Gas limits are fixed per call (350,000 for a limit or
replace, 250,000 for a cancel, 600,000 for an IOC); there is no gas estimate,
so a call that would revert, such as a post-only order that would cross,
reverts on chain and comes back as a rejection. A request Crystal refuses
before sending, for example off tick or below the minimum size, is also a
rejection rather than a fatal error, because nothing was sent. Both count
toward the
[submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects):
six for one actor and instrument within 10 s stop the strategy. Any send error
the node returns, including a nonce error, stops the strategy.

Maker fills come from the venue's own log polling, filtered to this account.
Unlike Kuru, the runner does not derive fills from market-data trades, which
would count each fill twice. Polling loads blocks in order and never past one
that a send still in flight could land in, so the venue applies its own
receipts and other users' fills in chain order. It polls when a send returns,
and otherwise every 250 ms. A node answers an empty log list for a block it
does not have yet, so an empty answer for the newest block waits for the next
block, and a block missing this account's own logs is read again.

Orders are reported as soon as their block executes, without waiting for
confirmations. A reorg after that is not undone: polling detects it and fails.
A failed poll is retried; 20 consecutive failures stop the runner.

Once the venue is unhealthy it refuses every request, including shutdown
cancels, so a fatal error can leave orders resting. The next start cancels
them; check the account if the strategy stays down. No funded order has been
placed through the adapter yet.

## Perpl Live

`--live` trades a Perpl perpetual when `runtime.json` names a Perpl venue:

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
  2.5). The exchange reads zero as its own maximum, so there is no default; a
  leverage above the market's cap comes back as an order rejection.
- The market ID (`perpId`) is not configured: it comes from the Perpl market
  list the recorder and replay use
  (`crates/market_data/config/perpl-market-data.json`), so order entry trades
  the book the strategy reads. Startup refuses an instrument not on the list,
  and one whose symbol on chain does not begin the instrument's (`MON` for
  `PERPL.MONAUSDP`).
- Price, size, and collateral decimals are read from the exchange at startup.
  `tick_size` must land on the price grid; a price or size with more decimals
  than the market allows is rejected, never rounded.
- Optional: `exchange_address` (defaults to Perpl's mainnet exchange),
  `pending_timeout_secs` (30; it must exceed 22, the longest a send can run),
  and `shutdown_grace_secs` (30). Unknown fields are rejected.
- Every `Quoter` must set `post_only: true`; validation refuses a Perpl
  strategy that does not. IOCs take liquidity.

The wallet needs a Perpl account with collateral deposited; the venue neither
creates one nor deposits. Its startup check reads the market, refuses a paused
market, and refuses an account that does not exist, is frozen, or has pending
transactions. It then cancels the account's orders on the perpetual (see
[Orders Resting At Startup](#orders-resting-at-startup)), found through its order
locks: a lock's ID is `perp_id << 16 | order_id`, which the exchange does not
document, so each order is read back with `getOrder` and must be the account's
before it is cancelled. An order on another perpetual, or collateral still
locked after the cancels, stops startup. Use a wallet that trades only this
strategy. The venue stops if the account nonce moves under it.

Every order opens or adds to a position on its side, which also reduces or
flips a position on the other side; the venue sends no reduce-only orders and
sets no expiry. Each request is one `execOrders` transaction holding one
order, sent with `revertOnFail` false, so a request the exchange refuses does
not revert: it logs why (for example `OrderPostFailed` for a post-only order
that would cross), and that reason comes back in the rejection. A reverted
transaction, such as one out of gas, is also a rejection. Both count toward the
[submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects).

A Quoter in `modify` mode reprices with one `Change` request, which moves the
resting order to the new price and size under the same exchange order ID.
Both orders are reported once the change's block executes; until then neither
can be cancelled or modified again. The old order owns the ID until the change
executes: a fill before it is the old order's, one after it the new order's. A
change that would cross fails and leaves the old order resting, which comes
back as a rejected new order.

The exchange numbers resting orders itself and reuses a number once its order
leaves the book, so the venue finds an order by number only while it rests. A
cancel that lands after the order filled, on a later order of this account
that took its number, cancels that one instead, which is reported as its
expiry. A change that lands that way would move the later order, which the
venue cannot report, so it stops the strategy.

At run time Perpl runs on the same on-chain transport and worker as Crystal:
sends, polling in chain order, the 250 ms poll interval, retries, and reorg
handling are as described under [Crystal Live](#crystal-live). Gas limits are
fixed per call from mainnet simulation (450,000 to place, 400,000 to change,
300,000 to cancel, 1,500,000 for an IOC, which matches at most 8 makers).

Perpl's events index no field, so polling reads every maker fill and order
removal on the exchange and keeps this account's. Maker fills carry their fee.
An IOC is accepted when its transaction executes and reports one fill per
maker it took, with the taker fee split between them by size; whatever it did
not fill expires. An order the exchange removes without a request (a clearing,
a failed maker settlement, or an admin or liquidator cancel) is reported as
expired, after any fill the same transaction logs for it.

Once the venue is unhealthy it refuses every request, including shutdown
cancels, so a fatal error can leave orders resting. The next start cancels
them; check the account if the strategy stays down.

Two sets of ignored tests check the venue against the mainnet exchange.
`crates/venues/src/perpl/simulate_tests.rs` runs its calls in simulation
(`eth_simulateV1`) and needs no key. `crates/venues/src/perpl/live_tests.rs`
trades for real on the funded account in `PERPL_TEST_KEY`: it places,
changes, and cancels a post-only MON order far from the market, and buys and
sells 100 MON with IOCs. On mainnet each step was reported within about a
second, and the IOC round trip's reported fees and prices matched the
account's change in collateral exactly.

## HelloTrade Live

`--live` trades a HelloTrade perpetual when `runtime.json` names a HelloTrade
venue. Orders are signed with the strategy key (EIP-712) and sent over
HelloTrade's trading websocket; no gas is spent, so `secrets.env` holds only
`STRATEGY_PRIVATE_KEY`.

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
  instrument's cross-margin leverage, with a signed REST `update_leverage`,
  before it opens the session. It sets the margin each order reserves, so the
  account's free collateral divided by it caps how much the strategy can hold
  and quote; past that, orders are rejected with `4100 Insufficient margin`.
  On cross margin it does not move the liquidation price. Above the
  instrument's `maxLeverage` stops startup. When the account holds a position,
  startup waits until the account summary shows the new leverage.
- The instrument's numeric ID, price and quantity precision, minimum size, and
  quantity increment are read from HelloTrade's public `instruments` channel
  at startup. `tick_size` must land on that price grid. A price or size with
  more decimals than the instrument allows, or off its increment, is rejected,
  never rounded.
- Optional: `network` (`mainnet`, the default, or `testnet`, HelloTrade's
  staging), `maker_fee_rate` (0) and `taker_fee_rate` (0.0002), and
  `shutdown_grace_secs` (10). Fee rates are fractions of notional; execution
  reports carry no fee, so each fill's `fee_quote` is computed from them. The
  defaults are HelloTrade's tier 0, which is charged at execution; higher tiers
  are rebated the next day and do not show in post-trade. Unknown fields are
  rejected.
- Orders are cross margin. The venue does not deposit: fund the wallet in
  HelloTrade first.
- `post_only` Quoters send HelloTrade post-only orders. One that would cross is
  cancelled by HelloTrade and reported as a rejection, which counts toward the
  [submit-reject policy](../architecture/prod-strategy-architecture.md#submit-rejects).

The wallet needs HelloTrade app access (an applied invite code), or
authentication fails with error 4015. HelloTrade also refuses trading
connections from some regions (`region_restricted`); run the strategy from a
host it allows.

Its startup check cancels the account's orders on the instrument (see
[Orders Resting At Startup](#orders-resting-at-startup)): it lists them with the
REST `open_orders`, sends one signed `cancelAll` for the instrument over a
session of its own, and reads the account again. An order on another
instrument stops startup instead. It then reads the instrument, sets its
leverage, and opens the authenticated session the strategy trades on.

Each order carries a trader order ID the strategy chooses (centiseconds since
2026, so a restart never reuses one), and cancels name it, so an order can be
cancelled before HelloTrade acknowledges it. Execution reports drive order
state: an `Add` or a first fill accepts the order, `Executed` reports fills,
and `Cancelled` ends it. A cancel the strategy did not ask for, such as
self-trade prevention, is reported as an expiry. A modify is sent as a cancel
and then a new order: HelloTrade's `replaceOrder` keeps the old order's IDs,
which the order manager's separate old and new orders cannot follow.

Requests are sent as the strategy makes them; nothing paces them locally.
HelloTrade allows 20 requests in any rolling second and 3,000 signed requests
per rolling 5 minutes per wallet (cancels get twice that). A request over
either limit comes back as a rejection (error 4029 or 4035): a submit counts
toward the submit-reject policy, and a cancel toward the cancel-reject policy.
A fill the strategy did not place, a busted fill, a liquidation, an error that
names no order, or a lost or silent connection is fatal: the position may no
longer match the venue. On a fatal the venue cancels every order on the
instrument, over a new session if the connection is gone, then refuses further
requests. It does not reconnect and carry on, because execution reports missed
while disconnected would leave the position wrong. Dropping the venue with
orders still open also cancels them all. No funded order has been placed
through the adapter yet.

## Strategy Log File

Both live modes write a strategy log file: every venue ack, fill, reject, and
runtime error, the same batches published on `strategy.<id>.log` for the
viewer. The viewer only holds what it saw live, so this file is the durable
copy.

By default it goes beside the post-trade output, one file per run:

```text
<dir of post_trade.jsonl_path>/strategy_log/<session_id>.jsonl
```

The session id is the one the status payload carries and the viewer shows when
it notes a restart, so a file lines up with a run without guesswork. The bot
prints the path at startup. Pass `--strategy-log-dir DIR` to put the files
elsewhere, or `--strategy-log-dir none` to write none.

Each line is one entry, tagged with the sequence of the batch it arrived in:

```json
{"sequence":2,"timestamp_ns":1792269268122029568,"kind":"cancel_ack","internal_order_id":"Strategy:test|Quoter:q|buy|1","instrument":"KURU.XAUT0USDC","side":"buy","price":3300.84,"quantity":0.05,"message":null,"transaction_hash":"0x5d0c...e41a"}
```

`kind` is `ack`, `cancel_ack`, `modify_ack`, `fill`, `reject`, `cancel_reject`,
`modify_reject`, `error`, `warn`, or `info`. Acks are logged when the venue
answers, with the transaction that carried them where there is one; a modify
logs once, as the new order's `modify_ack` or `modify_reject`.

A full telemetry queue drops a whole batch, from the file as well as the bus, so
a jump in `sequence` means entries are missing. The file is written by the
status-publisher thread and flushed after each batch, never by the trading loop:
a slow or full disk costs telemetry, not trading. A write that fails is reported
once and the run continues without the file.
