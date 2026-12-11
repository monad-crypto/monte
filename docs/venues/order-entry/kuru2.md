# KURU2 Order Entry

- **KURU2 is Kuru's second-generation spot protocol on Monad.** Orders are
  calls on the market contract, resting orders in a per-account set of 62
  slots.
- **Orders go through Kuru Relay by default** (`order_entry: relay`): a
  trading key signs each call as an EIP-712 intent and sends it on Relay's
  websocket, and Relay broadcasts it and pays the gas. Only login is REST. `direct` sends the strategy key's own transactions, which
  pay their own gas.
- **Each strategy needs its own root account, an owner key, and a separate
  trading key.** The owner key funds the account and grants, off the trading
  host; the trading key holds no funds and only signs intents. The keys must
  differ, and every trading key must be onboarded before the first run.
- **Funds live in AccountCore, deposited before the first run;** the strategy
  process never deposits. Through Relay, `venue.account_id` must name the
  owner's root, or startup refuses.
- **Maker fills come from the market data, not the venue.** `feeds` must
  include the strategy's own `KURU2` instrument, since maker fills come from
  its live stream; validation refuses a config without it.
- **Startup cancels every order resting in the market,** and refuses to start
  if the signer may not trade the account, the market is not active,
  `tick_size` is off the chain tick, or (through Relay) the trading key is not
  delegated. A grant or revocation on the root stops a running strategy until
  it restarts.

Venue-neutral steps: [Running Live Strategies](../../operations/live-strategies.md).
Comparison with other venues: [Order Entry](README.md#comparison). How Relay
order entry works inside:
[KURU2 Order Entry Through Kuru Relay](../../architecture/kuru-relay.md).
Market data: [KURU2 Market Data](../market-data/kuru2.md).

## Contents

- [Orders](#orders)
- [Fills and Fees](#fills-and-fees)
- [Position and Margin](#position-and-margin)
- [Startup and Shutdown](#startup-and-shutdown)
- [Failures and Recovery](#failures-and-recovery)
- [Configuration](#configuration)
  - [Order Entry Mode](#order-entry-mode)
  - [Secrets and Environment](#secrets-and-environment)
  - [Gas](#gas)
  - [Keys and Accounts](#keys-and-accounts)
  - [Onboarding](#onboarding)
  - [Funding and Account](#funding-and-account)
- [Implementation Notes](#implementation-notes)

## Orders

- **Resting orders and cancels** go out as one `replaceBySlotPacked` per
  batch, on slots the venue picks.
  - A replaced order's new order takes its slot in the same op.
  - Otherwise a slot is reused only after its order has left the book and no
    sent transaction naming it is still unsettled.
  - An account rests at most 62 orders per market, one per slot; see
    [Order Slots](../../architecture/kuru-relay.md#order-slots).
- **IOC orders** use the market's native `batch` with `tif = IOC`.
- **Modify is for post-only orders only.** A reprice of a post-only order
  replaces it in place: one call, two orders (cancel and place). When the new
  order would cross, the op still deletes the old order and rests nothing, so
  a refused modify does not keep the old order. Other orders are canceled and
  placed again.
- **Cancels name the book's order ID**, which only the ack provides; there
  are no client order IDs and no cancel-all.
- **Rejected before sending**, with the reason, like any venue reject; the
  rest of the batch is still sent:
  - a price off the chain tick;
  - an order worth less than the market minimum (10 USDC on every market);
  - a placement with no free slot.
- **A cancel of an order already off the book** is rejected with
  `order already filled`, without a send when the venue already knows it is
  gone.
- **A post-only order that would cross** is rejected with
  `post-only order would cross` rather than reverting the batch.
- **Order caps** (`max_order_quantity`, `max_order_quote_notional`) are
  optional; see [Configuration](#configuration).

## Fills and Fees

- **Taker fills** come from the receipt, with the fill's share of the taker
  fee.
- **Maker fills** come from the `KURU2` live stream, with the maker fee. That
  stream also frees the slots of filled orders. This is why `feeds` must
  include the strategy's own instrument.
- **Fill IDs** are `kuru2:<tradeId>` from either source.
- **Default fees** for simulation are 1 bps maker and 2 bps taker
  (`default_fee_bps` in `crates/venues/src/fees.rs`).

## Position and Margin

- **Spot: the starting position comes from config.** `target_base_quantity`
  is required; see
  [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Funds are the AccountCore balance** of the configured account, not the
  wallet; see [Funding and Account](#funding-and-account).
- **Authorization epoch**: every grant or revocation on a root advances its
  epoch, which every intent signs. A strategy whose intent reverts with
  `StaleAuthorizationEpoch` stops with an error saying to restart; on restart
  it reads the new epoch.

## Startup and Shutdown

- **Refuses to start** if the signer may not trade the account, the market is
  not active, or `tick_size` is off the chain tick. First it reads the
  market's scales and minimum notional and resolves the account.
- **Through Relay**, it also refuses a signer that is not EIP-7702 delegated,
  reads the wallet's last intent nonce and the account's authorization epoch,
  and logs in.
- **Cancels resting orders**: it reads the account's 62 order slots in the
  market and cancels any that hold an order, in one `replaceBySlotPacked`, so
  every slot starts free.
- **Through Relay, that cancel fences off the last run**: its nonce is above
  any intent an earlier run left in flight, so once it lands those revert
  rather than place orders.
- **Startup locks the account** as well as the key
  (`kuru2-<chain>-account-<id>` under the wallet lock directory), so two
  strategies cannot share one balance.
- **Shutdown cancels** each order with a packed cancel, within a 5 s grace.
- **Through Relay, graceful shutdown ends with a sweep**: once this run's
  last intent has expired, it cancels every occupied slot, so an order from
  an intent whose Relay reply was lost cannot stay resting. See
  [Shutdown Sweep](../../architecture/kuru-relay.md#shutdown-sweep). Direct
  order entry has no sweep: after a fatal error its orders stay resting
  until the next start cancels them.
- **Revoking a trading key does not cancel orders**; the shutdown and startup
  cancels do.

## Failures and Recovery

- **A Relay refusal is fatal**, as a refused direct send is. `RATE_LIMITED`
  and other retryable refusals are retried up to 3 times first, and an
  expired token logs in again once.
- **A lost Relay reply is settled from the chain, never resent**, since Relay
  does not deduplicate intents. The key sends nothing else meanwhile, usually
  about 12 s. See [Lost Replies](../../architecture/kuru-relay.md#lost-replies)
  and, for every case, [Failures](../../architecture/kuru-relay.md#failures).
- **A receipt answers a call only if it shows the intent run**: the trading
  wallet's log of the intent's nonce and `clientOrderId`. Relay names the
  transaction, so a successful one without that log is settled from the
  chain as a lost reply is. A failed intent leaves no log: its rejects
  arrive at once, and the chain is checked once the intent has expired,
  which is fatal if it ran after all. See
  [Reading Receipts](../../architecture/kuru-relay.md#reading-receipts).
- **A grant or revocation on the root** stops a running strategy with a
  restart message (`StaleAuthorizationEpoch`); see
  [Position and Margin](#position-and-margin).
- **Rate limits**: logging in with the account as `uid` gets the account's
  Relay rate limit (250 requests a second) instead of one a second per
  wallet.
- **A call that runs out of gas** (`direct`) reverts, still pays its whole
  limit, and its orders do not happen; every order in it shows
  `transaction reverted: out of gas in a nested call`. See [Gas](#gas).
- **In-run reconciliation**: a background `kuru2-reconcile` thread periodically
  reads all 62 order slots (`getOrderId`) and AccountCore's free + reserved
  base balance atomically in one Multicall3 `aggregate` `eth_call` from
  `RECONCILE_RPC_URL` (an independent `https://` host). A mismatch that
  persists across 5 confirmation reads (20 s), 3 consecutive RPC read failures,
  or unexpected thread exit stops the strategy fatally and triggers graceful
  shutdown. Pass `--disable-kuru2-reconcile` to `monte_bot --live` to disable
  this check (emits a startup warning and skips requiring `RECONCILE_RPC_URL`).

## Configuration

```json
{
  "strategy_id": "Strategy:kuru2_monusdc",
  "venue": {
    "type": "Kuru2",
    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.000001,
    "market_address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D",
    "order_entry": "relay",
    "account_id": <ACCOUNT_ID>,
    "target_base_quantity": 10000,
    "max_order_quantity": 2000,
    "max_order_quote_notional": 50
  }
}
```

- **`market_address`** is the market's native ID: the one its recorded
  instruments entry and its segments' `market_definition` name. The segment
  index and Data Dashboard list recorded markets. `symbol` is not needed.
- **`order_entry`**: `relay` (the default) or `direct`; see
  [Order Entry Mode](#order-entry-mode).
- **`account_id`**: the AccountCore account to trade: your owner key's root
  account ID, a number.
  - Required for `relay`, whose trading key owns no account; validation
    refuses a Relay config without it.
  - With `direct` it defaults to the signer's own root account.
- **`target_base_quantity`**: required; see
  [Position At Startup](../../operations/live-strategies.md#position-at-startup).
- **Order caps** are optional. Unknown fields are rejected, so a misspelt cap
  fails validation rather than disabling the limit.
- **`tick_size`** must be a whole multiple of the chain tick, such as
  `0.000001` on MON/USDC.
- **`feeds` must include the strategy's own `KURU2` instrument**, since maker
  fills come from it; validation refuses a config without it.

### Order Entry Mode

Set by `venue.order_entry`. The strategy process refuses to start while the
old `KURU2_ORDER_ENTRY` environment variable is still set.

- **`relay`** (default): each call is an EIP-712 intent a trading key signs as
  a `KuruTradingWallet`, submitted to Kuru Relay, which pays the gas.
  - Each `BROADCAST` transaction's receipt is polled from `RPC_URL`, as a
    direct send's is, and answers the call only if it shows the intent run
    or its failure.
  - Each trading key keeps one call in flight, since Relay does not keep one
    wallet's transactions in order. More keys allow more calls in flight.
- **`direct`**: the strategy key sends its own transactions to the market and
  pays its own gas, as before Relay.

### Secrets and Environment

In `secrets.env`:

| Variable | Default | Meaning |
| --- | --- | --- |
| `RPC_URL` | required | Primary `https://` Monad JSON-RPC endpoint for transaction sends and receipt polling. Non-`https://` URLs are refused. |
| `RECONCILE_RPC_URL` | required (unless `--disable-kuru2-reconcile`) | Independent second `https://` Monad JSON-RPC endpoint (distinct host from `RPC_URL`) for periodic in-run reconciliation of all 62 order slots (`getOrderId`) and AccountCore base balance via Multicall3 against the strategy's position. Divergence stops the strategy fatally. |
| `KURU2_RECONCILE_INTERVAL_SECS` | 30 | Interval in seconds (1–300) between KURU2 in-run reconciliation passes. |
| `KURU2_ADDITIONAL_TRADING_KEYS` | none | `relay` only. Extra trading keys for the same account, comma-separated, each onboarded like the first. Each adds one call in flight; useful up to about the number of order groups the strategy updates independently. |
| `KURU_RELAY_URL` | By chain | Relay's base URL: mainnet for chain 143, testnet for 10143. The websocket is the same host over `wss`. |
| `KURU_RELAY_DEADLINE_SECS` | 10 | How long a signed intent stays valid. |
| `KURU_CHAIN_ID` | From the RPC (`eth_chainId`) | Chain to sign for; also picks the Relay URL and Kuru deployment. |
| `KURU_RECEIPT_POLL_LIMIT` | 256 | Most pending receipts polled per round. |
| `KURU2_PACKED_BASE_GAS` | 420,000 | `direct` only. Overrides `venue.gas.packed_base`. |
| `KURU2_PACKED_OP_GAS` | 100,000 | `direct` only. Overrides `venue.gas.packed_per_op`. |
| `KURU2_IOC_GAS` | 600,000 | `direct` only. Overrides `venue.gas.ioc`. |
| `MAX_FEE_PER_GAS_WEI`, `MAX_PRIORITY_FEE_PER_GAS_WEI` | 500 gwei cap / 2 gwei tip | `direct` only. Override `venue.max_fee_per_gas_gwei` / `venue.max_priority_fee_per_gas_gwei`. |

### Gas

With `direct`, Monad charges the gas limit, not gas used, so the limits are
the cost. Set them in the venue config; each environment variable above,
when set, still wins.

```json
"venue": {
  "type": "Kuru2",
  "order_entry": "direct",
  "gas": { "packed_base": 420000, "packed_per_op": 100000, "ioc": 600000 },
  "max_priority_fee_per_gas_gwei": 2
}
```

| Field | Default | Meaning |
| --- | --- | --- |
| `gas.packed_base` | 420,000 | Gas limit of a packed call (`replaceBySlotPacked`) before its orders. |
| `gas.packed_per_op` | 100,000 | Added per order in a packed call. A reprice of a post-only order replaces it in place: one call, two orders (cancel and place). |
| `gas.ioc` | 600,000 | Gas limit of an IOC. |
| `max_fee_per_gas_gwei` | `eth_gasPrice`, capped at 500 gwei | Cap on the total gas price. |
| `max_priority_fee_per_gas_gwei` | 2 gwei (capped at `max_fee_per_gas`) | The tip: where in the block the transaction lands. Cannot exceed `max_fee_per_gas_gwei` (or the 500 gwei default ceiling when unset). |

- **Running out costs the whole limit.** A call that runs out of gas reverts
  and still pays its whole limit, and its orders do not happen.
- **Lower the limits only as far as measured gas allows**: `eth_estimateGas`
  on recent calls of the same shape, plus headroom. Placing at a price level
  with no orders yet costs more than at one that has them. A crossing order
  that matches many small resting orders can need well over
  `packed_per_op`.
- **The fields are refused with `relay`**, where Kuru pays the gas.

### Keys and Accounts

Through Relay, each strategy has two keys and its own root account. Why the
keys and epochs work this way:
[Keys And Accounts](../../architecture/kuru-relay.md#keys-and-accounts).

- **Owner key**: owns the AccountCore root account that holds the strategy's
  funds. It alone deposits, withdraws, and grants. It stays off the trading
  host and pays gas only for deposits and withdrawals.
- **Trading key** (`STRATEGY_PRIVATE_KEY`, plus any in
  `KURU2_ADDITIONAL_TRADING_KEYS`): a separate EOA delegated to
  `KuruTradingWallet`, with `TRADE` on that account. It signs order intents
  only and holds no funds and no MON.
- **The keys must differ**: AccountCore will not grant an owner on its own
  account.
- **One root per strategy** (its own owner key), not a subaccount of a shared
  one. Grants cover a root and all its subaccounts, so on a shared root every
  strategy's key could trade every other's funds, and any grant or revocation
  would stop every strategy on it. Its own root also gives each strategy its
  own Relay rate limit.
- **`venue.account_id` is the owner's root**; startup refuses Relay without
  it. The strategy process logs in with it as `uid`, which gets the account's
  rate limit (250 requests a second) instead of one a second per wallet.

### Onboarding

Once per trading key, run by whoever holds the owner key, not on the trading
host:

1. Deposit into AccountCore with the owner key; the first deposit creates its
   root account.
2. Put `RPC_URL`, `KURU2_OWNER_PRIVATE_KEY`, and the new
   `STRATEGY_PRIVATE_KEY` in an env file, then check the plan:
   `kuru2_onboard --secrets-env onboard.env`.
3. Run it with `--submit`. One Relay request carries the owner's `TRADE`
   grant (no expiry) and, for a fresh key, its EIP-7702 delegation; Relay
   pays the gas. The command waits for the receipt, reads back the delegation
   and the permission, and prints the `account_id` to configure.

- **A key already delegated to another contract is refused**: use a fresh
  one.
- **Optional overrides**: `KURU_RELAY_URL`, `KURU_ACCOUNT_CORE`, and
  `KURU_TRADING_WALLET_DELEGATE` (required on a chain other than Monad mainnet
  or testnet).
- **Rotating a trading key**: stop the strategy, onboard the new key, revoke
  the old one with the owner key, and restart. Revoking does not cancel
  orders; the shutdown and startup cancels do.
- **Retiring a strategy**: stop it, revoke its key, and withdraw with the
  owner key.

### Funding and Account

- **Funds live in AccountCore**
  (`0x264123a9B96Cc1193944cC25C188f1bD3dFa670e`), not the wallet.
- **Deposit before the first run**; the strategy process never deposits.
- **The signer must be authorized to trade the account**: AccountCore's
  `isAuthorizedAccountSignerById` with the trade permission.

## Implementation Notes

- **Code**: the adapter is `crates/venues/src/kuru/mod.rs` (the venue, its
  receipt poller, and direct sends, one `eth_sendRawTransactionSync` call per
  transaction, as on Crystal) and `crates/venues/src/kuru/v2/` (the file map
  is in [Code Map](../../architecture/kuru-relay.md#code-map)). The packed
  codec it shares with the recorder is `crates/venues/src/kuru2/packed.rs`;
  the runtime wiring is `crates/runtime/src/bot/kuru_live.rs` and
  `crates/runtime/src/bot/kuru_reconcile.rs`;
  the onboarding command is `kuru2_onboard`
  (`crates/runtime/src/bin/kuru2_onboard.rs`).
- **Threads**: through Relay, one `kuru2-relay-<n>` worker per trading key,
  each with one intent in flight, plus one `kuru2-reconcile` background thread
  for independent slot and balance reconciliation; see
  [Intent Nonces And Ordering](../../architecture/kuru-relay.md#intent-nonces-and-ordering)
  and [Several Trading Keys](../../architecture/kuru-relay.md#several-trading-keys).
- **Intent kinds**: `wallet.execute_replace_by_slot_packed` for resting
  orders and cancels, `wallet.execute_batch` for IOCs; see
  [Overview](../../architecture/kuru-relay.md#overview).
- **Receipts** are read into each leg's events as described in
  [Reading Receipts](../../architecture/kuru-relay.md#reading-receipts).
- **Out-of-gas tracing**: Monad's tracer reports an out-of-gas revert only in
  the nested call that ran out, and every enclosing call as a bare revert
  (with gas used always equal to the limit), so the venue traces a bare
  revert's whole call tree to find it.
- **Capabilities** (`monte_core::venue_capabilities`): no client order IDs,
  modify for post-only orders only, and a refused modify does not keep the
  old order (pinned by the adapter's
  `an_in_place_post_only_that_would_cross_still_cancels_the_old_order`). No
  cancel-all: Relay's `wallet.execute_cancel_all` is opt-in per deployment
  and answers only `BROADCAST`, so cancels go as packed ops.
