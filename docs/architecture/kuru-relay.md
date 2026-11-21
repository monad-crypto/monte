# KURU2 Order Entry Through Kuru Relay

- **Each KURU2 call is a signed intent.** A trading key, which holds no funds
  or gas, signs it; [Kuru Relay](https://docs.kuru.io/api/relay/rest) pays
  the gas and broadcasts it. Relay's `BROADCAST` reply only means scheduled:
  the receipt is the answer.
- **One intent in flight per trading key.** Relay does not keep a wallet's
  order, and a later intent landing first fails the earlier ones with
  `NonceTooLow()`. More keys allow more calls in flight, about one per order
  group the strategy updates independently.
- **Each strategy needs its own root account, with every key onboarded before
  it starts.** A grant advances the account's authorization epoch, and an
  intent signed under a stale epoch stops the strategy.
- **An account rests at most 62 orders per market,** in slots the venue
  picks. A slot is never reused while an unsettled call names it.
- **A lost Relay reply is settled from the chain, never resent:** Relay does
  not deduplicate intents. Through Relay, graceful shutdown ends by canceling
  every occupied slot.
- **`"order_entry": "direct"`** sends the same calls as the signer's own
  transactions; the nonce, key, and Relay rules do not apply.

Running a strategy (onboarding, config, env vars):
[Kuru2 Live](../operations/live-venues/kuru2.md).

## Contents

- [Overview](#overview)
- [Keys And Accounts](#keys-and-accounts)
- [Intent Nonces And Ordering](#intent-nonces-and-ordering)
- [Several Trading Keys](#several-trading-keys)
- [Order Slots](#order-slots)
- [Reading Receipts](#reading-receipts)
- [Failures](#failures)
- [Lost Replies](#lost-replies)
- [Shutdown Sweep](#shutdown-sweep)
- [Configuration](#configuration)
- [Code Map](#code-map)

## Overview

- Each KURU2 call is signed by a **trading key** as an EIP-712 intent
  (`KuruTradingWallet` domain, version 2, the key itself as
  `verifyingContract`).
- The venue posts the intent to Relay's `POST /relay`. Relay checks it, pays
  the gas, and broadcasts a transaction that calls the trading key's wallet,
  which calls the market.
- Relay answers `BROADCAST` with a transaction hash. That only means the
  transaction was scheduled. The venue's receipt poller reads the receipt
  from `RPC_URL` exactly as it reads a direct send's.
- Two intent kinds are used:
  - `wallet.execute_replace_by_slot_packed`: resting orders and cancels, one
    32-byte op per slot ([Order Slots](#order-slots)).
  - `wallet.execute_batch`: IOC orders, as a native order with `tif = IOC`.
- `"order_entry": "direct"` in the venue config sends the same calls as the
  signer's own transactions instead. Nothing below about nonces, keys, or Relay applies
  to it; slots and receipts work the same.

## Keys And Accounts

- **Owner key**: owns the AccountCore root account that holds the funds.
  Deposits, withdraws, and grants. Never on the trading host.
- **Trading key**: an EOA delegated (EIP-7702) to Kuru's `KuruTradingWallet`,
  with `TRADE` on the owner's account. Signs intents only; holds no funds and
  no gas. `STRATEGY_PRIVATE_KEY`, plus any in
  `KURU2_ADDITIONAL_TRADING_KEYS`.
- Grants cover a root and all its subaccounts, and every grant or
  revocation advances the root's **authorization epoch**, which each intent
  signs. So:
  - Each strategy has its own root. On a shared root, any key could trade
    any strategy's funds, and onboarding one key would stop every strategy.
  - Onboard all of a strategy's keys before it starts. A strategy whose
    intent reverts with `StaleAuthorizationEpoch` stops and must restart.
- The venue locks the account and every trading key at startup, so two
  strategies cannot share either.
- `kuru2_onboard` grants a key and installs its delegation in one Relay
  request.

## Intent Nonces And Ordering

- Each trading key's wallet keeps `lastSeenOrderNonce`. An intent runs only
  if its nonce is greater, and running it raises the mark. Nonces are
  millisecond timestamps, strictly increasing per key.
- So a key's intents must land in the order they were signed. If a later
  one lands first, every earlier one still in flight fails with
  `NonceTooLow()`.
- **Relay does not keep a wallet's order.** It spreads one wallet's
  transactions over many sponsor accounts, so a key's intents can land
  out of order and fail with `NonceTooLow()`.
- Such failures can be silent: Relay wraps many intents in a
  contract whose outer transaction succeeds while logging that the intent
  failed ([Reading Receipts](#reading-receipts)).
- **Fix: one intent in flight per trading key.** A key's worker submits, then
  waits until the receipt poller has the transaction's receipt (or has given
  up on it after 30 s) before it takes another call.
- With one key, that bounds the update rate at one call per Relay round trip
  plus inclusion. One call can still carry a whole ladder: up to 62 slot ops.

## Several Trading Keys

Each key has its own nonce sequence, so N keys allow N calls in flight.

- **Dispatch**: one worker per key, all taking calls from one queue in the
  order the strategy sent them. A call goes to whichever key is idle. Calls on
  different keys may land in either order.
- **Why that is safe**: no call depends on another key's call landing first.
  - A cancel names an order only after its placement's receipt has confirmed
    it (KURU2 cancels by venue order ID, which only an accepted order has).
    So a cancel cannot overtake its own placement.
  - The venue does not reuse a slot while any unsettled call names it
    ([Order Slots](#order-slots)). So a delayed cancel cannot hit an order
    another key placed in the same slot.
  - A replace (cancel plus placement) is one call, on one key.
- **What is not ordered**: independent calls on different keys. For example,
  if call A cancels a bid and call B places a new bid, B can land first, and
  both bids briefly rest at once. This lasts at most one call's round trip.
  Keep it in mind when sizing per-order limits against position limits.
- **How many keys help**: about as many as the strategy has order groups it
  updates independently. Successive updates to the same orders are
  sequential however many keys there are, since each needs the previous
  one's order IDs. A strategy with a single-order quote and a 3-level ladder
  on each side has 4 such groups, so about 4 keys.
- **Limits**: Relay's verified-account limit is 250 requests a second per
  root (and per root and market), shared by all keys. Each key logs in
  separately.

## Order Slots

- A KURU2 account rests at most **62 orders per market**, each in a numbered
  slot (0 to 61). `getOrderId(account, slot)` reads one; 0 is empty.
- `replaceBySlotPacked` takes one 32-byte op per slot: slot, flags (buy,
  post-only), price, size.
  - Price and size set: place an order in the slot. If the slot holds an
    order, that order is cancelled first, in the same op (**in-place
    replace**). The new order loses the old one's queue priority.
  - Price and size zero: cancel what the slot holds. An empty slot is a no-op.
  - A post-only order that would cross is skipped, not reverted. In an
    in-place replace, the old order is still cancelled.
- **The client picks slots**, not the contract. The venue keeps one slot map
  per market for all its keys: the order each slot holds, and how many
  unsettled calls name it. It never hands out a slot that is occupied or
  named by an unsettled call.
- A slot frees when its order is seen leaving the book (a cancel, post-only
  skip, or fill in our receipts; a passive fill or outside cancel in market
  data), and every call naming it has settled.
- **How a batch is laid out**:
  1. Cancels with no placement to take their slot, as cancel-only ops.
  2. In-place replaces: each remaining cancel's slot takes one placement.
  3. Remaining placements, in free slots.
- **Capacity**: with in-place replaces, a full-ladder update holds no more
  slots than the ladder. Placements beyond the cancels in a call need free
  slots, so the bound is resting orders plus pending extra placements, at
  most 62. A placement with no free slot is rejected before sending with
  `no free order slot`.
- Every op is bound to Relay's wildcard order ID ("replace whatever is
  here"), matching a direct call, which binds none. The slot map's reuse
  rule is what keeps a delayed op off a slot's next occupant.
- The account's slots are shared with anything else trading it in that
  market; the account lock keeps other strategies off it. Startup cancels
  every occupied slot.

## Reading Receipts

- The market tags each op's terminal result with its op index in the
  `BookUpdatesPacked` or `TradesPacked` record (see Kuru's
  [OrderBook indexing](https://docs.kuru.io/indexing/order-book.md)).
- **Placement**: read from its op's tagged result. `RESTED` with a live
  record is accepted with that order ID; `POST_ONLY_NOT_PLACED` is rejected
  with `post-only order would cross`; a fill's trade records become fills.
- **Cancel**: accepted if the receipt deletes that order, tagged or not.
  An in-place replace removes the old order with an untagged delete (the
  op's tag goes to the new order), so a cancel is not read from its op's tag.
  An order no delete names had already left the book: the cancel is
  rejected with `order already filled`.
- A reverted transaction changed nothing: every leg is rejected, with a
  decoded reason where tracing finds one (including the trading wallet's
  `NonceTooLow`, `DeadlineExpired`, and `StaleAuthorizationEpoch`).
- **One intent per receipt.** Relay sends an intent either straight to the
  trading key's wallet or inside a wrapper contract that logs one outcome
  event per intent it runs (success `0x17f45ae9…`, failure `0xbe877e9f…`).
  The wrapper takes a list of intents, but every wrapped transaction seen
  so far carried exactly one. Records are told apart by op index
  alone, which two intents in one transaction (even two of our own keys')
  would share, so a receipt with more than one wrapper outcome event is
  fatal and produces no events rather than a guess. The fatal reads
  `ran N Relay intents`; seeing it means Relay has started batching, and
  every such receipt will stop the strategy until receipts are attributed
  some other way.
- **An intent Relay's wrapper caught.** The wrapper's transaction succeeds
  even when the intent fails, logging the failure event with the revert
  data. Since the receipt carries only our intent, that failure is ours:
  every leg is rejected with `intent failed: <error>`, decoded like a revert
  (for example `intent failed: InsufficientBalance()` when the account lacks
  the funds an order reserves). A failed intent's market records were rolled
  back with it.
- `transaction succeeded without a result for this order` remains for a
  successful receipt with no record for one op and no wrapper failure; it
  should not occur.

## Failures

| Case | What the venue does |
| --- | --- |
| Relay refuses with `RATE_LIMITED` or another retryable code | Resends the same signed intent under a new request ID, up to 3 times, within its deadline |
| The connection to Relay could not be set up (`CONNECT`: TCP or TLS failed, so Relay saw nothing) | Resends the same signed intent under a new request ID after 100 ms, up to 3 times, within its deadline |
| Relay says the token is invalid | Logs in again once and resends |
| Relay cannot tell whether it broadcast (`BROADCAST_RESULT_UNKNOWN`) | Polls the candidate transaction |
| No reply after the request may have been sent (`TRANSPORT`: timeout, dropped connection, unreadable reply; or a non-JSON error, `HTTP_ERROR`) | The key's worker waits out the intent's deadline and reads from the chain whether it ran ([Lost Replies](#lost-replies)): if so, the call is answered from that transaction's receipt; if not, every leg is rejected. Fatal only if the chain cannot tell |
| Any other refusal | Fatal for the strategy; the worker keeps running so shutdown cancels still go out |
| No receipt within 30 s | Fatal; the key's worker moves on |
| A receipt with more than one wrapper outcome event | Fatal; no events from it |
| `StaleAuthorizationEpoch`, reverted or caught by Relay's wrapper | Fatal with a restart message |
| Any other intent failure caught by Relay's wrapper | Every leg rejected with `intent failed: <error>` |

## Lost Replies

- A send with no reply from Relay once the request may have reached it is
  ambiguous: Relay may have broadcast the intent. Resending could land it
  twice (see below), so the key's worker settles it from the chain instead
  (`lost_intent.rs`).
- It waits until the intent's deadline plus 2 s for block time has passed on
  this host's clock. The other keys keep sending.
- That clock is not proof. A node behind the chain may not yet have the block
  the intent landed in, and would read as if it never ran. So the worker
  then reads the node's `finalized` block until one is stamped strictly
  after the deadline (up to 10 s more), and pins every read below to that
  block. It holds every block the intent could have landed in, and a
  load-balanced node that lacks it errors rather than answering from an
  older view.
- It reads the trading wallet's `lastSeenOrderNonce` at that block:
  - Below the intent's nonce: it never ran. Every leg is rejected with
    `Relay reply lost; the intent expired without running`, and its slots
    settle as before. An intent that ran and failed rolls its nonce back with
    it, so it reads the same, which is right: it changed nothing.
  - Otherwise: the wallet logs each intent it runs, with
    `(market, clientOrderId, nonce)` as data (topic `0xb297136c…`, read from
    mainnet receipts). The worker finds the log with the intent's nonce and
    `clientOrderId` in the 300 blocks up to that block and polls that
    transaction's receipt, which answers the call as usual.
- If none of that settles it (no finalized block past the deadline within
  10 s, a used nonce with no such log, or a failed read), it is fatal, as
  before, and the [shutdown sweep](#shutdown-sweep) cleans up.
- The key sends nothing else meanwhile, so its next intent cannot land
  first. That is usually about 12 s. On a lagging or slow node it can reach
  about 22 s plus the reads, each capped at 5 s.

## Shutdown Sweep

- A refusal without a reply that the chain could not settle is ambiguous:
  Relay may already have broadcast the intent, so its order can rest with
  nothing tracking it, and the strategy's shutdown cancels never name it.
- Resending is no fix. Relay does not deduplicate intents (`clientOrderId` is
  not an idempotency key), so a resend can broadcast a second transaction.
  Whichever lands second fails with `NonceTooLow`, and if that is the one
  being polled, an order that rests reads as rejected.
- So graceful shutdown ends with a sweep, after the strategy's own cancels
  (and even if they failed):
  1. Close the signing gate every key's worker signs through. A call still
     queued is dropped unsigned.
  2. Wait until the latest deadline any key signed, plus 2 s for block
     time, has passed. After that, no intent of this run can still land.
  3. Cancel every occupied slot with the first key and read the slots again,
     as startup does (up to three rounds). Logs read `resting at shutdown`.
     A cancel Relay's wrapper caught fails the sweep (and startup) with its
     reason, such as `shutdown cancel 0x…: intent failed: <error>`.
- The wait is at most `KURU_RELAY_DEADLINE_SECS` (10 s) past the last
  signature, and usually less, since the shutdown cancels take time too.
- A process killed without a graceful shutdown skips the sweep; the next
  startup's cancels are the backstop, as before.
- Direct order entry has no sweep.

## Configuration

In the runtime config's `venue`:

| Field | Default | Meaning |
| --- | --- | --- |
| `order_entry` | `relay` | `relay`, or `direct` for the signer's own transactions |
| `account_id` | none | The owner's AccountCore account; validation requires it for `relay` |

In `secrets.env`:

| Variable | Default | Meaning |
| --- | --- | --- |
| `KURU2_ADDITIONAL_TRADING_KEYS` | none | Comma-separated extra trading keys for the same account |
| `KURU_RELAY_URL` | By chain | Relay base URL (mainnet for 143, testnet for 10143) |
| `KURU_RELAY_DEADLINE_SECS` | 10 | How long a signed intent stays valid |

## Code Map

| File | What it does |
| --- | --- |
| `mod.rs` | Builds packed and IOC calls, assigns slots |
| `slots.rs` | The slot map |
| `receipt.rs` | Reads a receipt into each leg's events |
| `intent.rs` | EIP-712 intents and their Relay payloads |
| `relay.rs` | Relay REST client and login |
| `relay_send.rs` | One worker per trading key, one intent in flight each |
| `lost_intent.rs` | Settles an intent whose Relay reply was lost from the chain |
| `shutdown.rs` | The signing gate and the shutdown sweep |
| `wallet.rs` | Deployments, delegation and AccountCore checks |
| `startup.rs` | Market reads, key setup, startup cancels |
| `onboard.rs` | `kuru2_onboard` |
