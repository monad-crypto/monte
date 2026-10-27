# Prod Strategy Architecture

## Contents

- [1. Scope](#1-scope)
- [2. Artifact Ownership](#2-artifact-ownership)
- [3. Runtime Startup](#3-runtime-startup)
- [4. Live Data Path](#4-live-data-path)
- [5. Threading Model](#5-threading-model)
- [6. Strategy Telemetry And Control](#6-strategy-telemetry-and-control)
- [7. Market Data Viewer](#7-market-data-viewer)
- [8. Order Submission And Order Events](#8-order-submission-and-order-events)
- [9. Risk And Shutdown Behavior](#9-risk-and-shutdown-behavior)
- [10. Post-Trade Records](#10-post-trade-records)
- [11. Operational Assumptions](#11-operational-assumptions)

## 1. Scope

A production strategy is a long-running live strategy runner process. It
consumes normalized market data from the live bus, runs the shared strategy
engine, sends orders through a venue adapter, publishes telemetry, accepts
operator controls, and writes post-trade records.

This document is about the production runtime architecture. It intentionally
stays above any one product, market, or strategy recipe. The current venue
implementations have venue-specific types, but the main
architectural decisions are general: keep market-data processing deterministic,
keep blocking I/O off the core strategy loop, and make operator intervention
explicit.

## 2. Artifact Ownership

The core repo stores libraries, runtime code, tests, and reusable build helpers.
Team-specific production artifacts should live outside this repo in the owning
team repo; see [Tracking Production Strategies](../operations/strategy-repo.md).

Production deployment uses three separate artifact classes:

| Artifact | Contents | Notes |
| --- | --- | --- |
| `strategy.json` | Behavior-only strategy definition: feeds, signals, actors, PnL mark, and drawdown defaults. | Shared by simulation, shadow live, and prod live. |
| `runtime.json` | Venue wiring, strategy id, post-trade output paths, and runtime limits. | Does not embed the strategy JSON and should not contain `strategy_path`. |
| `secrets.env` | The RPC URL, the strategy's own `STRATEGY_PRIVATE_KEY`, chain settings, and fee overrides. | Lives beside the deployed runtime artifacts on the host and is not a repo artifact. |

The bot CLI receives runtime and strategy files separately:

```sh
target/release/algo_mm_bot \
  --config /data/runtime/<strategy_slug>/runtime.json \
  --strategy /data/runtime/<strategy_slug>/strategy.json \
  --secrets-env /data/runtime/<strategy_slug>/secrets.env \
  --prod-strategy-id <id> \
  --live
```

Keeping `strategy.json` separate from `runtime.json` lets the same strategy
payload be used in simulation and production while leaving host paths, limits,
and secrets in the runtime layer.

## 3. Runtime Startup

Production startup begins in stopped mode by default:

```sh
target/release/algo_mm_bot ... --live
```

In stopped mode the process still connects to the live market-data bus, builds
the signal graph, publishes strategy telemetry, accepts control commands, and
can be inspected by the UI. It does not submit new orders until an operator
switches the strategy to `Normal`.

Pass `--initial-strategy-mode normal` only when the strategy should load
directly in `Normal` mode and begin sending orders immediately.

This separates deployment and telemetry startup from the decision to trade.

## 4. Live Data Path

The live process subscribes to normalized market data subjects for every feed
needed by the strategy.

The main thread reads live bus messages, decodes the normalized market-data
envelope, and passes packets through `VenueEventLoop::live`. The live event loop
is the same packet ordering boundary used by historical strategy replay, so
live behavior stays close to simulation behavior.

After each packet, the strategy runner:

1. Updates feeds and dependent signals.
2. Runs actor decisions.
3. Enqueues any order requests to the venue.
4. Polls venue events without blocking on RPC work.
5. Publishes strategy status if the status interval has elapsed.

The main loop also drains pending control commands and venue events before
blocking on the next live bus message, so it takes them within 100 ms even
while the feed is quiet. This keeps operator commands, acks, and fills
serialized with strategy state changes instead of mutating state concurrently
from a control or venue thread.

## 5. Threading Model

The live runner separates strategy work from blocking I/O.

| Worker | Responsibility | Cadence |
| --- | --- | --- |
| Main thread | Process market data, signals, actors, controls, and venue events. | Each bus message; wakes after 100 ms of silence to take controls and venue events and check feed holds and shutdown. |
| Post-trade writer | Write JSONL and CSV records. | Each queued record. |
| Status publisher | Serialize and publish telemetry, and append the strategy log file. | Each queued message: a status at most every 250 ms unless one is forced, and a log batch per runtime step. While disconnected, each message tries one reconnect; if that fails, the message is dropped and the thread pauses 500 ms. |
| Control listener | Forward operator commands to the main thread. | Each command. If the connection drops, reconnects, retrying every 1 s until it succeeds. |
| Kuru signer | Kuru and KURU2: assign nonces and sign transactions. | Each order request. |
| Send workers | On-chain venues: send transactions concurrently and decode synchronous receipts. | One per transaction, alive at most 22 s (send, one resend, slack). |
| Receipt poller | Kuru and KURU2: resolve sends that did not return a receipt. | Every 50 ms while a send is unresolved; gives up after 30 s. |
| Order-entry worker (`<venue>-oe`) | Crystal, Perpl, and HelloTrade: run the venue's order-entry client, so the main thread only enqueues requests and drains events. Crystal and Perpl sign here and poll the chain for this account's order events. Market data does not pass through it. | Each request. Crystal and Perpl also poll every 250 ms, at once after a send, and every 25 ms while behind. HelloTrade reads its websocket and sends a heartbeat every 10 s. |
| Gas-price worker | On-chain venues: refresh the cached gas price, unless both fees are fixed. | 1 s between fetches. |
| Wallet balances | Runs with a signing key: read the strategy wallet's balances for telemetry. | 30 s between reads. |

The number of send workers varies with the number of in-flight transactions.
The current ceiling is 256 concurrent sends.
The runtime reports refusal at that ceiling as a fatal execution error.

Queues isolate the main loop from I/O:

| Queue | Capacity | Full-queue behavior |
| --- | ---: | --- |
| Kuru commands | `4096` | Return a venue error. |
| Order-entry worker commands | `1024` | Return a venue error. |
| Strategy telemetry | `256` | Drop the status update or log batch. |
| Strategy controls | `16` | Reject the command. |
| Post-trade records | Runtime setting | Count the dropped record. |

See [Order Submission And Order Events](#8-order-submission-and-order-events)
for timeout, nonce, and retry behavior.

## 6. Strategy Telemetry And Control

Strategy status is published as JSON to:

```text
strategy.<strategy_id_token>.status
```

Control commands are received on:

```text
strategy.<strategy_id_token>.control
```

Venue acks, fills, rejects, and runtime errors are published as batches on:

```text
strategy.<strategy_id_token>.log
```

The same batches are appended to a file, one per run, so the record outlives
both the bus and the viewer. See
[the strategy log file](../operations/live-strategies.md#strategy-log-file).

The default subjects can be overridden with CLI flags, but the status payload
also includes the actual status and control subjects, the `prod_strategy_id`,
the strategy id, a session id, and a monotonically increasing sequence number.
The UI should use status freshness, session id, and sequence to determine
whether the strategy process is currently running and updating.

Status includes:

- Strategy mode, including internal paused modes.
- Per-instrument positions, PnL, drawdown, high-water mark, and drawdown
  parameters.
- PnL mark validity and current fair value.
- Per-actor valuation name, fair value, and validity.
- Active strategy orders with internal order ID, venue order ID, actor id,
  instrument, side, price, quantity, remaining quantity, filled quantity, fee,
  and status.

Control commands are deliberately narrower than telemetry. Operators may set
only:

- `Normal`
- `ReducePosition`
- `Stopped`

Internal paused modes, currently `NormalPaused` and `ReducePositionPaused`, are
visible in telemetry but are not directly settable from the UI.

Drawdown parameter changes are in-memory only. If an operator raises
`drawdown_reduce` or `drawdown_shutdown` and switches the strategy back to
`Normal`, that change is lost on restart unless the underlying strategy artifact
is regenerated. The high-water mark reset command is also runtime state, not a
config rewrite.

## 7. Market Data Viewer

The market data viewer is the primary operator UI for live strategy inspection
and control. It is a separate process from the strategy runner. It subscribes to
the same live market-data bus for order-book state and also subscribes to
strategy status and log subjects, by default:

```text
strategy.*.status
strategy.*.log
```

The log subject carries batches of venue acks, fills, rejects (with decoded
venue reasons), and runtime errors, shown in the Strategies tab's log viewer.

The viewer backend maintains its own `MarketDataEngine` state for ladders and
serves the browser UI over HTTP/SSE. Strategy telemetry is merged into that same
browser state so the operator can see market ladders, strategy mode, PnL,
per-instrument positions, drawdown, fair-value validity, active orders, status sequence, and
last-seen freshness in one place.

Controls from the browser are sent to the viewer backend through
`/strategy-control`. The backend then publishes a NATS request to the strategy's
control subject and waits for the strategy's response. The strategy itself
remains the source of truth: the viewer does not mutate strategy state directly,
and successful controls are reflected back through strategy status snapshots.

The viewer is intentionally outside the strategy hot path:

- If the viewer is down, the strategy can keep consuming market data and
  trading.
- If the strategy is down, the viewer can still show market data and mark
  strategy telemetry stale or offline.
- If the viewer restarts, it rebuilds its market ladders from fresh live data
  and waits for the next strategy status snapshot.

For details on running and exposing the viewer, see
[Market Data Viewer](../core-workflow/market-data-viewer.md).

## 8. Order Submission And Order Events

The on-chain execution path is the most venue-specific part of the current
architecture, but the core decision is general: transaction submission and
receipt polling are separated from the strategy loop. This section describes
the Kuru path. The live bot also trades KURU2, Crystal, and Perpl; see
[Running Live Strategies](../operations/live-strategies.md) for how their order
entry differs. Crystal and Perpl send and allocate nonces the same way, through
the shared `evm::sync_send`, but sign on their order-entry thread (`evm::transport`
and `evm::live`).

### Sending

The strategy loop puts each order request on a bounded command queue and does
not wait for signing, RPC submission, or receipts. A single signer thread
assigns nonces and signs in queue order. It then gives each transaction its own
thread for one `eth_sendRawTransactionSync` call, which returns the receipt once
the transaction's block executes. Sends run concurrently, up to 256 at once.

Because nonces are assigned in request order, transactions execute on chain in
the order the strategy issued them, even though the sends race each other to
the node.

A send that gets no answer is resent once and falls back to receipt polling; if
no receipt arrives within 30 s the transaction is reported unconfirmed and stops
the strategy, so a dead RPC endpoint surfaces instead of leaving every order
pending. Any other send error, including a nonce error, stops the strategy. A
send refused at the 256 ceiling also stops the strategy; reaching it means sends
have stopped completing. Because sends are concurrent, transactions signed after
the rejected one can still land during shutdown.

`rpc_submit_done_ts` is the receipt time. `chain_block_ts` and
`receipt_poll_start_ts` are set only for polled fallbacks.

### Nonces

The signer fetches the account's pending nonce once and counts locally from
there.

A rejected send leaves its nonce unused while later sends are already live at
higher nonces. The signer reuses that nonce for its next send rather than asking
the node: the node reports the unused nonce as next pending, so refetching would
hand out the live nonces a second time and one transaction of each colliding
pair would be dropped with no event. Only a nonce error, which means the chain
disagrees with the whole sequence, triggers a refetch. That path first waits up
to 22 s for in-flight sends to finish. The signer keeps running after fatal
errors so shutdown cancels can still be sent.

### Batched Replacements

When a strategy cycle replaces orders on one side, that side's cancels and
post-only limit orders go out as one `batchUpdate` transaction: the stale quote
is cancelled and its replacement placed atomically, for about 30% less gas than
separate transactions. If the batch reverts, for example because the
replacement would cross, its orders are rejected and that side's old quote stays
live. The strategy retries rolled-back cancels independently and holds new limit
quotes on that side until the old orders are canceled, filled, or expired.
Cancel-only cycles, such as shutdown, are not batched.

On prod on 2026-09-23, at 6 actions per 0.5 s, this cut median action-to-event
latency from 1,910 ms (send, then poll) to 301 ms (measured with
`cargo run --release -p algo-mm-venues --example kuru_tx_latency`).

### Gas

Transaction gas limits are fixed by action unless explicitly overridden by
environment:

| Action | Default gas limit |
| --- | ---: |
| Submit limit | `375000` |
| Submit IOC | `375000` |
| Cancel | `315000` |

A `batchUpdate` sizes its own limit from its number of cancels and submits.

The default path does not estimate gas before every action. This avoids a
per-order RPC round trip and gives a predictable bound for live submission.

The strategy config selects post-only behavior and the price-change mode.
The venue adapter converts order intents into chain calls.

### Order Events

| Event | Source |
| --- | --- |
| `Accepted` | The submit receipt's `OrderCreated` log, which carries the Kuru order id used as the venue order id. An IOC uses its transaction hash. |
| Taker fill | `Trade` logs in the submit receipt: IOC orders, or a limit order that crosses on arrival. |
| Passive (maker) fill | Kuru trade updates on the live market-data feed, matched to open orders by maker order id. |
| `Expired` | An IOC's unfilled remainder, from its receipt, or a cancel suppressed locally (below). |
| `CancelAccepted` | The cancel receipt, or the `OrdersCanceled` log of a `batchUpdate`. |
| `Rejected`, `CancelRejected` | A reverted receipt. See [Rejects](#rejects). |

There is no separate polling for fills. The live feed follows finalized blocks,
so a maker fill arrives about one finality lag after it executes, while receipts
arrive at execution. Simulation fills are also driven by market data, so live
and simulation share a fill source.

Receipt events reach the main thread over a channel. The main loop drains it
without blocking after every market-data packet and every control command, and
before each wait for the next message.

### Actions In Flight

Many actions can be in flight at once, across orders and sides. For one order
(see [Order Management](../concepts/order-management.md)):

- Kuru cancels by venue order id, so an order cannot be cancelled until its
  submit receipt has arrived. Actors see `can_cancel_pending_submit = false`
  and leave `PendingSubmit` orders alone.
- An order with a cancel in flight is not cancelled again.
- Kuru has no modify. A Quoter in `modify` mode sends a replace, which goes out
  as the old order's cancel and the new order's submit, batched as above when
  the new order is post-only. The new order is a pending submit until its
  receipt, so the Quoter waits for it before acting on that side again.

The Quoter's `price_change_mode` sets the per-side sequence; see
[Actors](../concepts/actors.md). In `submit_then_cancel` mode, a side waits for
its replacement's receipt before cancelling the stale quote, so both rest until
that cancel lands.

### Cancel Guard

For on-chain order-book venues, cancel requests have one extra local safety
check before the transaction is sent. The live runtime maintains a local set of
venue order ids from submit acknowledgements and order-level market data. Before
sending a cancel, it checks that the venue order id is still present in that
local view. If the order is already absent, the runtime suppresses the on-chain
cancel and emits an `Expired` order event so local order state stops trying to
cancel it.

The local set is intentionally optimistic on submit acknowledgement and then
corrected by market data. When an accepted submit response includes a venue
order id, the runtime adds that id immediately. The receipt normally arrives
before the order appears in finalized market data, so this is what lets an
immediate post-ack cancel go out. Later order-level market data removes the id
when the order's remaining size reaches zero because of a fill, cancel, or other
book removal. Book snapshots never change the set: market data lags our
receipts, so a snapshot can predate an order a receipt has already confirmed,
and dropping it would expire the cancel locally and leave the order resting on
chain.

The live runtime seeds each order-by-order feed from the first book snapshot its
recorder publishes, and then follows incremental updates. The recorder's later
once-a-minute book snapshots are dropped rather than used to resync; a missed
message holds the feed invalid instead (see
[Gapped](feed-validity.md#gapped)). Venue snapshots are always applied:
Binance, for one, sends every book update as a venue snapshot. The live message
marks a recorder's book snapshot with `"recorder": true`.

This guard is deliberately separate from normal venue responses. If a cancel
transaction was already sent and later reverts because the order filled first,
the `CancelRejected` response is still written to post-trade responses for
action-response auditability. If the order manager has already marked the order
filled, that stale reject does not wake Actors, does not revive the order, and
does not count as a surprising cancel failure.

### Rejects

A submit is rejected (`Rejected`) when:

- Its transaction reverts. The reason is decoded with `debug_traceTransaction`
  against Kuru's errors: for example `PostOnlyError()` (the post-only order
  would cross, usually because the local book was behind the chain),
  `PriceError()`, `TickSizeError()`, `SizeError()`, `InsufficientBalance()`,
  `MarketStateError()`, or the tracer's own error such as `out of gas`.
- A limit order's transaction succeeds without an `OrderCreated` log or a fill.
- The `batchUpdate` it was part of reverts. Every submit leg is rejected with
  the batch's revert reason.

A cancel is rejected (`CancelRejected`) when:

- Its transaction reverts, usually with `OrderAlreadyFilledOrCancelled()`
  because a fill landed first.
- In a `batchUpdate`, the order was already filled (`order already filled`).
- Its `batchUpdate` reverts (`atomic cancel/replace batch reverted`).

Revert tracing is bounded at 2 s and delays the reject event by up to that
long. If it fails, the reason stays `transaction reverted`.

Problems caught before the chain are not reject events. Local order checks and
RPC send errors stop the strategy; see
[Fatal Errors](#fatal-errors).

## 9. Risk And Shutdown Behavior

The strategy has five modes:

| Mode | Behavior |
| --- | --- |
| `Normal` | Actors may place, cancel, or update orders normally. |
| `ReducePosition` | New orders are allowed only when they reduce current position. Cancels remain allowed. |
| `NormalPaused` | Entered from `Normal` when the PnL mark is invalid. Only cancels are allowed. |
| `ReducePositionPaused` | Entered from `ReducePosition` when the PnL mark is invalid. Only cancels are allowed. |
| `Stopped` | Only cancels are allowed until an operator changes the mode. |

In the cancel-only modes, Quoters cancel their resting orders.

Drawdown logic compares current PnL to the high-water mark:

- `drawdown_reduce` moves the strategy into `ReducePosition`.
- `drawdown_shutdown` moves the strategy into `Stopped`.
- An invalid PnL mark pauses the active mode until PnL mark validity
  resumes for the configured delay.

### Submit Rejects

Applied submit rejects feed the live submit-reject policy before the rejected
order's Actor sees the order event. This prevents a bad quote or venue-side
constraint from causing a tight reject/resubmit loop:

| Rejects | Within | Effect |
| --- | --- | --- |
| 1 | — | The identical intent (actor, instrument, side, order type, price, quantity) is blocked for 5 s. |
| 3 for one actor, instrument, and side | 10 s | That side is blocked for 30 s. |
| 6 for one actor and instrument | 10 s | The strategy moves to `Stopped`. |

Submit rejects never end the process. After the policy stops the strategy, it
keeps running and cancels its orders until an operator sets a mode. Submit legs
of a reverted `batchUpdate` count, and so does the new order of a modify that
was rejected; the same cooldowns also hold back a matching modify. A modify of an order that had already left the book is not
counted (`replaced order already left the book`).

### Cancel Rejects

Repeated applied cancel rejects are treated as a live safety condition for
on-chain order-book venues. If the same order receives three applied cancel
rejects, the bot starts graceful shutdown. If the same order reaches six applied
cancel rejects, the bot stops immediately instead of continuing to send more
cancels. The count for an order clears when it is cancelled, expires, or is
rejected.

Batch rollbacks are not counted, including the old order of a modify that
changed nothing. Stale cancel rejects that arrive after the
order is already terminal are still logged as responses but are not counted. A
batch leg rejected as `order already filled` counts unless the fill from market
data was applied first.

### Fatal Errors

These stop the strategy on the first occurrence, through graceful shutdown:

- An RPC send error other than a timeout, including nonce errors.
- A transaction still unconfirmed 30 s after its send.
- A send refused because 256 are already in flight.
- A full venue command queue.
- A failed local order check: a non-positive price or quantity, the
  `runtime.json` order guardrails, or a price or size too large for the
  contract call.
- An order event the order manager cannot apply.
- A failed control command.
- A failure of the execution health channel.

SIGINT and SIGTERM also use graceful shutdown. A NATS read error ends the
process without it.

### Graceful Shutdown

Graceful shutdown sets the strategy to `Stopped` and requests cancels for every
open order the venue can cancel (on Kuru, every one that has a venue order id).
It polls venue events every `250ms` for up to the venue's shutdown grace and
repeats the cancel requests each time, so orders whose submit receipts arrive
during shutdown are cancelled too. It does not read market data. The grace is
`5s` on Kuru and KURU2; Crystal (`30s`) and HelloTrade (`10s`) take it from
`shutdown_grace_secs`.

It ends when no orders are open or when the grace runs out, whichever comes
first. Orders
still open at that point stay on the book. A new process does not learn about
orders from an earlier run, so after any stop other than a clean graceful
shutdown, check the account's resting orders on the book and cancel any the bot
does not know about.

## 10. Post-Trade Records

Post-trade output is treated as runtime data, not strategy definition data.
The runtime config names the JSONL, actions CSV, responses CSV, and async queue
capacity.

The post-trade writer is intentionally off-thread. The main status line includes
post-trade counters:

```text
post_trade_enqueued
post_trade_dropped_full
post_trade_dropped_disconnected
post_trade_write_errors
```

These counters matter operationally because a slow or broken disk should be
visible without silently stalling the strategy loop.

## 11. Operational Assumptions

Current assumptions:

- Security on strategy control subjects is not solved in this layer yet.
- The UI is an operator surface, not the source of truth for strategy state.
  The strategy process owns mode, drawdown parameters, high-water mark, active
  orders, and telemetry sequence.
- Strategy status should be considered stale if no fresh status has arrived
  within the UI's configured heartbeat window.
- The live market-data publisher and live bus are external dependencies. If the
  bus stops delivering market data, the strategy process stays alive but stops
  receiving packets.
- Production changes to strategy behavior should be made by regenerating and
  redeploying `strategy.json`, not by editing live runtime state.
