# Prod Strategy Architecture

## Contents

- [1. Scope](#1-scope)
- [2. Artifact Ownership](#2-artifact-ownership)
- [3. Runtime Startup](#3-runtime-startup)
- [4. Live Data Path](#4-live-data-path)
- [5. Threading Model](#5-threading-model)
- [6. Strategy Telemetry And Control](#6-strategy-telemetry-and-control)
- [7. Market Data Viewer](#7-market-data-viewer)
- [8. Order Submission And Receipt Polling](#8-order-submission-and-receipt-polling)
- [9. Risk And Shutdown Behavior](#9-risk-and-shutdown-behavior)
- [10. Post-Trade Records](#10-post-trade-records)
- [11. Operational Assumptions](#11-operational-assumptions)

## 1. Scope

A production strategy is a long-running live strategy runner process. It
consumes normalized market data from the live bus, runs the shared strategy
engine, sends orders through a venue adapter, publishes telemetry, accepts
operator controls, and writes post-trade records.

This document is about the production runtime architecture. It intentionally
stays above any one product, market, or strategy recipe. The current on-chain
venue implementation has venue-specific types and CLI mode names, but the main
architectural decisions are general: keep market-data processing deterministic,
keep blocking I/O off the core strategy loop, and make operator intervention
explicit.

## 2. Artifact Ownership

The core repo stores libraries, runtime code, tests, and reusable build helpers.
Team-specific production artifacts should live outside this repo in the owning
team repo.

Production deployment uses three separate artifact classes:

| Artifact | Contents | Notes |
| --- | --- | --- |
| `strategy.json` | Behavior-only strategy definition: feeds, signals, actors, PnL valuation, and drawdown defaults. | Shared by simulation, shadow live, and prod live. |
| `runtime.json` | Venue wiring, strategy id, post-trade output paths, and runtime limits. | Does not embed the strategy JSON and should not contain `strategy_path`. |
| `secrets.env` | RPC URLs, private key material, chain settings, and fee overrides. | Lives beside the deployed runtime artifacts on the host and is not a repo artifact. |

The bot CLI receives runtime and strategy files separately:

```sh
target/release/algo_mm_bot \
  --config /data/runtime/<strategy_slug>/runtime.json \
  --strategy /data/runtime/<strategy_slug>/strategy.json \
  --secrets-env /data/runtime/<strategy_slug>/secrets.env \
  --prod-strategy-id <id> \
  --kuru-live
```

Keeping `strategy.json` separate from `runtime.json` lets the same strategy
payload be used in simulation and production while leaving host paths, limits,
and secrets in the runtime layer.

## 3. Runtime Startup

Production startup begins in stopped mode by default:

```sh
target/release/algo_mm_bot ... --kuru-live
```

In stopped mode the process still connects to the live market-data bus, builds
the signal graph, publishes strategy telemetry, accepts control commands, and
can be inspected by the UI. It does not submit new orders until an operator
switches the strategy to `Normal`.

Pass `--start-running` only when the strategy should load directly in `Normal`
mode and begin sending orders immediately.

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

The main loop also drains pending control commands before blocking on the next
live bus message. This keeps operator commands serialized with strategy state
changes instead of mutating state concurrently from a control thread.

## 5. Threading Model

The live runner separates strategy work from blocking I/O.

| Worker | Responsibility |
| --- | --- |
| Main thread | Process market data, signals, actors, controls, and venue events. |
| Post-trade writer | Write JSONL and CSV records. |
| Status publisher | Serialize and publish telemetry, and append the strategy log file. |
| Control listener | Forward operator commands to the main thread. |
| Kuru signer | Assign nonces and sign transactions. |
| Kuru send workers | Send transactions concurrently and decode synchronous receipts. |
| Receipt poller | Resolve sends that did not return a receipt. |
| Gas-price worker | Refresh the cached gas price. |

The number of send workers varies with the number of in-flight transactions.
The current ceiling is 256 concurrent sends.
The runtime reports refusal at that ceiling as a fatal execution error.

Queues isolate the main loop from I/O:

| Queue | Capacity | Full-queue behavior |
| --- | ---: | --- |
| On-chain commands | `4096` | Return a venue error. |
| Strategy telemetry | `256` | Drop the status update or log batch. |
| Strategy controls | `16` | Reject the command. |
| Post-trade records | Runtime setting | Count the dropped record. |

See [Kuru transaction sending](../operations/shadow-live.md#kuru-transaction-sending)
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

Order actions, fills, rejects, and runtime errors are published as batches on:

```text
strategy.<strategy_id_token>.log
```

The same batches are appended to a file, one per run, so the record outlives
both the bus and the viewer. See
[the strategy log file](../operations/shadow-live.md#strategy-log-file).

The default subjects can be overridden with CLI flags, but the status payload
also includes the actual status and control subjects, the `prod_strategy_id`,
the strategy id, a session id, and a monotonically increasing sequence number.
The UI should use status freshness, session id, and sequence to determine
whether the strategy process is currently running and updating.

Status includes:

- Strategy mode, including internal paused modes.
- Position, PnL, drawdown, high-water mark, and drawdown parameters.
- PnL valuation validity and current fair value.
- Per-actor valuation name, fair value, and validity.
- Active strategy orders with client order id, venue order id, actor id,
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

The log subject carries batches of order actions, fills, rejects (with decoded
venue reasons), and runtime errors, shown in the Strategies tab's log viewer.

The viewer backend maintains its own `MarketDataEngine` state for ladders and
serves the browser UI over HTTP/SSE. Strategy telemetry is merged into that same
browser state so the operator can see market ladders, strategy mode, PnL,
position, drawdown, fair-value validity, active orders, status sequence, and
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

## 8. Order Submission And Receipt Polling

The on-chain execution path is the most venue-specific part of the current
architecture, but the core decision is general: transaction submission and
receipt polling are separated from the strategy loop.

The strategy loop enqueues order requests.
The Kuru signer assigns nonces and signs transactions.
Send workers call `eth_sendRawTransactionSync` concurrently.
A successful call returns the receipt.
The receipt poller handles uncertain sends after one resend.

The strategy loop does not wait for signing, RPC submission, or receipt polling.
Send errors, including nonce errors, report a fatal execution condition.
The signer stays available for shutdown cancels.

A replacement cycle can combine same-side cancels and post-only limit orders
in one `batchUpdate` transaction.
If the batch reverts, its old orders remain live.
The strategy retries the rolled-back cancels separately.
It holds new limit quotes on that side until the old orders reach terminal state.
Cancel-only cycles are not batched.

See [Kuru transaction sending](../operations/shadow-live.md#kuru-transaction-sending)
for the full behavior.

Transaction gas limits are fixed by action unless explicitly overridden by
environment:

| Action | Default gas limit |
| --- | ---: |
| Submit limit | `375000` |
| Submit IOC | `375000` |
| Cancel | `315000` |

The default path does not estimate gas before every action. This avoids a
per-order RPC round trip and gives a predictable bound for live submission.

The strategy config selects post-only behavior and the price-change mode.
The venue adapter converts order intents into chain calls.

For on-chain order-book venues, cancel requests have one extra local safety
check before the transaction is sent. The live runtime maintains a local set of
venue order ids from submit acknowledgements and order-level market data. Before
sending a cancel, it checks that the venue order id is still present in that
local view. If the order is already absent, the runtime suppresses the on-chain
cancel and emits an `Expired` order event so local order state stops trying to
cancel it.

The local set is intentionally optimistic on submit acknowledgement and then
corrected by market data. When an accepted submit response includes a venue
order id, the runtime adds that id immediately, even if the corresponding
order-level market-data add has not arrived yet. This lets an immediate
post-ack cancel go out normally. Later order-level market data removes the id
when the order's remaining size reaches zero because of a fill, cancel, or other
book removal.

This guard is deliberately separate from normal venue responses. If a cancel
transaction was already sent and later reverts because the order filled first,
the `CancelRejected` response is still written to post-trade responses for
action-response auditability. If the order manager has already marked the order
filled, that stale reject does not wake Actors, does not revive the order, and
does not count as a surprising cancel failure.

## 9. Risk And Shutdown Behavior

The strategy has five modes:

| Mode | Behavior |
| --- | --- |
| `Normal` | Actors may place, cancel, or update orders normally. |
| `ReducePosition` | New orders are allowed only when they reduce current position. Cancels remain allowed. |
| `NormalPaused` | Entered from `Normal` when the PnL valuation is invalid. Only cancels are allowed. |
| `ReducePositionPaused` | Entered from `ReducePosition` when the PnL valuation is invalid. Only cancels are allowed. |
| `Stopped` | Only cancels are allowed until an operator changes the mode. |

Drawdown logic compares current PnL to the high-water mark:

- `drawdown_reduce` moves the strategy into `ReducePosition`.
- `drawdown_shutdown` moves the strategy into `Stopped`.
- An invalid PnL valuation pauses the active mode until valuation validity
  resumes for the configured delay.

On fatal live errors, the bot attempts the normal shutdown routine before
returning the error. The current graceful shutdown path requests cancels for
open orders and polls venue events for up to `5s`, sleeping `250ms` between
polls. SIGINT and SIGTERM use the same graceful shutdown path.

Repeated applied cancel rejects are treated as a live safety condition for
on-chain order-book venues. If the same order receives three applied cancel
rejects, the bot starts graceful shutdown. If the same order reaches six applied
cancel rejects, the bot stops immediately instead of continuing to send more
cancels. Stale cancel rejects that arrive after the order is already terminal
are still logged as responses but are not counted for this escalation policy.

Applied submit rejects feed the live submit-reject policy before the rejected
order's Actor sees the order event. The default policy suppresses an immediate
retry of the same submit intent, rate-limits repeated rejects for the same
Actor/instrument/side, and moves the Strategy to `Stopped` after repeated
submit rejects for the same Actor/instrument. This prevents a bad quote or
venue-side constraint from causing a tight reject/resubmit loop.

Fatal execution errors include send failures and execution health-channel failures.
Nonce errors also trigger shutdown.
The signer refreshes nonce state for subsequent shutdown work.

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
