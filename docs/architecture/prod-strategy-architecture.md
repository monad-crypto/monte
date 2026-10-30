# Prod Strategy Architecture

How the live strategy process (`algo_mm_bot --live`) works: startup, data path,
threads, telemetry and control, order submission, risk, and shutdown. For how
to run it, see [Running Live Strategies](../operations/live-strategies.md).

## Contents

- [Overview](#overview)
- [Artifacts](#artifacts)
- [Startup](#startup)
- [Live Data Path](#live-data-path)
- [Threading Model](#threading-model)
- [Telemetry And Control](#telemetry-and-control)
- [LiveViewer](#liveviewer)
- [Order Submission And Order Events](#order-submission-and-order-events)
- [Risk And Shutdown Behavior](#risk-and-shutdown-behavior)
- [Post-Trade Records](#post-trade-records)
- [Operational Assumptions](#operational-assumptions)

## Overview

A production strategy is one long-running process that consumes the live
stream (NATS), runs the same Engine, signal graph, and actors as strategy
simulation, sends orders through a venue adapter, publishes telemetry, accepts
operator controls, and writes post-trade records. Live packets go through the
same ordering boundary as replay; all blocking I/O (signing, sends, receipts,
disk, telemetry) runs off the strategy loop behind bounded queues; and only an
operator command or a risk rule changes the mode.

## Artifacts

Production artifacts belong in the owning team's repo; see
[Tracking Production Strategies](../operations/strategy-repo.md).

| Artifact | Contents | Notes |
| --- | --- | --- |
| `strategy.json` | Behavior only: feeds, signals, actors, PnL mark, drawdown defaults. | Shared by simulation, shadow live, and live. Its canonical JSON hash is the strategy identity across runs. |
| `runtime.json` | Venue wiring, strategy id, post-trade output paths, tick size, runtime limits and order guardrails. | Does not embed the strategy and must not contain `strategy_path`. |
| `secrets.env` | `STRATEGY_PRIVATE_KEY`, RPC URL, chain settings, fee overrides. | Host-local, never in a repo. |

The bot takes each separately:

```sh
target/release/algo_mm_bot \
  --config /data/runtime/<strategy_slug>/runtime.json \
  --strategy /data/runtime/<strategy_slug>/strategy.json \
  --secrets-env /data/runtime/<strategy_slug>/secrets.env \
  --prod-strategy-id <id> \
  --live
```

## Startup

- The strategy loads in `Stopped`: it reads the live stream, publishes
  telemetry, and accepts controls, but sends no new orders until an operator
  sets `Normal`.
- `--initial-strategy-mode normal` loads straight into `Normal` and trades
  immediately.
- Venue startup checks (resting orders, account position, market parameters)
  are per venue; see
  [Running Live Strategies](../operations/live-strategies.md#live-mode).

## Live Data Path

The process subscribes to the live stream subject for every instrument in the
strategy's feeds. The main thread decodes each envelope and passes packets
through `VenueEventLoop::live`, the same packet ordering boundary replay uses.
After each packet the runner:

1. Updates feeds and dependent signals.
2. Runs actor decisions.
3. Enqueues any order requests to the venue.
4. Polls venue events without blocking on RPC work.
5. Publishes strategy status if the status interval has elapsed.

Before blocking on the next message, the main loop drains pending control
commands and venue events (within 100 ms on a quiet feed); no other thread
mutates strategy state.

Book seeding for order-by-order feeds:

- Each feed is seeded from the first book snapshot its recorder publishes
  (marked `"recorder": true`), then follows incremental updates.
- Later once-a-minute book snapshots are dropped, not used to resync; a missed
  message holds the feed invalid instead (see
  [Gapped](feed-validity.md#gapped)).
- Venue snapshots are always applied.

## Threading Model

| Worker | Responsibility | Cadence |
| --- | --- | --- |
| Main thread | Market data, signals, actors, controls, and venue events. | Each bus message; wakes after 100 ms of silence. |
| Post-trade writer | Write JSONL and CSV records. | Each queued record. |
| Status publisher | Publish telemetry; append the strategy log file. | Status at most every 250 ms unless forced; a log batch per runtime step. |
| Control listener | Forward operator commands to the main thread. | Each command; reconnects every 1 s. |
| Kuru signer | Kuru and KURU2: assign nonces and sign. | Each order request. |
| Send workers | On-chain venues: send transactions and decode synchronous receipts. | One per transaction, at most 22 s; at most 256 at once. |
| Receipt poller | Kuru and KURU2: resolve sends that returned no receipt. | Every 50 ms while unresolved; gives up after 30 s. |
| Order-entry worker (`<venue>-oe`) | Crystal, Perpl, HelloTrade: run the venue's order-entry client; Crystal and Perpl sign here and poll the chain for this account's order events. | Each request; Crystal and Perpl also poll every 250 ms. |
| Gas-price worker | On-chain venues: refresh the cached gas price, unless both fees are fixed. | 1 s. |
| Wallet balances | With a signing key: read wallet balances for telemetry. | 30 s. |

| Queue | Capacity | When full |
| --- | ---: | --- |
| Kuru commands | `4096` | Venue error. |
| Order-entry worker commands | `1024` | Venue error. |
| Strategy telemetry | `256` | Drop the status update or log batch. |
| Strategy controls | `16` | Reject the command. |
| Post-trade records | Runtime setting | Count the dropped record. |

## Telemetry And Control

| Subject | Direction | Payload |
| --- | --- | --- |
| `strategy.<strategy_id_token>.status` | Published | Status JSON. |
| `strategy.<strategy_id_token>.control` | Received | Operator commands. |
| `strategy.<strategy_id_token>.log` | Published | Batches of venue acks, fills, rejects, and runtime errors. |

- Log batches are also appended to
  [the strategy log file](../operations/live-strategies.md#strategy-log-file).
- CLI flags can override subjects. Status carries mode, positions, PnL,
  drawdown, fair-value validity, and active orders, plus the actual subjects, a
  session id, and a monotonically increasing sequence, which the UI uses to
  tell whether the process is live.

Controls:

- Operators may set only `Normal`, `ReducePosition`, or `Stopped`. The paused
  modes (`NormalPaused`, `ReducePositionPaused`) show in telemetry but cannot
  be set.
- Drawdown parameter changes and the high-water mark reset are in-memory only:
  a raised `drawdown_reduce` or `drawdown_shutdown` is lost on restart unless
  the strategy artifact is regenerated.

## LiveViewer

[LiveViewer](../core-workflow/live-viewer.md) is a separate process: it keeps
its own book state from the live stream, subscribes to `strategy.*.status` and
`strategy.*.log`, and serves the browser over HTTP/SSE.

- Controls go browser -> `/strategy-control` -> a NATS request on the
  strategy's control subject. The viewer never mutates strategy state; a
  successful control shows up in the next status.
- It is outside the hot path: if it is down the strategy keeps trading.

## Order Submission And Order Events

Submission and receipt handling are separated from the strategy loop. This
section describes the Kuru path (KURU2 shares it). Crystal and Perpl send and
allocate nonces the same way, through `evm::sync_send`, but sign on their
order-entry thread. For per-venue differences, see
[Venues](../operations/live-strategies.md#venues).

### Sending

- The strategy loop puts each order request on a bounded command queue and
  does not wait for signing, submission, or receipts.
- One signer thread assigns nonces and signs in queue order, then gives each
  transaction its own thread for one `eth_sendRawTransactionSync` call, which
  returns the receipt once the block executes. Up to 256 sends run
  concurrently.
- Nonces follow request order, so transactions execute in issue order.
- A send with no answer is resent once and falls back to receipt polling. No
  receipt within 30 s: the transaction is reported unconfirmed and the strategy
  stops.
- Any other send error, including a nonce error, stops the strategy, as does a
  send refused at the 256 ceiling. Transactions signed after the failed one can
  still land during shutdown.
- `rpc_submit_done_ts` is the receipt time. `chain_block_ts` and
  `receipt_poll_start_ts` are set only for polled fallbacks.

### Nonces

- The signer fetches the account's pending nonce once and counts locally.
- A rejected send's nonce is reused for the next send instead of refetched: the
  node would report it as next pending and a refetch would reissue live nonces,
  silently dropping one of each colliding pair.
- Only a nonce error triggers a refetch, after waiting up to 22 s for in-flight
  sends to finish.
- The signer keeps running after fatal errors so shutdown cancels can be sent.

### Batched Replacements

- When a cycle replaces orders on one side, that side's cancels and post-only
  limit orders go out as one `batchUpdate`, cancelling the stale quote and
  placing its replacement atomically.
- If the batch reverts, its orders are rejected and the old quote stays live;
  the strategy retries rolled-back cancels alone and holds new limit quotes on
  that side until the old orders are gone.
- Cancel-only cycles, such as shutdown, are not batched.

### Gas

- Gas limits are fixed per action (overridable by environment), with no
  per-action estimate; a `batchUpdate` sizes its limit from its number of
  cancels and submits. Per-venue values are in the
  [venue table](../operations/live-strategies.md#venues).

### Order Events

| Event | Source |
| --- | --- |
| `Accepted` | The submit receipt's `OrderCreated` log, whose Kuru order id is the venue order id. An IOC uses its transaction hash. |
| Taker fill | `Trade` logs in the submit receipt: IOC orders, or a limit order that crosses on arrival. |
| Passive (maker) fill | Kuru trade updates on the live stream, matched by maker order id. |
| `Expired` | An IOC's unfilled remainder, or a cancel suppressed by the [cancel guard](#cancel-guard). |
| `CancelAccepted` | The cancel receipt, or the `OrdersCanceled` log of a `batchUpdate`. |
| `Rejected`, `CancelRejected` | A reverted receipt. See [Rejects](#rejects). |

- There is no separate fill polling: the live stream follows finalized blocks,
  so a maker fill arrives about one finality lag after execution, while
  receipts arrive at execution.

### Actions In Flight

Many actions can be in flight at once. For one order (see
[Order Management](../concepts/order-management.md)):

- Kuru cancels by venue order id, so an order cannot be cancelled until its
  submit receipt arrives (`can_cancel_pending_submit = false`).
- An order with a cancel in flight is not cancelled again.
- Kuru has no modify: `modify` mode sends a cancel plus submit (batched when
  post-only) and waits for the new order's receipt before acting on that side
  again. In `submit_then_cancel` mode (see [Actors](../concepts/actors.md)), a
  side waits for its replacement's receipt before cancelling the stale quote.

### Cancel Guard

On-chain order-book venues check each cancel locally before sending it:

- The runtime keeps a set of live venue order ids: an accepted submit adds its
  id immediately, and order-level market data removes it when remaining size
  reaches zero. A cancel for an id not in the set is suppressed and an
  `Expired` event emitted.
- Book snapshots never change the set: they can predate an order a receipt
  already confirmed, and dropping it would leave the order resting on chain.
- A sent cancel that reverts because the order filled first is still recorded
  as `CancelRejected`, but if the order is already marked filled it does not
  wake Actors, revive the order, or count toward the cancel-reject policy.

### Rejects

A submit is `Rejected` when:

- its transaction reverts. The reason is decoded with
  `debug_traceTransaction` against Kuru's errors, for example
  `PostOnlyError()` (would cross, usually because the local book was behind the
  chain), `TickSizeError()`, `InsufficientBalance()`, or `out of gas`;
- a limit order's transaction succeeds without an `OrderCreated` log or a fill;
- its `batchUpdate` reverts: every submit leg is rejected with the batch's
  revert reason.

A cancel is `CancelRejected` when:

- its transaction reverts, usually `OrderAlreadyFilledOrCancelled()`;
- in a `batchUpdate`, the order was already filled (`order already filled`);
- its `batchUpdate` reverts (`atomic cancel/replace batch reverted`).

Revert tracing is bounded at 2 s, else the reason is `transaction reverted`.
Problems caught before the chain (local order checks,
RPC send errors) are not reject events: they stop the strategy; see
[Fatal Errors](#fatal-errors).

## Risk And Shutdown Behavior

| Mode | Behavior |
| --- | --- |
| `Normal` | Actors place, cancel, and update orders normally. |
| `ReducePosition` | New orders only if they reduce position. Cancels allowed. |
| `NormalPaused` | Entered from `Normal` when the PnL mark is invalid. Cancels only. |
| `ReducePositionPaused` | Entered from `ReducePosition` when the PnL mark is invalid. Cancels only. |
| `Stopped` | Cancels only, until an operator changes the mode. |

- In the cancel-only modes, Quoters cancel their resting orders.
- Drawdown compares current PnL to the high-water mark: `drawdown_reduce`
  moves to `ReducePosition`, `drawdown_shutdown` to `Stopped`.
- An invalid PnL mark pauses the active mode until the mark is valid again for
  the configured delay.

### Submit Rejects

Applied submit rejects feed this policy before the Actor sees the event, to
prevent a tight reject/resubmit loop:

| Rejects | Within | Effect |
| --- | --- | --- |
| 1 | — | The identical intent (actor, instrument, side, order type, price, quantity) is blocked for 5 s. |
| 3 for one actor, instrument, and side | 10 s | That side is blocked for 30 s. |
| 6 for one actor and instrument | 10 s | The strategy moves to `Stopped`. |

- Submit rejects never end the process: after a stop it keeps running and
  cancels its orders until an operator sets a mode.
- Counted: submit legs of a reverted `batchUpdate`, and the new order of a
  rejected modify. The cooldowns also hold back a matching modify.
- Not counted: a modify of an order that had already left the book
  (`replaced order already left the book`).

### Cancel Rejects

For on-chain order-book venues, applied cancel rejects on one order:

- 3: graceful shutdown.
- 6: stop immediately rather than send more cancels.
- The count clears when the order is cancelled, expires, or is rejected.
- Not counted: batch rollbacks (including the old order of a no-op modify) and
  stale cancel rejects after the order is terminal.
- A batch leg rejected as `order already filled` counts, unless the fill from
  market data was applied first.

### Fatal Errors

These stop the strategy on first occurrence, through graceful shutdown:

- an RPC send error other than a timeout, including nonce errors;
- a transaction still unconfirmed 30 s after its send;
- a send refused because 256 are already in flight;
- a full venue command queue;
- a failed local order check: non-positive price or quantity, the
  `runtime.json` order guardrails, or a price or size too large for the
  contract call;
- an order event the order manager cannot apply;
- a failed control command;
- a failure of the execution health channel.

SIGINT and SIGTERM also shut down gracefully. A NATS read error ends the
process without graceful shutdown.

### Graceful Shutdown

- Sets the strategy to `Stopped` and requests cancels for every open order the
  venue can cancel (on Kuru, every one with a venue order id).
- Polls venue events every `250ms` for up to the venue's shutdown grace,
  repeating the cancels each time, so orders whose submit receipts arrive
  during shutdown are cancelled too. It does not read market data.
- Grace: `5s` on Kuru and KURU2; Crystal (`30s`), Perpl (`30s`), and HelloTrade
  (`10s`) take it from `shutdown_grace_secs`.
- Ends when no orders are open or the grace runs out. Orders still open stay
  on the book.
- A new process does not learn about orders from an earlier run. KURU2,
  Crystal, Perpl, and HelloTrade cancel them at startup
  ([Orders Resting At Startup](../operations/live-strategies.md#orders-resting-at-startup));
  on Kuru, after any stop other than a clean graceful shutdown, check the
  account's resting orders and cancel any the bot does not know about.

## Post-Trade Records

- `runtime.json` names the JSONL, actions CSV, responses CSV, and async queue
  capacity.
- The writer is off-thread, so a slow or broken disk shows up in counters on
  the main status line instead of stalling the loop: `post_trade_enqueued`,
  `post_trade_dropped_full`, `post_trade_dropped_disconnected`, and
  `post_trade_write_errors`.

## Operational Assumptions

- Strategy control subjects are not access-controlled in this layer.
- If the live stream stops, the strategy process stays alive but receives no
  packets.
- Change strategy behavior by regenerating and redeploying `strategy.json`,
  not by editing live runtime state.
