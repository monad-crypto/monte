# Rust architecture

Rust validates JSON and runs the trading system.
Python constructs configurations and analyzes output.
Rust does not depend on Python validation.

## Workspace ownership

See [Crate layout](../../crates/README.md) for all workspace members.

| Crate | Responsibility |
| --- | --- |
| `core` | Identifiers, timestamps, sides, and shared primitive types |
| `config` | JSON structures and configuration validation |
| `feed` | Aggregate and order-level book state |
| `signals` | Signal construction, dependencies, and callbacks |
| `engine` | Normalized updates, feed mutation, and packet/clock ordering |
| `actors` | Quoter and Aggressor decisions |
| `execution` | Requests, order events, and order management |
| `strategy` | Actor dispatch, positions, PnL, risk gates, and the runner |
| `simulator` | Historical order execution and queue models |
| `post_trade` | Action and fill records and output sinks |
| `venues` | Kuru and Crystal execution adapters |
| `market_data` | Venue schemas, parsers, replay readers, and live envelopes |
| `market_data_recorder` | Live recording entry points |
| `market_data_backfill` | Backfill and file-finalization entry points |
| `signal_sampling` | Sampling, lookaheads, CSV output, and trace output |
| `market_data_viewer` | Live browser viewer and strategy controls |
| `runtime` | Bot and simulation process assembly |

Core book prices and quantities use `f64`.
Timestamps use integer nanoseconds.
Venue adapters handle wire integers and order precision.
Do not assume that the shared runtime uses fixed-point arithmetic.

## Startup

1. Read the JSON files.
2. Validate object types, parameters, and references.
3. Construct feeds and signals.
4. Sort signal dependencies in topological order.
5. Construct the terminal consumer.
6. Open the data source and output sinks.
7. Process packets and clocks.

Missing signal references and dependency cycles are startup errors.
Python creates deterministic object IDs.
Rust uses those IDs as references.
Rust does not recompute the Python hash to verify each ID.

The bot accepts runtime and strategy files separately.
It inserts the strategy into `RuntimeConfig` before validation.
See [Config schema](../reference/config-schema.md).

## Market-data processing

`VenueEventLoop` orders packets against signal clocks and caller timer clocks.
Handlers define the work for signal sampling, simulation, or live execution.
`MarketDataEngine` owns persistent feeds and a `SignalGraph`.

A source update first changes feed state.
Subscribed signals then receive the source callback.
The runtime propagates signal value and validity changes in dependency order.
A multi-level book message produces one batch callback after all levels change.

The packet has three phases:

1. Process source updates.
2. Run pre-reset end-of-packet callbacks and terminal consumers.
3. Reset impulses and propagate cleanup changes.

Actors do not run during cleanup.
Signal sampling does not write sampler rows during cleanup.
See [Packet lifecycle](packet-lifecycle.md) for the exact order.
See [Callback structure](../concepts/callback-structure.md) when adding signals.

## Strategy and execution

`StrategyEngine` owns market-data processing, strategy state, and order management.
Actors return `OrderIntent`s.
Risk gates filter those intents.
`OrderManager` converts accepted intents into `OrderRequest`s.
`StrategyRunner` sends requests through `ExecutionVenue`.

The order manager applies venue events to local order state.
An applied fill updates positions before actors reevaluate orders.
All actors can react to the resulting local and projected position changes.
A stale response can remain in the response log without changing order state.

### Order states and modifies

| Status | Meaning |
| --- | --- |
| `PendingSubmit` | Sent; the venue has not acknowledged it. |
| `Resting`, `PartiallyFilled` | On the book. |
| `PendingCancel` | A cancel is in flight for a resting order. |
| `PendingSubmitAndCancel` | A cancel was sent before the submit's ack. |
| `Filled`, `Canceled`, `Rejected`, `Expired` | Terminal. |

An order has at most one action in flight. A venue that cancels by venue order
ID (Kuru, KURU2, Crystal) cannot cancel a `PendingSubmit` order, so actors see
`can_cancel_pending_submit = false` and decide again once the ack arrives;
nothing is queued.

A modify is a cancel of the parent plus a submit of a new order that names
it: the parent goes to `PendingCancel` and the new order to `PendingSubmit`.
The order manager has no modify state, so a cancel or another modify of either
order waits for the venue's answer like any other. Only the two ends know about
modifies: the Quoter asks for one (`price_change_mode: modify`) and the venue
decides how to send the resulting `ReplaceOrderRequest`.

| Venue | Replace sent as |
| --- | --- |
| Simulator | One modify at `modify_latency_to_md_ms`. |
| Crystal | One `replaceOrder` transaction; the new order keeps the parent's cloid. |
| Kuru, KURU2 | The cancel and the submit, in one atomic batch when the new order is post-only. |
| Shadow | Local cancel and submit acknowledgements. |

A venue with a native modify reports its outcome with `Replacement`, one
event per order:

| Outcome | Parent | New order |
| --- | --- | --- |
| Accepted | `CancelAccepted` | `Accepted` |
| Nothing changed | `CancelRejected` (`atomic cancel/replace batch reverted`) | `Rejected` |
| Parent canceled, new order did not rest | `CancelAccepted` | `Rejected` |
| Parent already left the book | none | `Rejected` (`replaced order already left the book`) |

A failed modify is a submit reject for the new order and a cancel reject for
the parent, which is resting again. The parent is not then cancelled on its
own, as a reverted Kuru cancel-and-submit batch's would be: the strategy asked
to move it, so its actor decides again whether to keep it. The parent's
rolled-back cancel does not count toward cancel-reject escalation, and a parent
that had already left the book does not count as a submit reject.

While a modify is in flight, both orders are listed, but short-position limits
count the pair as the larger of the two, since at most one ends up resting.

The strategy tracks positions by instrument.
Global position projectors convert those positions into actor-specific units.
PnL can use one mark signal or an instrument-to-mark-signal map.
See [Strategies](../concepts/strategies/README.md).

## Runtime modes

| Mode | Data source | Execution |
| --- | --- | --- |
| Signal sampling | Historical files | No actors or orders |
| Simulation | Historical files | Exchange simulator |
| Shadow live | Core NATS | Local acknowledgements without fills |
| Live | Core NATS | Signed transactions to the configured venue (Kuru or Crystal) |

Simulation supports multiple instruments and multiple independent strategy cases.
Batch cases share data decoding and signal evaluation.
Each case owns its order state and simulated liquidity.

Live modes start in `Stopped` unless `--initial-strategy-mode` says otherwise.
See [Production strategy architecture](prod-strategy-architecture.md).

## Risk states

| State | Allowed behavior |
| --- | --- |
| `Normal` | Submit, modify, and cancel within risk limits |
| `ReducePosition` | Reduce position and cancel orders |
| `NormalPaused` | Cancel orders while the PnL mark is invalid |
| `ReducePositionPaused` | Cancel orders while the PnL mark is invalid |
| `Stopped` | Cancel orders until an operator changes the mode |

The PnL monitor compares PnL with its high-water mark.
Drawdown can reduce risk or stop trading.
Invalid PnL mark pauses the active state.
A valid PnL mark must persist for the configured resume delay.
The default delay is 10 seconds.

Actor valuation validity and PnL mark validity are separate checks.
Do not assume that every feed silence automatically invalidates a signal.
See [PnL monitor](../concepts/strategies/pnl_monitor.md).

## Outputs and checks

Signal sampling writes CSV or a JSON viewer trace.
CSV cells are blank when a output signal is invalid.
There is no separate validity column for each signal.
HDF5 output is not implemented.

Simulation writes actions, responses, and states as CSV.
It prints summary JSON.
Python helpers return the parsed summary in `SimulationResult.summary`.
Save it explicitly if a result file is needed.
Live output can use JSONL, actions CSV, and responses CSV.
The asynchronous writer exposes dropped-record and write-error counters.

Use the checks in [CLI commands](../reference/cli-commands.md).
Follow [AGENTS.md](../../AGENTS.md) for fixture review and optimization requirements.
