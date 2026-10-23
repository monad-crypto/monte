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
| `venues` | Kuru, KURU2, Crystal, Perpl, and HelloTrade execution adapters |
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

Order states, modifies, and reject handling are described in
[Order Management](../concepts/order-management.md).

The strategy tracks positions by instrument.
Global position projectors convert those positions into actor-specific units.
PnL can use one mark signal or an instrument-to-mark-signal map.
See [Strategies](../concepts/strategies/README.md).

## Runtime modes

| Mode | Data source | Execution |
| --- | --- | --- |
| Signal sampling | Segments | No actors or orders |
| Simulation | Segments | Exchange simulator |
| Shadow live | Core NATS | Local acknowledgements without fills |
| Live | Core NATS | Signed orders to the configured venue (Kuru, KURU2, Crystal, Perpl, or HelloTrade) |

Simulation supports multiple instruments and multiple independent strategy cases.
Batch cases share data decoding and signal evaluation.
Each case owns its order state and simulated liquidity.

Live modes start in `Stopped` unless `--initial-strategy-mode` says otherwise.
See [Production strategy architecture](prod-strategy-architecture.md).

## Strategy modes

| `StrategyMode` | Allowed behavior |
| --- | --- |
| `Normal` | Submit, modify, and cancel within risk limits |
| `ReducePosition` | Reduce position and cancel orders |
| `NormalPaused` | Cancel orders while the PnL mark is invalid |
| `ReducePositionPaused` | Cancel orders while the PnL mark is invalid |
| `Stopped` | Cancel orders until an operator changes the mode |

The PnL monitor compares PnL with its high-water mark.
Drawdown can reduce risk or stop trading.
An invalid PnL mark pauses the active mode.
A valid PnL mark must persist for the configured resume delay.
The default delay is 10 seconds.

Actor valuation validity and PnL mark validity are separate checks.
Do not assume that every feed silence automatically invalidates a signal.
See [PnL monitor](../concepts/strategies/pnl_monitor.md).

## Outputs and checks

Signal sampling writes a sample table (CSV) or a JSON Signal Viewer trace.
CSV cells are blank when an output signal is invalid.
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
