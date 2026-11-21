# System Overview

How the system fits together, from venue data to orders and sample tables.
Read this first; other docs go deeper on each piece.

## Contents

- [Processes](#processes)
- [Flow](#flow)
- [Components](#components)
- [Packet Lifecycle In Brief](#packet-lifecycle-in-brief)
- [Crates](#crates)
- [Runtime Modes](#runtime-modes)
- [Replay Vs Live](#replay-vs-live)
- [Startup](#startup)
- [Outputs](#outputs)
- [Storage And Research](#storage-and-research)

## Processes

Rust runs market-data processing, signals, strategies, and simulation. Python
builds JSON configs, launches the Rust binaries, reads their outputs, and fits
models; the JSON is the contract between them (see
[Object Configuration](object-configuration.md)).

| Process | Input | Output |
| --- | --- | --- |
| Recorder | Venue WebSocket, RPC, or market-data API | Segments (Avro) and the live stream on NATS |
| Backfill | Historical API or chain logs | Segments for replay |
| `signal_sampling` | Segments and a signal sampling spec | Sample table (`samples.csv`) or a Signal Viewer trace |
| `strategy_simulation` | Segments, strategy JSON, and simulation JSON | Actions, responses, states, and summary JSON |
| `algo_mm_bot` | Live stream, runtime JSON, and strategy JSON | Order requests, post-trade records, and strategy status |
| `live_viewer` | Live market data and strategy status from NATS | Browser order books and strategy controls |
| Spool ingest (`algo-mm-spool-ingest`) | Segment spool | Segment index (Postgres) |
| Upload job | Local segments and catalog state | Object-store segments |
| Data Dashboard | Segment index and hourly market stats tables | Coverage and statistics pages |

- Recording and the live stream currently run in the same recorder process. A
  separate durable-stream archiver is proposed work; see
  [Live deployment design](live-deployment-design.md).
- Service setup: [Deployment](../operations/deployment.md).

## Flow

Recording, backfill, signal sampling, strategy simulation, and live trading
share one normalized packet representation and one event-loop ordering, so
behavior matches across them.

```mermaid
flowchart TD
    LiveEx[Live venue streams] --> Recording[Recorder]
    HistEx[Historical APIs, chain logs] --> Backfill[Backfill]
    Recording --> Files[(Segments, Avro)]
    Recording --> NATS[(Core NATS live stream)]
    Backfill --> Files

    Files --> Reader[HistoricalMarketDataReader / HistoricalReplayRun]
    NATS --> Consumer[Live consumer]
    Reader --> Loop[VenueEventLoop]
    Consumer --> Loop

    Loop --> Engine[MarketDataEngine]
    Engine --> Feeds[Feed state]
    Engine --> Signals[SignalGraph]

    Signals --> Strategy[StrategyEngine: actors, risk, OrderManager]
    Signals --> SignalSampling[SignalSamplingProcess]

    Strategy --> Venue[ExecutionVenue]
    Venue --> Sim[Exchange simulator]
    Venue --> Live[Live venue adapter]
    SignalSampling --> CSV[(Sample table / Signal Viewer trace)]
```

## Components

In flow order:

- **Recorder**: subscribes to a venue, normalizes its messages, writes
  segments (Avro) for replay, and, when its live stream is enabled, publishes
  normalized envelopes to Core NATS.
- **Backfill**: writes the same segments a recorder would, from historical
  APIs and chain logs. Replay does not select strategy behavior by whether a
  segment was recorded live or backfilled, but book initialization still
  depends on the book snapshots and history available.
- **Packets and updates**: market data enters as `MarketDataPacket`s, each one
  or more normalized `MarketDataUpdate`s grouped by a source timestamp or
  transport boundary. Updates are level-based or order-based, with
  venue-specific detail where the venue exposes it. Each venue has its own
  venue parser in [`crates/market_data`](../../crates/market_data). Types:
  [Market Update Types](market-update-types.md).
- **Packet source**: both sources decode into the same packet types and
  convert venue quantities to underlying units (see
  [Instrument metadata](../reference/instrument-metadata.md)).
  - Replay: `HistoricalMarketDataReader` loads one instrument stream.
    `HistoricalReplayRun` merges streams by next packet timestamp, breaks ties
    by configured feed order, and preserves packet order within each stream.
  - Live: a consumer decodes envelopes from the live stream on Core NATS.
- **`VenueEventLoop`** (`algo_mm_engine`): orders packets against scheduled
  clock events and calls a mode-specific handler. It is venue-neutral and owns
  scheduling only, not domain logic (it knows nothing of Kuru, signal
  sampling, actors, or the simulator). It owns:
  - replay packet iteration, or live single-packet processing;
  - absolute `TimeClock` schedules parsed from signal configs;
  - optional caller timer clocks, identified by opaque tokens (signal sampling
    uses them for `ClockSampler`s);
  - handler deadlines (`EventLoopHandler::next_deadline_ns`), such as a paused
    strategy's PnL-mark resume.
- **`MarketDataEngine`** (the Engine): owns one `Feed` per declared instrument
  (aggregate or order-level book state) and the `SignalGraph`. It applies
  packets and clock events to Feeds and runs signal callbacks in topological
  order.
- **Terminal consumers**: sit at the end of the signal graph; nothing in the
  graph depends on their output.
  - **`StrategyEngine`**: owns actors, strategy state, positions, PnL/risk, and
    the `OrderManager`. Actors return `OrderIntent`s; risk gates and the
    strategy mode filter them; `OrderManager` turns accepted intents into
    `OrderRequest`s; `StrategyRunner` sends them through an `ExecutionVenue`
    (a live venue adapter or the exchange simulator).
  - **`SignalSamplingProcess`**: owns samplers, output columns, lookaheads,
    and output rows. Writes a sample whenever a sampler fires. Runs no actors
    and sends no orders.

Strategy and execution notes:

- `OrderManager` applies venue events to local order state. An applied fill
  updates positions before actors reevaluate, so all actors can react to the
  resulting local and projected position changes. A stale response can stay
  in the response log without changing order state. See
  [Order Management](../concepts/order-management.md).
- Positions are tracked per instrument; global position projectors convert
  them into actor-specific units. PnL uses one PnL mark signal or an
  instrument-to-mark-signal map. See
  [Strategies](../concepts/strategies/README.md).
- Strategy modes (`Normal`, `ReducePosition`, the `*Paused` variants,
  `Stopped`) are defined in
  [Strategy State Machine](../concepts/strategies/README.md#strategy-state-machine);
  drawdown and pause/resume rules in
  [PnL Monitor](../concepts/strategies/README.md#pnl-monitor).
- Actor valuation validity and PnL mark validity are separate checks. Do not
  assume that every feed silence automatically invalidates a signal.

Numeric types:

- Core book prices and quantities are `f64`; timestamps are integer
  nanoseconds. The shared runtime is not fixed-point.
- Venue adapters handle wire integers and order precision.

## Packet Lifecycle In Brief

For each packet, the Engine runs three phases; the exact callback order is in
[Packet Lifecycle](packet-lifecycle.md):

1. **Market updates**: each update is applied to its `Feed`, subscribed
   signals get the feed callback, then signal value and validity changes
   propagate once in dependency order. A multi-level book message is one
   callback after all its levels change. Strategy actors and market-update
   samplers observe the result.
2. **End of packet (EOP)**: pre-reset signals such as `Accumulator` observe
   packet-final values; then the terminal consumer acts on that state
   (actors may send orders; EOP samplers may write rows).
3. **After packet**: impulse signals such as `TradeAttrImpulse` reset and
   dependents recompute. Actors do not run and signal sampling writes no rows.

Around each timestamp `t`, `VenueEventLoop` delivers clock events strictly
before `t`, then all packets at `t`, then clock events at exactly `t`, so a
packet is complete before any clock event observes its state. A `TimeClock`
event runs the EOP and after-packet phases too.

## Crates

Full list: [Crate layout](../../crates/README.md).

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
| `venues` | Kuru (retired), KURU2, Crystal, Perpl, and HelloTrade execution adapters |
| `market_data` | Venue schemas, parsers, replay readers, and live envelopes |
| `market_data_recorder` | Live recording entry points |
| `market_data_backfill` | Backfill and file-finalization entry points |
| `signal_sampling` | Sampling, lookaheads, CSV output, and trace output |
| `live_viewer` | Live browser viewer and strategy controls |
| `runtime` | Bot and simulation process assembly |

## Runtime Modes

| Mode | Packet source | Terminal consumer | Execution |
| --- | --- | --- | --- |
| Signal sampling | Segments | `SignalSamplingProcess` | None |
| Strategy simulation | Segments | `StrategyEngine` | Exchange simulator |
| Shadow live | Core NATS | `StrategyEngine` | Local acknowledgements without fills |
| Live | Core NATS | `StrategyEngine` | Signed orders to the configured venue (KURU2, Crystal, Perpl, or HelloTrade; Kuru is retired) |

- Strategy simulation supports multiple instruments and multiple independent
  strategy cases. Batch cases share data decoding and signal evaluation; each
  case owns its order state and simulated liquidity.
- Live modes start in `Stopped` unless `--initial-strategy-mode` says
  otherwise. `--live` trades whichever venue the runtime config names. See
  [Running live strategies](../operations/live-strategies.md) and
  [Production strategy architecture](prod-strategy-architecture.md).

Each mode supplies its own `VenueEventLoop` handler:

- **Signal sampling**: applies packets to the Engine, advances lookaheads, and
  writes sample rows. Adds timer clocks for `ClockSampler`s.
- **Strategy simulation**: applies packets to the simulator and
  `StrategyRunner`, polls simulated order events, and records actions and
  responses.
- **Live**: sends packet and clock cycles into `StrategyRunner` and routes
  order requests through the live venue adapter.

## Replay Vs Live

Live uses the same Engine, signal graph, actors, and post-trade recording path
as replay. Only the packet source, the clock, and the execution venue differ.
Which clock each packet timestamp comes from, per venue type, is in
[Timestamps](../concepts/timestamps.md).

| | Replay (signal sampling, simulation) | Live (`algo_mm_bot`) |
| --- | --- | --- |
| Entry point | `VenueEventLoop::run_replay` over packets from `HistoricalReplayRun` | `VenueEventLoop::process_live_packet`, one packet per call |
| Packet time | Packet timestamp from the segment | The time this process received the packet; it stands in for the packet timestamp everywhere the strategy reads time (`now_ns`, strategy cycles). The first packet starts the clocks |
| Same-timestamp packets | Grouped before that timestamp's clock event | Not grouped; one packet per call |
| Clock events | Emitted between packets in timestamp order | Fired on the wall clock via `VenueEventLoop::process_live_clock`, one per call, only when no packet is waiting, so packets always go first. Each runs at the time it fired |
| Deadlines | Run in time order with packets and clock events | Scheduled by the live runtime alongside clock events and the cycle a released feed hold is owed |
| Execution | Exchange simulator, or none | Live venue adapter, or shadow |

- Replay can start before the strategy's trading window: `init_ns` defaults to
  10 s before `start_ns`. Packets and clock events before `start_ns` warm up
  Feed and signal state without producing orders.
- Signal sampling and strategy simulation load input in one-minute windows.
  Window boundaries can affect replay order when a segment has timestamp
  regressions. Simulations that model fill lookahead (negative
  `fill_delta_vs_md_ms`) still load their whole range at once. See
  [Signal sampling input memory](../core-workflow/profiling.md#signal-sampling-input-memory).
- Strategy simulation models venue latency inside the exchange simulator, not
  with event-loop timer clocks:
  - Each submit, cancel, or modify gets a `visible_timestamp` of request time
    plus configured latency; acknowledgements and cancel results become
    visible then.
  - Fills are stamped from the market data that causes them, shifted by
    `fill_delta_vs_md_ms`.
  - The handler advances and polls the simulator at every packet and clock
    boundary (through a lookahead cursor when `fill_delta_vs_md_ms` is
    negative), so simulated events surface in timestamp order with market
    data. See
    [Execution and Simulator Semantics](../concepts/execution-and-simulator-semantics.md).
- The live stream:
  - Subjects are `md.<exchange>.<instrument>.<channel>`; the channel is
    `default`. `algo_mm_bot` derives subscriptions from the strategy's
    instruments unless subjects are supplied.
  - Publication uses a bounded, best-effort queue. A missing or slow NATS
    server does not stop recording, and publication does not prove a record
    reached durable storage. Never treat Core NATS as an archive or replay
    service.

Avoid research-only shortcuts. If a feature is useful in research, make it a
real signal, sampler, actor, or event-loop handler behavior so the live path
observes the same value and ordering.

## Startup

1. Read the JSON files. The bot takes runtime and strategy files separately
   and inserts the strategy into `RuntimeConfig` before validation (see
   [Config schema](../reference/config-schema.md)).
2. Validate object types, parameters, and references.
3. Construct Feeds and signals:
   `MarketDataEngine::from_signal_configs_and_feeds` creates one empty `Feed`
   per declared instrument and calls `SignalGraph::from_configs`, which builds
   each signal through `SignalRegistry`.
4. Sort signal dependencies topologically (`topological_order`): if `B`
   depends on `A`, `A` is visited first. Missing references and cycles are
   startup errors.
5. Record subscriptions, walking signals in topological order:
   - `book_update_subscriptions()` / `trade_update_subscriptions()`: feed
     callbacks for an instrument, pushed onto each `Feed`;
   - `before_end_of_packet_subscribed()` / `after_packet_subscribed()`: the
     packet-tail phases;
   - `time_clock_interval_ns()`: clock events of the clock with that interval;
   - `now_subscribed()`: advances of the event time `now_ns`.

   Feed subscriptions and signal dependencies are separate: a signal that
   depends on `Midpoint(KURU.MONUSDC)` gets no KURU book callbacks, only a
   recompute when `Midpoint` changes. See
   [Dependencies Vs Feed Subscriptions](../concepts/signals.md#dependencies-vs-feed-subscriptions).
6. Construct the terminal consumer.
7. Open the packet source and output sinks.
8. Process packets and clock events.

Rust uses the deterministic object IDs Python generated as references; it does
not recompute the Python hash to verify them.

## Outputs

- Signal sampling writes a sample table (CSV) or a JSON Signal Viewer trace.
  A CSV cell is blank when its output signal is invalid; there is no separate
  validity column. HDF5 output is not implemented.
- Strategy simulation writes actions, responses, and states as CSV and prints
  summary JSON. Python helpers return it in `SimulationResult.summary`; save it
  explicitly if you need a file.
- Live output can use JSONL, actions CSV, and responses CSV. The asynchronous
  writer exposes dropped-record and write-error counters.
- Checks: [CLI commands](../reference/cli-commands.md). Fixture review:
  [Testing](../core-workflow/testing.md). Optimization rules:
  [AGENTS.md](../../AGENTS.md).

## Storage And Research

- Segments are finalized before upload.
- Spool ingest registers local segments in the segment index (Postgres); the
  upload job records upload progress separately.
- The Data Dashboard reads the segment index directly.
- Manifest exports support object-store fetch and historical research.
- See [Data backfill](../operations/data-backfill/README.md) for historical repair
  and [Build a strategy](../core-workflow/build-a-strategy.md) for simulation.
