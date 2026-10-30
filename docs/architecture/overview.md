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

The recorder process both records segments and publishes the live stream.
Services: [Deployment](../operations/deployment.md).

## Flow

Every mode shares one normalized packet representation and one event-loop
ordering, so behavior matches across recording, replay, and live trading.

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
  segments (Avro), and, when enabled, publishes normalized envelopes to the
  live stream on Core NATS.
- **Backfill**: writes the same segments a recorder would, from historical
  APIs and chain logs.
- **Packets and updates**: a `MarketDataPacket` is one or more normalized
  `MarketDataUpdate`s (level-based or order-based) grouped by a source
  timestamp or transport boundary. Each venue has its own venue parser in
  [`crates/market_data`](../../crates/market_data). Types:
  [Market Update Types](market-update-types.md).
- **Packet source**: both sources decode into the same packet types in
  underlying units (see
  [Instrument metadata](../reference/instrument-metadata.md)).
  - Replay: `HistoricalMarketDataReader` loads one instrument stream;
    `HistoricalReplayRun` merges streams by next packet timestamp, breaks ties
    by configured feed order, and preserves order within each stream.
  - Live: a consumer decodes envelopes from the live stream.
- **`VenueEventLoop`** (`algo_mm_engine`): orders packets against clock events
  (`TimeClock` schedules, caller timer clocks such as `ClockSampler`s) and
  handler deadlines, and calls a mode-specific handler. It owns scheduling
  only, no domain logic.
- **`MarketDataEngine`** (the Engine): owns one `Feed` per declared instrument
  and the `SignalGraph`; applies packets and clock events to Feeds and runs
  signal callbacks in topological order.
- **Terminal consumers**, at the end of the signal graph:
  - **`StrategyEngine`**: owns actors, strategy state, positions, PnL/risk,
    and the `OrderManager`. Actors return `OrderIntent`s; risk gates and the
    strategy mode filter them; `OrderManager` turns accepted intents into
    `OrderRequest`s; `StrategyRunner` sends them through an `ExecutionVenue`
    (live venue adapter or exchange simulator). See
    [Strategies](../concepts/strategies/README.md) and
    [Order Management](../concepts/order-management.md).
  - **`SignalSamplingProcess`**: owns samplers, output columns, and
    lookaheads; writes a row whenever a sampler fires. Sends no orders.

Core book prices and quantities are `f64` and timestamps integer nanoseconds;
the runtime is not fixed-point. Venue adapters handle wire integers and order
precision.

## Packet Lifecycle In Brief

For each packet, the Engine runs three phases (exact order:
[Packet Lifecycle](packet-lifecycle.md)):

1. **Market updates**: each update is applied to its `Feed`, subscribed
   signals get the feed callback, then changes propagate once in dependency
   order. Actors and market-update samplers observe the result.
2. **End of packet (EOP)**: pre-reset signals such as `Accumulator` observe
   packet-final values; then actors may send orders and EOP samplers may
   write rows.
3. **After packet**: impulse signals such as `TradeAttrImpulse` reset.
   Actors do not run and signal sampling writes no rows.

Around each timestamp `t`, `VenueEventLoop` delivers clock events strictly
before `t`, then all packets at `t`, then clock events at exactly `t`. A
`TimeClock` event also runs the EOP and after-packet phases.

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
| `venues` | Kuru, KURU2, Crystal, Perpl, and HelloTrade execution adapters |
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
| Live | Core NATS | `StrategyEngine` | Signed orders to the venue the runtime config names |

- Strategy simulation can run several independent strategy cases in one
  batch; they share decoding and signal evaluation, and each owns its order
  state and simulated liquidity.
- Live modes start in `Stopped` unless `--initial-strategy-mode` says
  otherwise. See [Running live strategies](../operations/live-strategies.md)
  and [Production strategy architecture](prod-strategy-architecture.md).

## Replay Vs Live

Live uses the same Engine, signal graph, actors, and post-trade path as
replay; only the packet source, the clock, and the execution venue differ.
Where each packet timestamp comes from, per venue type:
[Timestamps](../concepts/timestamps.md).

| | Replay (signal sampling, simulation) | Live (`algo_mm_bot`) |
| --- | --- | --- |
| Entry point | `VenueEventLoop::run_replay` over packets from `HistoricalReplayRun` | `VenueEventLoop::process_live_packet`, one packet per call |
| Packet time | Packet timestamp from the segment | This process's receive time, used everywhere the strategy reads time (`now_ns`, strategy cycles). The first packet starts the clocks |
| Same-timestamp packets | Grouped before that timestamp's clock event | Not grouped; one packet per call |
| Clock events | Emitted between packets in timestamp order | Fired on the wall clock via `VenueEventLoop::process_live_clock`, only when no packet is waiting; each runs at the time it fired |
| Deadlines | Run in time order with packets and clock events | Scheduled by the live runtime alongside clock events and the cycle a released feed hold is owed |
| Execution | Exchange simulator, or none | Live venue adapter, or shadow |

- Replay warms up before the trading window: `init_ns` defaults to 10 s
  before `start_ns`, and events before `start_ns` produce no orders.
- Replay loads input in one-minute windows, so window boundaries can affect
  order when a segment has timestamp regressions (simulations with negative
  `fill_delta_vs_md_ms` load the whole range at once). See
  [Signal sampling input memory](../core-workflow/profiling.md#signal-sampling-input-memory).
- Strategy simulation models venue latency and fill timing inside the
  exchange simulator; see
  [Execution and Simulator Semantics](../concepts/execution-and-simulator-semantics.md).
- Live stream subjects are `md.<exchange>.<instrument>.<channel>` (channel
  `default`); `algo_mm_bot` derives subscriptions from the strategy's
  instruments unless subjects are supplied. Publication is best-effort and
  does not stop recording if NATS is down. Never treat Core NATS as an archive
  or replay service.

Avoid research-only shortcuts: make a useful research feature a real signal,
sampler, actor, or event-loop handler behavior so live observes the same
value and ordering.

## Startup

1. Read the JSON files. The bot inserts the separate strategy file into
   `RuntimeConfig` before validation (see
   [Config schema](../reference/config-schema.md)).
2. Validate object types, parameters, and references.
3. Construct one empty `Feed` per declared instrument and build each signal
   through `SignalRegistry`.
4. Sort signals topologically: if `B` depends on `A`, `A` is visited first.
   Missing references and cycles are startup errors.
5. Record each signal's feed, packet-tail, clock, and `now_ns` subscriptions.
   These are separate from dependencies; see
   [Dependencies Vs Feed Subscriptions](../concepts/signals.md#dependencies-vs-feed-subscriptions).
6. Construct the terminal consumer, open the packet source and output sinks,
   and process packets and clock events.

Rust uses Python's deterministic object IDs as references without
recomputing them.

## Outputs

- Signal sampling writes a sample table (CSV) or a JSON Signal Viewer trace.
  A CSV cell is blank when its output signal is invalid.
- Strategy simulation writes actions, responses, and states as CSV and prints
  summary JSON (`SimulationResult.summary` in Python; save it yourself if you
  need a file).
- Live output can use JSONL, actions CSV, and responses CSV. The asynchronous
  writer exposes dropped-record and write-error counters.
- Checks: [CLI commands](../reference/cli-commands.md). Fixture review rules:
  [AGENTS.md](../../AGENTS.md).

## Storage And Research

- Segments are finalized, registered in the segment index (Postgres) by spool
  ingest, then uploaded; the Data Dashboard reads the segment index.
- Manifest exports support object-store fetch and historical research.
- See [Data backfill](../operations/data-backfill.md) and
  [Build a strategy](../core-workflow/build-a-strategy.md).
