# Execution Flow

This page traces how market data becomes strategy actions or recorded research
data, from the top-level processes down to the work `MarketDataEngine` does for a
single packet. It is a high-level map; for the exact callback order see
[Packet Lifecycle](../architecture/packet-lifecycle.md), and for the full
production process layout see [System Layout](../architecture/system-layout.md).

## Contents

- [System Components](#system-components)
- [The Engine: Setup Phase](#the-engine-setup-phase)
- [The Engine: Responding to a Packet](#the-engine-responding-to-a-packet)
- [Clock Events](#clock-events)
- [Simulation Scheduling](#simulation-scheduling)

## System Components

The system is several processes that share one normalized market-data
representation and one event-loop ordering. Live recording, historical backfill,
live strategy execution, strategy simulation, and signal research all funnel
through the same packet path, so behavior is consistent across them.

```mermaid
flowchart TD
    LiveEx[Live venue streams] --> Recording[Recorder]
    HistEx[Historical APIs, chain logs] --> Backfill[Backfill]
    Recording --> Files[(Segments, Avro)]
    Recording --> NATS[(Core NATS)]
    Backfill --> Files

    Files --> Reader[HistoricalMarketDataReader / HistoricalReplayRun]
    NATS --> Consumer[Live consumer]
    Reader --> Loop[VenueEventLoop]
    Consumer --> Loop

    Loop --> Engine[MarketDataEngine]
    Engine --> Feeds[Feed state]
    Engine --> Signals[SignalGraph: signal graph]

    Signals --> Strategy[StrategyEngine: actors, risk, OrderManager]
    Signals --> SignalSampling[SignalSamplingProcess: signal sampling]

    Strategy --> Venue[ExecutionVenue]
    Venue --> Sim[Exchange simulator]
    Venue --> Live[Live venue adapter]
    SignalSampling --> CSV[(CSV / viewer trace)]
```

The major components, roughly in flow order:

- **Recorder** subscribes to a venue, normalizes its messages, writes segments
  (Avro files) for replay, and optionally publishes the live stream to Core
  NATS for live strategies.
- **Backfill** writes the same segments a recorder would, from historical APIs
  and chain logs, so historical runs are indistinguishable from live-recorded
  replay.
- **Data source layer** produces `MarketDataPacket`s. Historical runs use
  `HistoricalMarketDataReader` and `HistoricalReplayRun`; live runs use a NATS
  consumer. Both decode into the same packet types and convert venue quantities
  to underlying units.
- **`VenueEventLoop`** is the boundary above the terminal consumers. It orders
  market-data packets against scheduled clock events and calls a mode-specific
  handler. It owns scheduling, not domain logic.
- **`MarketDataEngine`** owns the persistent `Feed`s and a `SignalGraph`
  (the signal graph). It applies packets and clock events to feeds and runs the
  topologically sorted signals.
- **Terminal consumers** sit at the end of the signal graph and never feed back
  into it:
  - **`StrategyEngine`** runs actors, applies risk gates, and routes accepted
    intents through `OrderManager` to an `ExecutionVenue`. That venue is either a
    live adapter (Kuru, KURU2, Crystal, Perpl, HelloTrade, shadow) or the exchange **simulator** in
    historical runs.
  - **`SignalSamplingProcess`** (signal sampling) samples the signal graph and writes CSV
    rows or a viewer trace. It runs no actors and sends no orders.

The processes and their inputs and outputs are enumerated in
[System Layout](../architecture/system-layout.md).

## The Engine: Setup Phase

Before any packet is processed, the engine is constructed from validated JSON
config. This happens once at startup (see also the startup list in
[Rust Architecture](../architecture/rust-architecture.md#startup)):

1. **Construct objects.** Feeds and signals are built from the parsed config.
   `MarketDataEngine::from_signal_configs_and_feeds` creates one empty `Feed` per
   declared instrument and builds the signal graph through
   `SignalGraph::from_configs`, which instantiates each signal via
   `SignalRegistry`. IDs are the deterministic keys Python generated.
2. **Topologically sort the dependency graph.** `SignalGraph::from_configs`
   calls `topological_order` over the signal dependency edges. If `B` depends on
   `A`, then `A` is always visited before `B`. Missing references and dependency
   cycles are startup errors.
3. **Subscribe listeners to callbacks.** Walking signals in topological order,
   the runtime records what each signal wants to hear:
   - `book_update_subscriptions()` and `trade_update_subscriptions()` register
     the signal for feed callbacks on a given instrument. These subscription
     lists are pushed onto each live `Feed`.
   - `before_end_of_packet_subscribed()` and `after_packet_subscribed()`
     register the signal for the corresponding packet-tail phases, and
     `time_clock_interval_ns()` for the ticks of the clock with that interval. `now_subscribed()` registers it to hear
     when the event time, `now_ns`, advances.

   Feed subscriptions and signal dependencies are separate. A signal that
   depends on `Midpoint(KURU.MONUSDC)` does not receive KURU book callbacks; it
   is recomputed only when `Midpoint` reports a change. See
   [Callback Structure](callback-structure.md).

After setup, the terminal consumer is constructed and the data source and output
sinks are opened. Then the engine processes packets and clocks.

## The Engine: Responding to a Packet

`VenueEventLoop` delivers events in a fixed order around each timestamp `t`:
clock events strictly before `t`, then all market-data packets at `t`, then clock
ticks at exactly `t`. This guarantees a packet is fully processed before any
clock event observes its state.

For each market-data packet, `MarketDataEngine` does the following.

**Process the updates.** A packet is the atomic ordering boundary and may contain
several normalized updates. For each update:

1. **Parse and apply the update to the `Feed`.** Snapshots replace the book,
   single-level updates adjust one aggregate level, multi-level updates adjust
   all touched levels before any callback, and order-book updates add/change/cancel
   order-level entries. For venues where public trades lead the book, trade impact
   is applied to the local book here (see
   [Adjusting Books for Trades](market-data.md#adjusting-books-for-trades)).
2. **Deliver callbacks in order.** Subscribed source signals receive the matching
   callback (`on_book_update`, `on_multi_level_book_update`, or `on_trade_update`)
   in topological order. Then dependency propagation walks the graph once,
   delivering `on_signal_update` / `on_signal_valid_update` to any signal whose
   inputs went dirty. A multi-level source message is one callback, not one per
   level.

**At end of packet.** After all updates in the packet have finished feed and
signal processing, the engine runs the packet-tail phases:

1. `on_before_end_of_packet` lets pre-reset signals (for example `Accumulator`)
   observe packet-final values, followed by normal dependency propagation.
2. The **terminal consumer observes this pre-reset state** and does its work:
   - **Strategy mode (live or simulation):** actors are evaluated. Actors whose
     valuation signals changed return `OrderIntent`s; those are gated by strategy
     mode and risk limits, and accepted intents flow through `OrderManager` into
     venue-facing `OrderRequest`s sent to the `ExecutionVenue`. So this is where
     the engine **maybe sends orders**.
   - **Signal sampling:** end-of-packet samplers fire, and if any
     sampler matches inside the sampling window, signal sampling **maybe writes
     CSV row(s)**.
3. `on_after_packet` resets impulse-style signals (for example `TradeAttrImpulse`)
   after consumers have observed the packet's values, and propagates those cleanup
   changes. Actors do not run here and signal sampling writes no rows here.

Both consumers also have a market-update pass that runs after the packet's
updates and before the packet tail: strategy mode evaluates actors there too,
and signal sampling can write rows there. For the exact ordering, see
[Packet Lifecycle](../architecture/packet-lifecycle.md).

## Clock Events

Between market-data packets, `VenueEventLoop` emits synthetic clock events. These
come from `TimeClock` signal intervals and from caller-registered timer clocks
(signal sampling uses timer-clock tokens for its `ClockSampler`s).

A clock event carries no market-data update. When it includes a `TimeClock`, it
still runs the packet-tail shape so time-driven signals and consumers get a
well-defined observation point:

1. `on_time_clock` sets the matching clock signals, followed by normal dependency
   propagation.
2. **End-of-packet processing runs.** `on_before_end_of_packet` fires so
   packet-final signals (such as an `Accumulator` counting the clock event) react.
3. Terminal consumers observe: strategy actors are evaluated from clock-driven
   signal changes and can send orders; signal sampling samples a clock row.
4. `on_time_clock_cleanup` resets the clock signals (the extra step the
   market-data path does not have), then `on_after_packet` runs normal
   after-packet cleanup.

So the end-of-packet and after-packet phases run on `TimeClock` events, not only
on real packets. A clock event that carries only signal sampling timer tokens runs no
engine callbacks; signal sampling just writes the `ClockSampler` row from the
current state. In strategy simulation, clock events before the run's
`start_ns` warm up feed and signal state without sending orders.

## Simulation Scheduling

Strategy simulation models venue latency, but it does **not** do so with
event-loop timer clocks. The exchange simulator keeps an internal deadline queue:
each submit, cancel, or modify is stamped with a `visible_timestamp` equal to the
request time plus the configured latency, and the simulator's answers
(acknowledgements, cancel results) become visible at those deadlines. Fills are
stamped from the market data that causes them, shifted by
`fill_delta_vs_md_ms`.

The `VenueEventLoop` still drives the clock. The simulation handler advances and
polls the simulator at every packet and clock boundary (through a lookahead
cursor when `fill_delta_vs_md_ms` is negative), so simulated acknowledgements
and fills surface in timestamp order relative to the market data. The
simulator schedules its own work by deadline; the event loop just tells it what
time it is now.

See [Execution and Simulator Semantics](execution-and-simulator-semantics.md)
for the queue and fill models.
