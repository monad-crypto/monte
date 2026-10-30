# Packet Lifecycle

The canonical reference for callback order inside `VenueEventLoop`,
`MarketDataEngine`, `SignalGraph`, `StrategyEngine`, and signal sampling,
starting from normalized `MarketDataPacket`s. Components:
[System Overview](overview.md#components); signal author's view:
[Signals](../concepts/signals.md#the-callback-model).

## Contents

- [Event Loop Boundary](#event-loop-boundary)
- [Clock Ticks](#clock-ticks)
- [Packet Boundary](#packet-boundary)
- [Market Update Processing](#market-update-processing)
- [Strategy Consumer](#strategy-consumer)
- [Signal Sampling Consumer](#signal-sampling-consumer)
- [End-Of-Packet](#end-of-packet)
- [After-Packet](#after-packet)

## Event Loop Boundary

`VenueEventLoop` sits directly above the terminal consumers and is shared by
signal sampling, strategy simulation, and live trading. It owns clock
scheduling, not domain behavior.

- Replay: `VenueEventLoop::run_replay` over packets from `HistoricalReplayRun`.
- Live: `VenueEventLoop::process_live_packet`, one packet per call, and
  `process_live_clock` when a clock event is due on the wall clock and no
  packet is waiting.

Clock sources: signal `TimeClock` intervals, and optional caller timer clocks
(signal sampling uses them for `ClockSampler`s).

Replay order around a packet at timestamp `t`:

1. All clock events strictly before `t`.
2. All packets at `t` (consecutive same-timestamp packets are grouped).
3. Clock events at exactly `t`.
4. Interleaved in time order with all of the above: the handler's deadlines
   (`EventLoopHandler::next_deadline_ns`), moments the strategy needs a cycle
   with no packet or clock event, such as a paused strategy's PnL-mark resume.
   A clock event at the same time goes first, since its cycle may already
   resume the strategy. Each deadline runs once.

Live differences:

- One packet per call, with no clocks emitted alongside it.
- Clocks fire on the wall clock, one `ClockTick` per call, only once no packet
  is waiting, so a clock event that comes due while packets queue fires after
  them.
- The live runtime runs its deadlines the same way, alongside the cycle a
  released feed hold is owed.

In both, a packet completes before any clock event observes its state.

### Clock Ticks

- Each distinct `TimeClock` interval is one clock on an absolute grid. Clock
  events (`ClockTick`) come on the union of the grids; clocks whose grids meet
  share one event.
- A `ClockTick` names the intervals that fire on it; only `TimeClock`s with
  one of those intervals are called and pulse.

With a 200 ms and a 300 ms `TimeClock`:

| Clock event (s) | 0.2 | 0.3 | 0.4 | 0.6 | 0.8 | 0.9 | 1.0 | 1.2 |
|---|---|---|---|---|---|---|---|---|
| 200 ms `TimeClock` pulses | ✓ | | ✓ | ✓ | ✓ | | ✓ | ✓ |
| 300 ms `TimeClock` pulses | | ✓ | | ✓ | | ✓ | | ✓ |
| Strategy time-clock cycle (PnL mark, feed checks) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |

- Every clock event runs the strategy's time-clock cycle (marks PnL, checks
  feeds), whichever clock fired.
- Actors re-price only when their valuation changed on that clock event. A
  valuation that depends on `Now`, which advances on every clock event,
  re-prices on every clock event.
- Clock events before a simulation's start time only warm up signals and run
  no strategy cycle.

## Packet Boundary

Each packet has three regions:

1. **Market update processing**: `MarketDataEngine::on_packet` or
   `MarketDataEngine::on_update` applies updates to `Feed`s, then runs signal
   callbacks and signal dependency callbacks. Strategy actors and
   market-update samplers observe the result.
2. **End-of-packet observation**:
   `MarketDataEngine::on_before_end_of_packet` lets pre-reset signals such as
   `Accumulator` observe final packet state. Strategy EOP actor callbacks and
   `EOPSignalSampler`s observe this state before impulse reset.
3. **After-packet cleanup**: `MarketDataEngine::on_after_packet` resets
   impulse signals and recomputes their dependents. Actors do not run and
   signal sampling writes no rows.

`TimeClock` events have no market-update region, but handlers that feed them
into the Engine still run regions 2 and 3, so packet-scoped signals such as
`Accumulator` react to clock pulses in the same phase as real packets.

## Market Update Processing

For each update, `MarketDataEngine`:

1. Looks up the `Feed` for the update's instrument. A packet for an
   undeclared feed is an error.
2. Applies book state to the `Feed`:
   - venue snapshots replace the book;
   - single-level book updates adjust one aggregate level;
   - multi-level book updates adjust all touched aggregate levels before any
     signal callback;
   - order-book updates add, change, or cancel order-granularity entries.
3. For trade updates on venues where public trades lead book updates, applies
   trade impact to the local book before the trade callback. If that changes
   the book, it emits a synthetic book cycle (marked on `FeedBookUpdate`)
   after the trade cycle. See
   [Adjusting Books for Trades](../concepts/market-data.md#adjusting-books-for-trades).
4. Builds a `FeedBookUpdate`, `FeedMultiLevelBookUpdate`, or `FeedTradeUpdate`
   holding the updated `Feed` view and the update payload.
5. Dispatches to `SignalGraph`:
   - `on_book_update` for single-level or order-level book cycles;
   - `on_multi_level_book_update` for venue snapshots and multi-level book
     cycles;
   - `on_trade_update` for trade cycles.

Inside `SignalGraph`, each feed callback has two phases:

1. **Feed callback phase**: subscribed signals receive the feed callback in
   topological order, each with a fresh read-only `SignalContext`.
2. **Signal dependency phase**: every signal is visited once in topological
   order. If a dependency value is dirty, it receives `on_signal_update`; if a
   dependency validity changed, it then receives `on_signal_valid_update`.

Value and validity are separate dirty paths. Dirty bits update immediately,
so signals later in the same walk react to changes made earlier in it.

Output: one or more `MarketDataEngineCycle`s, each carrying the feed update
and the ordered `SignalNotification`s emitted while processing it. A
multi-level book message is one cycle however many levels it touches.

## Strategy Consumer

`StrategyEngine::on_market_data_packet` passes the whole packet to
`MarketDataEngine::on_packet` and evaluates actors once, after every update
has finished Feed and signal processing:

1. Snapshot signal values.
2. Mark strategy PnL with the configured PnL mark signal.
3. Sync actor resting-order views from `OrderManager`.
4. Build dirty sets from the packet's `SignalNotification`s.
5. Visit actors in configured order.
6. If an actor's valuation is value-dirty, call `on_signal_update`.
7. If its validity changed, call `on_signal_valid_update`.
8. Gate returned `OrderIntent`s through strategy mode and risk constraints.
9. Apply accepted intents to `OrderManager`, producing `OrderRequest`s and
   post-trade action records.

For `TimeClock` events, `StrategyEngine::on_time_clock` updates the signal
graph, evaluates actors from clock-driven signal changes, then runs the same
EOP actor path as after real packets.

## Signal Sampling Consumer

`HistoricalSignalSamplingRun` applies each update in a packet to the Engine
and immediately passes the returned cycles to
`SignalSamplingProcess::on_market_data_update`, which:

1. Records signal notifications so lookaheads and impulse samplers see dirty
   signals.
2. Advances matching event-clock lookaheads (`TradeCountLookahead`,
   `BBOPriceChangeLookahead`, `BBOQuantityChangeLookahead`) and
   `VolumeLookahead`s. A BBO change compares the Feed's best bid and offer
   after each book cycle (including a synthetic one after trade cleaning)
   with their values after the previous cycle; a multi-level book cycle is
   checked once, after the whole batch.
3. Delivers each cycle to `BookSampler` and `TradeSampler`.
   - Default samplers remember whether any cycle in the packet matched and
     write at end of packet.
   - `intra_packet` samplers sample immediately;
     `BookSampler(intra_packet = true)` emits at most once per multi-level
     batch.
4. Delivers each cycle's signal notifications to `ImpulseSampler`.
5. If any market-update sampler fires inside the sampling window, snapshots
   the output signals and appends a row.

These market-update rows are written before pre-reset EOP callbacks, so they
miss changes from `on_before_end_of_packet`.

### Clock events in signal sampling

`ClockSampler`s are timer-clock tokens, so a clock row can be written with no
packet at that timestamp. When the clock event also fires one of the spec's
`TimeClock` intervals, it runs as a synthetic time-clock packet:

1. `MarketDataEngine::on_time_clock` sets the firing `TimeClock`s to `1.0` and
   propagates dependencies.
2. `MarketDataEngine::on_before_end_of_packet` runs pre-reset signals, so
   `Accumulator(input_signal=TimeClock, snap_signal=TimeClock)` can count the
   clock event.
3. EOP samplers run and append a row if any fired. A `ClockSampler` and an
   EOP sampler firing at the same timestamp share one row.
4. `MarketDataEngine::on_time_clock_cleanup` resets the `TimeClock`s to `0.0`.
5. `MarketDataEngine::on_after_packet` runs normal cleanup, and signal
   sampling clears its per-packet dirty set.

A `ClockSampler` event that fires no `TimeClock` interval instead calls
`MarketDataEngine::set_now_ns` (advancing `now_ns` and propagating to
dependents), then appends its row. No EOP or after-packet phase runs, and
those changes do not enter the dirty set EOP samplers read.

What clock rows see:

- Rows on the clock timestamp see pre-cleanup clock state:
  `Expression(TimeClock)` reads `1.0`, and packet-tail signals updated by the
  clock event have already run.
- Rows between clock events see the post-cleanup `TimeClock` value; rolling
  packet-tail state stays held.
- When a packet and a clock event share a timestamp, the packet runs first,
  including its EOP and after-packet phases.

## End-Of-Packet

The caller invokes `MarketDataEngine::on_before_end_of_packet` after a
packet's updates, or, for a synthetic time-clock packet, after
`on_time_clock` and before sampling the clock row. Inside `SignalGraph`:

1. Walk signals in topological order.
2. Call `on_before_end_of_packet` on each signal with
   `before_end_of_packet_subscribed() == true`.
3. Record value and validity changes.
4. Propagate them through `on_signal_update` and `on_signal_valid_update`.

Consumers:

- **Strategy**
  (`StrategyRuntime::collect_actor_intents_from_end_of_packet_updates`):
  actors whose valuation changed in this phase receive
  `on_end_of_packet_signal_changed`; returned intents go through the same
  gating and `OrderManager` path as market-update intents.
- **Signal sampling**:
  `SignalSamplingProcess::on_market_data_before_end_of_packet` records dirty
  signals and wakes `SignalLookahead`s; then
  `SignalSamplingProcess::on_end_of_packet` runs:
  - default `BookSampler`s and `TradeSampler`s write one row for packets with
    matching updates;
  - `EOPSignalSampler`s write rows that see packet-final impulse values and
    signals derived from them.

## After-Packet

After EOP consumers have read packet-final values, the caller invokes
`MarketDataEngine::on_after_packet` (for a synthetic time-clock packet, after
`on_time_clock_cleanup`). Inside `SignalGraph`:

1. Walk signals in topological order.
2. Call `on_after_packet` on each signal with
   `after_packet_subscribed() == true`.
3. Record value and validity changes.
4. Recompute dependents of changed cleanup signals with
   `on_after_packet_signal_changed`.

- Impulse signals (`TradeAttrImpulse`, `TradePacketAccumulatorImpulse`) reset
  to `0.0` here.
- Strategy actors are not called.
- Signal sampling records after-packet notifications for lookahead
  bookkeeping, then clears its per-packet dirty set. It writes no rows.
