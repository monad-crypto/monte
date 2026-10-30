# Packet Lifecycle

This page describes what happens after a live or historical market-data source
has already normalized venue data into `MarketDataPacket` and
`MarketDataUpdate` values. It is the canonical reference for callback ordering
inside `MarketDataEngine`, `SignalGraph`, `StrategyEngine`, and
Signal sampling.

## Contents

- [Main Objects](#main-objects)
- [Event Loop Boundary](#event-loop-boundary)
- [Packet Boundary](#packet-boundary)
- [Market Update Processing](#market-update-processing)
- [Strategy Consumer](#strategy-consumer)
- [Signal Sampling Consumer](#signal-sampling-consumer)
- [End-Of-Packet](#end-of-packet)
- [After-Packet](#after-packet)
- [Summary](#summary)

## Main Objects

- `MarketDataPacket`: one or more normalized market-data updates that share a
  timestamp.
- `MarketDataUpdate`: a snapshot, single-level book update, multi-level book
  update, order-book update, trade update, or combined order/trade update.
- `VenueEventLoop`: venue-neutral replay/live event loop. It orders market-data
  packets against scheduled clock events and calls a mode-specific handler.
- `ClockTick`: a synthetic event-loop tick. It may represent one or more
  signal `TimeClock`s and/or one or more opaque timer-clock tokens.
- `MarketDataEngine`: owns startup-constructed `Feed`s and a
  `SignalGraph`.
- `Feed`: owns the current buy and sell books for one instrument plus Signal
  subscription lists.
- `SignalGraph`: owns Signals, Signal dependencies, and topological
  Signal callback order.
- `StrategyEngine`: terminal Strategy consumer. It owns Actors, Strategy state,
  PnL/risk state, and the `OrderManager`.
- `SignalSamplingProcess`: terminal signal sampling consumer. It owns samplers,
  output columns, lookaheads, and output rows.

## Event Loop Boundary

`VenueEventLoop` sits immediately above terminal consumers. It is shared by
Signal sampling, strategy simulation, and live trading.

Historical runs call `VenueEventLoop::run_replay` with packets produced by
`HistoricalReplayRun`. Live runtime calls `VenueEventLoop::process_live_packet`
with one normalized live packet at a time, and `process_live_clock` when a
tick is due on the wall clock and no packet is waiting.

The loop owns clock scheduling, not domain behavior:

1. Signal `TimeClock` intervals are parsed from signal configs.
2. Optional timer clocks can be added by a caller. Signal sampling uses timer-clock
   tokens for `ClockSampler`s.
3. Before a packet at timestamp `t`, the loop emits all clock events strictly
   before `t`.
4. It then delivers all market-data packets with timestamp `t`.
5. After those packets, it emits clock events at exactly `t`.
6. In time order with all of these, it runs the handler's deadlines
   (`EventLoopHandler::next_deadline_ns`): moments the strategy needs a cycle
   with no packet or tick to run one, such as a paused strategy's PnL-mark
   resume. A clock tick at the same time goes first, since its cycle may
   resume the strategy already; each deadline runs once.

Replay groups consecutive packets at the same timestamp before that timestamp's clock event.
Live processing receives one packet per call and emits no clocks with it.
Clocks fire on the wall clock instead, one tick per call, only once no packet
is waiting, so a tick that comes due while packets queue fires after them. The
live runtime runs its deadlines the same way, alongside the cycle a released
feed hold is owed.
Both paths complete a packet before a clock event observes its state.

### Clock Ticks

Each distinct `TimeClock` interval is one clock on an absolute grid, so ticks
come on the union of the grids, and clocks whose grids meet share one tick. A
tick names the intervals that fire on it, and only the `TimeClock`s with one
of those intervals are called and pulse. With a 200 ms and a 300 ms
`TimeClock`:

| Tick (s) | 0.2 | 0.3 | 0.4 | 0.6 | 0.8 | 0.9 | 1.0 | 1.2 |
|---|---|---|---|---|---|---|---|---|
| 200 ms `TimeClock` pulses | ✓ | | ✓ | ✓ | ✓ | | ✓ | ✓ |
| 300 ms `TimeClock` pulses | | ✓ | | ✓ | | ✓ | | ✓ |
| Strategy time-clock cycle (PnL mark, feed checks) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |

Every tick runs the strategy's time-clock cycle, whichever clock fired: it
marks PnL and checks feeds, but Actors re-price only when their valuation
Signal changed on that tick. A clock no valuation depends on costs that
bookkeeping on each tick, not quotes or orders. A valuation that depends on
`Now`, which advances on every tick, re-prices on every tick. Ticks before a
simulation's start time only warm up Signals and run no strategy cycle.

## Packet Boundary

Each packet has three runtime regions:

1. Market update processing: `MarketDataEngine::on_packet` or
   `MarketDataEngine::on_update` applies normalized market-data updates to the
   relevant `Feed`s, then runs Signal callbacks and Signal dependency callbacks.
2. End-of-packet observation: `MarketDataEngine::on_before_end_of_packet` lets
   pre-reset Signals such as `Accumulator` observe final packet state. Strategy
   Actors and `EOPSignalSampler`s observe this state before impulse reset.
3. After-packet cleanup: `MarketDataEngine::on_after_packet` resets
   impulse-style Signals and recomputes Signals that depend on those resets.
   Actors do not run here, and signal sampling does not write sampler rows here.

`VenueEventLoop` can also emit synthetic clock events from `TimeClock` signals.
These clock events have no market-data update region, but handlers that feed them into
`MarketDataEngine` still run the end-of-packet observation and after-packet
cleanup regions. That lets packet-scoped Signals such as `Accumulator` react to
fixed-time clock pulses in the same lifecycle phase they use for real
market-data packets.

## Market Update Processing

For each normalized market-data update, `MarketDataEngine` runs this sequence:

1. Look up the startup-constructed `Feed` for the update's instrument. A packet
   for an undeclared feed is an error.
2. Apply the update to the `Feed` when the update carries book state:
   snapshots replace the book, single-level book updates adjust one aggregate
   level, multi-level book updates adjust all touched aggregate levels before
   any Signal callback is delivered, and order-book updates add/change/cancel
   order-granularity entries.
3. For trade updates on venues where public trades are known to lead book
   updates, apply trade impact to the local book before delivering the trade
   callback. If this changes the local book, `MarketDataEngine` emits a
   synthetic book cycle after the trade cycle so book-derived Signals can
   refresh. Synthetic book cycles are marked on `FeedBookUpdate`.
4. Build a `FeedBookUpdate`, `FeedMultiLevelBookUpdate`, or `FeedTradeUpdate`
   containing the updated `Feed` view and the source update payload.
5. Dispatch the feed callback to `SignalGraph`:
   `on_book_update` for single-level or order-level book cycles,
   `on_multi_level_book_update` for snapshots and multi-level book cycles, and
   `on_trade_update` for trade cycles.

Inside `SignalGraph`, every feed callback has two phases:

1. Feed callback phase:
   subscribed Signals receive `on_book_update`, `on_multi_level_book_update`,
   or `on_trade_update` in topological order. Before each callback, the runtime
   builds a fresh read-only `SignalContext` from current Signal values and
   validities.
2. Signal dependency phase:
   the runtime walks every Signal in topological order exactly once. If a
   dependency value is dirty, the Signal receives `on_signal_update`. If a
   dependency validity changed, the same Signal then receives
   `on_signal_valid_update`.

Value and validity are separate dirty paths. If a callback changes a Signal's
value, that Signal is value-dirty. If it changes `is_valid`, that Signal is
validity-dirty. Dirty bits are updated immediately, so downstream Signals later
in the same topological walk can react to changes produced earlier in that walk.

The output of market update processing is one or more `MarketDataEngineCycle`
values, each carrying the relevant `FeedBookUpdate`,
`FeedMultiLevelBookUpdate`, or `FeedTradeUpdate` and the ordered
`SignalNotification`s emitted while processing it. A multi-level source book
message is one cycle even when it touches many price levels.

## Strategy Consumer

In strategy mode, `StrategyEngine::on_market_data_packet` first gives the whole
packet to `MarketDataEngine::on_packet`. It flattens the returned cycle
notifications and evaluates Actors once for the packet's market-update phase.

The market-update Actor pass runs after all updates in the packet have finished
Feed and Signal processing:

1. Snapshot Signal values.
2. Mark Strategy PnL using the configured PnL mark Signal.
3. Sync Actor resting-order views from `OrderManager`.
4. Build dirty sets from the packet's `SignalNotification`s.
5. Visit Actors in configured order.
6. If an Actor's valuation Signal is value-dirty, call `on_signal_update`.
7. If an Actor's valuation Signal validity changed, call
   `on_signal_valid_update`.
8. Gate returned `OrderIntent`s through Strategy mode and risk constraints.
9. Apply accepted intents to `OrderManager`, producing venue-facing
   `OrderRequest`s and post-trade action records.

Actors are terminal consumers. Nothing in the Signal graph depends on Actor
output.

For `TimeClock` events, strategy mode calls `StrategyEngine::on_time_clock`.
This updates the Signal graph, evaluates Actors from clock-driven Signal
changes, then runs the same end-of-packet Actor callback path used after real
market-data packets. In strategy simulation, clock events before `start_ns`
warm up market-data and Signal state without sending orders.

## Signal Sampling Consumer

In signal sampling mode, `HistoricalSignalSamplingRun` receives packets and clock events
from `VenueEventLoop`. For market-data packets, it applies each normalized
update to `MarketDataEngine` and immediately gives the returned cycles to
`SignalSamplingProcess::on_market_data_update`.

During market update processing, signal sampling does this:

1. Record Signal notifications from the cycles so lookaheads and impulse
   samplers can see dirty Signals.
2. Advance instrument-scoped event-clock lookaheads
   (`TradeCountLookahead`, `BBOPriceChangeLookahead`, and
   `BBOQuantityChangeLookahead`) plus `VolumeLookahead` instances that match the
   cycles. A BBO change is read from the Feed: each book cycle, including a
   synthetic one after a trade cleans the book, compares the Feed's best bid
   and offer with what they were after the previous cycle, and a multi-level
   book cycle is checked once, after the whole batch.
3. Deliver each cycle to `BookSampler` and `TradeSampler`. Default samplers
   remember whether any cycle in the packet matched; `intra_packet` samplers
   sample immediately. For aggregate venues that publish multi-level book
   batches, `BookSampler(intra_packet = true)` emits at most once per source
   batch, not once per touched level.
4. Deliver each cycle's Signal notifications to `ImpulseSampler`.
5. If any market-update sampler fires and the timestamp is inside the sampling window,
   snapshot the configured output Signals and append a row.

These rows are market-update rows. They are written before pre-reset
end-of-packet callbacks, so they do not include changes produced by
`on_before_end_of_packet`. Default `BookSampler` and `TradeSampler` rows are
deferred until the end-of-packet sampling step below, after pre-reset Signal
callbacks.

Clock samples are timer-clock tokens in `VenueEventLoop`. A clock row can be
emitted even when no market-data packet arrived at that timestamp. If the
Signal sampling spec includes `TimeClock` signals, the same event-loop tick also
advances those clocks on their configured absolute intervals. A synthetic
time-clock packet runs in this order:

1. `MarketDataEngine::on_time_clock` sets the `TimeClock` signals whose
   interval fires on this tick to `1.0` and propagates normal Signal
   dependencies (see [Clock Ticks](#clock-ticks)).
2. `MarketDataEngine::on_before_end_of_packet` runs pre-reset packet-tail
   Signals, so `Accumulator(input_signal=TimeClock, snap_signal=TimeClock)`
   can count the tick.
3. Signal sampling runs end-of-packet samplers and appends a row if any sampler
   fired. If a `ClockSampler` and an end-of-packet sampler fire at the same
   timestamp, they are represented in one row with both sampler columns set.
4. `MarketDataEngine::on_time_clock_cleanup` resets the `TimeClock` signals to
   `0.0`.
5. `MarketDataEngine::on_after_packet` runs normal after-packet cleanup and
   signal sampling clears its per-packet dirty Signal set.

A `ClockSampler` tick that coincides with no `TimeClock` interval does not run
the time-clock packet shape above. It calls `MarketDataEngine::set_now_ns`,
which advances the engine's event time (`now_ns`, the `Now` signal) and
propagates to the Signals that depend on it, then appends its row, so the
sampler observes after every Signal has reacted. No end-of-packet or
after-packet phase runs, and those changes do not enter the packet dirty set
that end-of-packet samplers read.

Rows written on the clock timestamp see the pre-cleanup clock state. For
example, `Expression(TimeClock)` sees `1.0`, while packet-tail Signals updated
from the clock event have already run. Rows written between clock events see the
post-cleanup `TimeClock` value while rolling packet-tail state remains held.

When a market-data packet and a synthetic clock event have the same timestamp,
the shared event loop delivers the market-data packet first, including its EOP
and after-packet phases, then delivers the synthetic clock event at that same
timestamp.

## End-Of-Packet

After a packet's market updates have been processed, the caller invokes
`MarketDataEngine::on_before_end_of_packet`. For a synthetic time-clock packet,
Signal sampling invokes the same method after `MarketDataEngine::on_time_clock` and
before sampling the clock row.

Inside `SignalGraph`, this phase runs as follows:

1. Walk Signals in topological order.
2. For each Signal with `before_end_of_packet_subscribed() == true`, call
   `on_before_end_of_packet`.
3. Record any value or validity changes.
4. Run normal Signal dependency propagation from those dirty bits, using
   `on_signal_update` and `on_signal_valid_update`.

This phase exists so Signals can observe packet-final impulse values before
after-packet cleanup. `Accumulator` is the main example: it can add an impulse
value into a rolling total or reset itself at the packet boundary.

Strategy and signal sampling consume this pre-reset state differently:

- Strategy mode calls `StrategyRuntime::collect_actor_intents_from_end_of_packet_updates`.
  Actors whose valuation Signals changed during the pre-reset phase receive
  `on_end_of_packet_signal_changed`. Returned intents are gated and sent through
  the same `OrderManager` path as normal market-update intents.
- Signal sampling mode calls `SignalSamplingProcess::on_market_data_before_end_of_packet`
  to record dirty Signals and wake `SignalLookahead`s, then calls
  `SignalSamplingProcess::on_end_of_packet`. Default `BookSampler`s and
  `TradeSampler`s write one packet-end row for packets with matching updates in
  this pass.
  `EOPSignalSampler`s also run here and can write rows that see packet-final
  impulse values and Signals derived from them.

## After-Packet

After terminal EOP consumers have had a chance to read packet-final values, the
caller invokes `MarketDataEngine::on_after_packet`. For synthetic time-clock
packets, signal sampling first calls `MarketDataEngine::on_time_clock_cleanup`, then
runs normal after-packet cleanup.

Inside `SignalGraph`, after-packet cleanup runs as follows:

1. Walk Signals in topological order.
2. For each Signal with `after_packet_subscribed() == true`, call
   `on_after_packet`.
3. Record any value or validity changes.
4. Recompute Signals that depend on changed cleanup Signals using
   `on_after_packet_signal_changed`.

Impulse Signals reset here. For example, `TradeAttrImpulse` and
`TradePacketAccumulatorImpulse` reset to `0.0` after downstream consumers have
already observed the packet's trade values.

Strategy Actors are not called from after-packet cleanup. Signal sampling records
after-packet Signal notifications for lookahead bookkeeping and then clears its
per-packet dirty Signal set, but it does not write sampler rows during
after-packet cleanup.

## Summary

The packet lifecycle is intentionally split by who is allowed to observe which
state:

- Market update callbacks update Feeds and Signals from source updates.
- Strategy Actors and market-update samplers observe state after market update
  Signal propagation.
- End-of-packet callbacks let pre-reset Signals update from packet-final
  impulse values.
- Strategy EOP Actor callbacks and `EOPSignalSampler`s observe that pre-reset
  end-of-packet state.
- After-packet callbacks reset impulses and prepare Signals for the next packet.
