# Signals

What a Signal is and how the signal graph drives it: values, validity,
impulses, dependencies, and callbacks. For anyone reading or composing
Signals; to implement one, see
[Writing A New Signal](../core-workflow/writing-a-new-signal.md).

## Contents

- [Overview](#overview)
- [Python Construction](#python-construction)
- [Validity](#validity)
- [Impulses](#impulses)
- [Dependencies Vs Feed Subscriptions](#dependencies-vs-feed-subscriptions)
- [The Callback Model](#the-callback-model)
- [Choosing The Right Callback](#choosing-the-right-callback)
- [Market-Data Callbacks](#market-data-callbacks)
- [Dependency Callbacks](#dependency-callbacks)
- [Packet-Tail Callbacks](#packet-tail-callbacks)
- [Time-Clock Callbacks](#time-clock-callbacks)
- [Event Time](#event-time)
- [Dirty Flags](#dirty-flags)
- [Where Consumers Fit](#where-consumers-fit)

## Overview

- A Signal is a deterministic value computed from market data or from other
  Signals. Signals are the feature layer shared by signal sampling, replay,
  and live Actors.
- Rust implementations live in the `signals` crate; the catalog of built-in
  Signals is [Signal Types](../reference/signal-types.md).
- Python wrappers live under `src/algo_trading/signals/`.
- To pick from the library, see
  [Signal Library](../core-workflow/signal-library.md).

## Python Construction

Signals are ordinary Python objects until they are serialized into a Strategy
or signal sampling spec. Nested Signals serialize as deterministic ID
references; the top-level spec includes the full Signal definitions.

```python
from algo_trading.signals import (
    BookField,
    Expression,
    LinearCombination,
    Midpoint,
    PriceForSize,
)

depth_price = PriceForSize(
    instrument="COINBASE.MONUSD",
    target_qty=10_000,
    metric="mean",
)
okx_midpoint = Midpoint("OKX.MONUSDT")

fair_value = LinearCombination(
    weights=[0.8, 0.2],
    signals=[depth_price, okx_midpoint],
)

kuru_spread_bps = Expression(
    expression="10000 * (s0 - s1) / s1",
    signals=[
        BookField("KURU.MONUSDC", side="ask", field="price"),
        BookField("KURU.MONUSDC", side="bid", field="price"),
    ],
)
```

## Validity

Every Signal has two output slots:

- `value`: a `SignalValue`, usually a number.
- `is_valid`: whether consumers may use `value`.

Rules:

- Actors must check validity. Signal sampling writes a blank cell for an
  invalid Signal.
- A Signal that becomes invalid may keep its old number internally; consumers
  must read `is_valid`, not the number.
- Examples of invalidity:
  - a book field when the requested level is missing.
  - fixed-notional depth when displayed depth is insufficient.
  - a composed Signal when a required dependency is invalid.

## Impulses

An impulse Signal carries a value only within the packet that produced it.
`TradeAttrImpulse` and `TradePacketAccumulatorImpulse` are impulses.

- They update during a packet, so downstream consumers observe the packet
  value.
- They reset during after-packet cleanup, after the pre-reset end-of-packet
  phase.
- Signals that need packet-final impulse values, such as `Accumulator`, use
  the pre-reset end-of-packet phase.
- Signal sampling `EOPSignalSampler` rows and Strategy Actor
  `on_end_of_packet_signal_changed` decisions observe that phase, before
  cleanup.

## Dependencies Vs Feed Subscriptions

> Subscribe to the raw event only when your Signal needs the raw event payload.
> Depend on other Signals when your Signal only needs their current output.

- **Feed subscription** (`book_update_subscriptions()`,
  `trade_update_subscriptions()`): the Signal is called with the raw book or
  trade update for those instruments. These are **source** Signals.
- **Dependency** (`dependencies()`): the Signal reads another Signal's output
  from `SignalContext`. These are **derived** Signals. Dependencies are used
  to:
  - validate that every referenced Signal exists.
  - topologically sort the graph: if `B` depends on `A`, `A` is always visited
    before `B` within a propagation pass.
  - schedule the dependent when an input returns dirty flags.
- The two are independent. Depending on `Midpoint(KURU.MONUSDC)` does not
  deliver KURU book callbacks; the dependent is called after `Midpoint`
  returns a dirty `SignalUpdate`.
- If `A` and `B` both subscribe to the same feed callback, `A` is visited
  first. If only `A` subscribes, `B` is not called in the feed-callback phase;
  it runs afterwards through `on_signal_update` or `on_signal_valid_update`,
  and only if `A` changed.
- A Signal that is a trigger for part of the graph (a clock, a trade impulse,
  an accumulator) is still just a dependency. Do not subscribe to a feed to
  notice that another Signal changed; depend on it.

## The Callback Model

- A packet updates one or more Feeds, subscribed source Signals react, derived
  Signals recompute from dependency values, and packet-tail callbacks give
  impulse and packet-final Signals a defined place to emit or reset.
- The runtime keeps a snapshot of every Signal's output in `SignalContext`.
  Callbacks read dependencies from it, update their own state on `self`, and
  return a `SignalUpdate`:

  ```rust
  SignalUpdate {
      value_dirty: bool,
      validity_changed: bool,
  }
  ```

- `SignalUpdate` does not carry the new value. After the callback returns, the
  runtime calls the Signal's `value()` and `is_valid()` and refreshes its
  snapshot. Downstream Signals are scheduled only if the flags say something
  changed.
- Exact ordering of every phase, per packet and per clock tick, is in
  [Packet Lifecycle](../architecture/packet-lifecycle.md).

## Choosing The Right Callback

| Signal behavior | Declare | Implement | Examples |
| --- | --- | --- | --- |
| Reads the current book when source book data changes | `book_update_subscriptions()` | `on_book_update`; optionally `on_multi_level_book_update` | `Midpoint`, `BookField`, `PriceForSize`, `PriceForNotional` |
| Reads trade prints | `trade_update_subscriptions()` | `on_trade_update` | `TradeAttrImpulse`, trade counters |
| Recomputes from other Signal values | `dependencies()` and `resolve_dependencies()` | `on_signal_update`, often `on_signal_valid_update` | `Expression`, `LinearCombination`, `Hold`, `EMA` |
| Emits a packet-final value after all updates in the packet | `before_end_of_packet_subscribed()`, plus dependencies for inputs | `on_before_end_of_packet` | `Accumulator` |
| Emits an event inside the packet, then resets before the next | `after_packet_subscribed()` | `on_after_packet` | `TradeAttrImpulse`, `TradePacketAccumulatorImpulse` |
| Reacts to cleanup-driven changes from upstream impulses | `dependencies()` and `resolve_dependencies()` | `on_after_packet_signal_changed` | clocked or impulse-driven derived Signals |
| Reacts to synthetic wall-clock events | `time_clock_interval_ns()` | `on_time_clock` (only on ticks of a clock with that interval) and `on_time_clock_cleanup` | `TimeClock` |
| Reads the time of the event being applied | `now_subscribed()` | `on_now_changed`, reading `ctx.now_ns()` | `Now` |

## Market-Data Callbacks

For each normalized book or trade update:

1. `MarketDataEngine` updates the `Feed` first.
2. Subscribed Signals get the matching callback, in topological order:
   - `on_book_update`: single-level or order-level book changes.
   - `on_multi_level_book_update`: venue snapshots and multi-level book
     batches. Defaults to calling `on_book_update` with an aggregate event.
   - `on_trade_update`: trade prints.
3. Each Signal's snapshot is refreshed after its callback; dirty flags
   schedule dependents.
4. The dependency phase runs `on_signal_update` and `on_signal_valid_update`
   downstream, in topological order.

Notes:

- The callback event carries the updated `Feed`. Read best bid, best ask,
  depth, or book-derived prices from it or through `SignalContext` helpers.
- A multi-level batch (for example a Coinbase-style `l2update` touching many
  levels) is one callback, so a Signal recomputes once from the final Feed
  state rather than once per level.
- Synthetic book callbacks can follow trade cleaning. They refresh
  book-derived Signals from the locally cleaned Feed but are not venue book
  messages. Signal sampling counts each as a book update, and as a BBO change
  when it moves the best bid or offer; a custom Signal should decide
  explicitly whether they count as market events.

## Dependency Callbacks

- A derived Signal lists every Signal it reads in `dependencies()`, stores
  each as a `Dependency`, and resolves them in `resolve_dependencies()`. The
  graph calls that once, after building the context and before any callback.
- A resolved `Dependency` carries the input's index in `SignalContext`, so
  reads index the snapshot `Vec` directly instead of searching the
  `BTreeMap<SignalId, usize>` on every read.
- A scheduled Signal can get two callbacks in one visit:
  1. `on_signal_update` if any dependency's value is dirty.
  2. `on_signal_valid_update` if any dependency's validity changed.
- Value and validity are separate because a dependency can become invalid
  without changing its last number, and that must still reach downstream.
- Most derived Signals share one recompute helper between the two. Some
  differ: `EMA` only invalidates on a validity change if its clock is active.

## Packet-Tail Callbacks

| Phase | Runs | Use for | Dependents notified via |
| --- | --- | --- | --- |
| `on_before_end_of_packet` | After all market updates in the packet, before packet-final consumers sample | Packet-final values (`Accumulator` adds its input if its snap Signal fired) | `on_signal_update` / `on_signal_valid_update`, before end-of-packet consumers sample |
| `on_after_packet` | After packet-final consumers have observed state | Cleanup, mainly resetting impulses | `on_after_packet_signal_changed`, so cleanup does not look like a new market-data event |

The impulse pattern:

1. A feed callback emits an event value and returns `value_dirty = true`.
2. Downstream Signals, Actors, and signal sampling observe it inside the
   packet.
3. `on_after_packet` resets it to the neutral value before the next packet.

Do not use `on_after_packet` for a value downstream consumers must observe in
the same packet.

## Time-Clock Callbacks

`VenueEventLoop` can emit synthetic clock events between packets. They drive
`TimeClock`, signal sampling clock samplers, historical simulation, and live
clock-driven Signals. A clock event has no venue update but runs the same
packet-tail shape:

1. `on_time_clock` sets clock Signals for the timestamp; dependency
   propagation follows.
2. `on_before_end_of_packet` runs so packet-final Signals can react.
3. Samplers and strategy Actors observe packet-final values.
4. `on_time_clock_cleanup` resets clock Signals; their dependents run through
   the normal `on_signal_update` and `on_signal_valid_update`.
5. `on_after_packet` runs as for any packet; its dependents run through
   `on_after_packet_signal_changed`.

- `TimeClock` emits `1.0` on each tick of its interval and resets to `0.0` in
  time-clock cleanup. Depend on one when a Signal should update on a time grid
  without subscribing to market data; `EMA` uses it as its `clock` input.
- How ticks of several intervals interleave, and what each tick does in the
  strategy: [Clock Ticks](../architecture/packet-lifecycle.md#clock-ticks).

## Event Time

- The graph keeps `now_ns`, the timestamp of the event being applied, readable
  as `ctx.now_ns()` in callbacks and `MarketDataEngine::now_ns()` outside.
- Outside live trading, only these set it:
  - `MarketDataEngine::on_update_into`, from each update's timestamp.
  - `on_time_clock`, from the clock event's timestamp.
  - signal sampling, from each `ClockSampler` tick, through
    `MarketDataEngine::set_now_ns`.
- So it holds one value from a packet's first update through its after-packet
  cleanup, including the strategy cycle that responds to the packet. It is
  event time, not the wall clock; order events do not move it.
- Live trading sets it once per packet through
  `MarketDataEngine::set_live_now_ns` to this process's receive time, not the
  recorder timestamp the packet carries. `TimeClock` events fire on the wall
  clock once no packet is waiting and run at the time they fired; `now_ns`
  never steps back, even if the wall clock does. Replay keeps the packets' own
  timestamps (the recorder's receive time). See
  [Timestamps](timestamps.md).
- When `now_ns` changes, `now_subscribed()` Signals get `on_now_changed`, and
  their dependents propagate, before the event itself is applied. For a
  packet, these notifications lead its first `MarketDataEngineCycle`.

**Make a Signal's value depend on elapsed time, never on how many times
`now_ns` changed.** The number of changes depends on who is watching: signal
sampling adds one at every `ClockSampler` tick, while simulation and live
trading have no samplers. A Signal that does a step of work per callback (for
example decaying an EMA by a fixed factor in each `on_now_changed`, or
counting callbacks) gives different values when a `ClockSampler` is added,
removed, or retimed, so signal sampling no longer shows what the strategy
sees. Instead, keep the `now_ns` of the last update and compute from
`ctx.now_ns() - last_ns`, for example decaying by `exp(-elapsed / tau)`; an
extra callback with no other change then leaves the value unchanged.

## Dirty Flags

The most common bug in a new Signal is returning the wrong `SignalUpdate`.

- `value_dirty = true`: downstream Signals should react to this callback as a
  value event.
- `validity_changed = true`: `is_valid` changed.
- Both, when both changed.
- `SignalUpdate::none()`: only when downstream Signals should not run.
- For continuous Signals, `value_dirty` usually means the stored value
  actually changed.
- For impulse or event Signals, `value_dirty` may be true even when the number
  repeats: two consecutive buy trades both emit `+1`, and trade-driven
  dependents must see the second one.

## Where Consumers Fit

Strategy Actors and signal sampling are terminal consumers of the graph;
nothing they output feeds back into Signals.

- Actors run after market-update propagation, then again on the end-of-packet
  path when applicable. They react to valuation Signal value or validity
  changes.
- Signal sampling reads the same graph: intra-packet samplers see
  market-update values, end-of-packet samplers see pre-reset packet-final
  values, and after-packet cleanup prepares the graph for the next packet.

```mermaid
flowchart TD
    Packet["MarketDataPacket"] --> Feed["Feed state update"]
    Feed --> Source["Subscribed source Signals"]
    Source --> Derived["Derived Signals via dependencies"]
    Derived --> BeforeEOP["Before-end-of-packet Signals"]
    BeforeEOP --> Consumers["Actors and signal sampling"]
    Consumers --> Cleanup["After-packet cleanup"]
    Cleanup --> NextPacket["Next packet"]
```
