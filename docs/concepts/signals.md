# Signals

What a Signal is and how the signal graph drives it: values, validity,
impulses, dependencies, and callbacks. To implement one, see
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
  Signals: the feature layer shared by signal sampling, simulation, and live
  Actors.
- Rust implementations live in the `signals` crate (catalog:
  [`crates/signals/SIGNALS.md`](../../crates/signals/SIGNALS.md)); Python
  wrappers under `src/algo_trading/signals/`. Choosing one:
  [Signal Library](../core-workflow/signal-library.md).

## Python Construction

Signals are Python objects until serialized into a Strategy or signal
sampling spec, where nested Signals become deterministic ID references (see
[Object Configuration](../architecture/object-configuration.md)).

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

Every Signal has two output slots: `value` (a `SignalValue`, usually a
number) and `is_valid` (whether consumers may use `value`).

- Actors must check validity; signal sampling writes a blank cell for an
  invalid Signal.
- An invalid Signal may keep its old number; consumers must read `is_valid`.
- Examples: a book field whose level is missing, fixed-notional depth beyond
  displayed depth, a composed Signal with an invalid required dependency.

## Impulses

An impulse Signal carries a value only within the packet that produced it
(`TradeAttrImpulse`, `TradePacketAccumulatorImpulse`):

1. A feed callback emits the event value and returns `value_dirty = true`.
2. Downstream Signals, Actors, and signal sampling observe it inside the
   packet, including in the pre-reset end-of-packet phase, where
   `Accumulator`, `EOPSignalSampler`s, and Actors'
   `on_end_of_packet_signal_changed` read packet-final values.
3. `on_after_packet` resets it to the neutral value before the next packet.

## Dependencies Vs Feed Subscriptions

> Subscribe to the raw event only when your Signal needs the raw event payload.
> Depend on other Signals when your Signal only needs their current output.

- **Feed subscription** (`book_update_subscriptions()`,
  `trade_update_subscriptions()`): the Signal is called with the raw book or
  trade update for those instruments. These are **source** Signals.
- **Dependency** (`dependencies()`): the Signal reads another Signal's output
  from `SignalContext`. These are **derived** Signals. Dependencies are
  validated at startup, sort the graph topologically (if `B` depends on `A`,
  `A` is visited first), and schedule the dependent when an input returns
  dirty flags.
- The two are independent. Depending on `Midpoint(KURU.MONUSDC)` delivers no
  KURU book callbacks; the dependent runs through `on_signal_update` or
  `on_signal_valid_update` only after `Midpoint` returns a dirty
  `SignalUpdate`.
- A trigger (a clock, a trade impulse, an accumulator) is still just a
  dependency. Do not subscribe to a feed to notice that another Signal
  changed.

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

- After the callback returns, the runtime reads `value()` and `is_valid()`
  into the snapshot. Downstream Signals are scheduled only if the flags say
  something changed.
- Exact ordering of every phase:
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

For each normalized book or trade update, `MarketDataEngine` updates the
`Feed` first, then subscribed Signals get the matching callback in
topological order, then the dependency phase runs downstream:

- `on_book_update`: single-level or order-level book changes.
- `on_multi_level_book_update`: venue snapshots and multi-level book
  batches, one callback per batch so a Signal recomputes once from the final
  Feed. Defaults to calling `on_book_update` with an aggregate event.
- `on_trade_update`: trade prints.

The event carries the updated `Feed`; read book state from it or through
`SignalContext` helpers. Synthetic book callbacks follow trade cleaning: they
refresh book-derived Signals from the locally cleaned Feed but are not venue
book messages. Signal sampling counts each as a book update (and a BBO change
when it moves the best bid or offer); a custom Signal should decide
explicitly whether they count as market events.

## Dependency Callbacks

A scheduled derived Signal can get two callbacks in one visit:

1. `on_signal_update` if any dependency's value is dirty.
2. `on_signal_valid_update` if any dependency's validity changed.

They are separate because a dependency can become invalid without changing
its last number. Most derived Signals share one recompute helper; `EMA` only
invalidates on a validity change if its clock is active.

## Packet-Tail Callbacks

| Phase | Runs | Use for | Dependents notified via |
| --- | --- | --- | --- |
| `on_before_end_of_packet` | After all market updates in the packet, before packet-final consumers sample | Packet-final values (`Accumulator` adds its input if its snap Signal fired) | `on_signal_update` / `on_signal_valid_update`, before end-of-packet consumers sample |
| `on_after_packet` | After packet-final consumers have observed state | Cleanup, mainly resetting impulses | `on_after_packet_signal_changed`, so cleanup does not look like a new market-data event |

Do not use `on_after_packet` for a value downstream consumers must observe in
the same packet.

## Time-Clock Callbacks

`VenueEventLoop` emits clock events between packets. A clock event has no
venue update but runs the same packet-tail shape:

1. `on_time_clock` sets clock Signals for the timestamp; dependency
   propagation follows.
2. `on_before_end_of_packet` runs so packet-final Signals can react.
3. Samplers and strategy Actors observe packet-final values.
4. `on_time_clock_cleanup` resets clock Signals; their dependents run through
   the normal `on_signal_update` and `on_signal_valid_update`.
5. `on_after_packet` runs as for any packet; its dependents run through
   `on_after_packet_signal_changed`.

`TimeClock` emits `1.0` on each tick of its interval and resets to `0.0` in
time-clock cleanup. Depend on one to update on a time grid without
subscribing to market data (`EMA` uses it as its `clock`). How ticks of
several intervals interleave:
[Clock Ticks](../architecture/packet-lifecycle.md#clock-ticks).

## Event Time

- The graph keeps `now_ns`, the timestamp of the event being applied, readable
  as `ctx.now_ns()` in callbacks and `MarketDataEngine::now_ns()` outside.
- Outside live trading, only these set it:
  - `MarketDataEngine::on_update_into`, from each update's timestamp.
  - `on_time_clock`, from the clock event's timestamp.
  - signal sampling, from each `ClockSampler` tick, through
    `MarketDataEngine::set_now_ns`.
- It holds one value from a packet's first update through its after-packet
  cleanup, including the strategy's response. Order events do not move it.
- Live trading sets it once per packet (`MarketDataEngine::set_live_now_ns`)
  to this process's receive time, and clock events to the time they fired;
  it never steps back, even if the wall clock does. See
  [Timestamps](timestamps.md).
- When `now_ns` changes, `now_subscribed()` Signals get `on_now_changed`, and
  their dependents propagate, before the event itself is applied. For a
  packet, these notifications lead its first `MarketDataEngineCycle`.

**Make a Signal's value depend on elapsed time, never on how many times
`now_ns` changed.** Signal sampling adds a change at every `ClockSampler`
tick; simulation and live trading do not. A per-callback step (decaying by a
fixed factor in each `on_now_changed`, counting callbacks) makes signal
sampling disagree with the strategy. Keep the last update's `now_ns` and
compute from `ctx.now_ns() - last_ns`, e.g. decay by `exp(-elapsed / tau)`.

## Dirty Flags

The most common bug in a new Signal is returning the wrong `SignalUpdate`.

- `value_dirty = true`: downstream Signals should react as to a value event.
  For continuous Signals, set it when the stored value changed; for impulse
  or event Signals, set it even when the number repeats (two consecutive buy
  trades both emit `+1`, and dependents must see the second).
- `validity_changed = true`: `is_valid` changed. Set both when both changed.
- `SignalUpdate::none()`: only when downstream Signals should not run.

## Where Consumers Fit

Strategy Actors and signal sampling are terminal consumers; nothing they
output feeds back into Signals.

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
