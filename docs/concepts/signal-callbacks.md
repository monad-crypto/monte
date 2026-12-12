# Signal Callbacks

- **A callback returns dirty flags, not a value.** It reads other Signals
  from a snapshot, updates its own state, and returns a `SignalUpdate`; the
  runtime then reads `value()` and `is_valid()`.
- **The flags decide whether downstream Signals run.** Returning the wrong
  `SignalUpdate` is the most common bug in a new Signal. An impulse may be
  dirty even when its number repeats.
- **Pick the callback by what the Signal needs:** a book or trade
  subscription for the raw event, a dependency for another Signal's output,
  `on_before_end_of_packet` for a packet-final value, `on_after_packet` to
  reset an impulse.
- **Never use `on_after_packet` for a value consumers must see in the same
  packet;** it runs after they have observed it.
- **`now_ns` is event time, not the wall clock,** and how often it changes
  depends on who is watching. Compute from elapsed time, never per callback.

For anyone implementing a Signal in Rust. Read [Signals](signals.md) first.
Exact phase order: [Packet Lifecycle](../architecture/packet-lifecycle.md).
Step by step:
[Writing A New Signal](../core-workflow/writing-a-new-signal.md).

## Contents

- [The Callback Model](#the-callback-model)
- [Dirty Flags](#dirty-flags)
- [Choosing The Right Callback](#choosing-the-right-callback)
- [Market-Data Callbacks](#market-data-callbacks)
- [Dependency Callbacks](#dependency-callbacks)
- [Packet-Tail Callbacks](#packet-tail-callbacks)
- [Time-Clock Callbacks](#time-clock-callbacks)
- [Event Time](#event-time)
- [Where Consumers Fit](#where-consumers-fit)

## The Callback Model

- **A packet flows through the graph in order.** It updates one or more
  Feeds, subscribed source Signals react, derived Signals recompute from
  dependency values, and packet-tail callbacks give impulse and packet-final
  Signals a defined place to emit or reset.
- **Callbacks read a snapshot.** The runtime keeps every Signal's output in
  `SignalContext`. A callback reads dependencies from it, updates its own
  state on `self`, and returns a `SignalUpdate`:

  ```rust
  SignalUpdate {
      value_dirty: bool,
      validity_changed: bool,
  }
  ```

- **`SignalUpdate` does not carry the new value.** After the callback returns,
  the runtime calls the Signal's `value()` and `is_valid()` and refreshes its
  snapshot.
- **Downstream Signals are scheduled only if the flags say something
  changed;** see [Dirty Flags](#dirty-flags).

## Dirty Flags

The most common bug in a new Signal is returning the wrong `SignalUpdate`.

| Return | When |
| --- | --- |
| `value_dirty = true` | Downstream Signals should react to this callback as a value event. |
| `validity_changed = true` | `is_valid` changed. |
| Both | Both changed. |
| `SignalUpdate::none()` | Only when downstream Signals should not run. |

- **Continuous Signals:** `value_dirty` usually means the stored value
  actually changed.
- **Impulse or event Signals:** `value_dirty` may be true even when the number
  repeats. Two consecutive buy trades both emit `+1`, and trade-driven
  dependents must see the second one.

## Choosing The Right Callback

| Signal behavior | Declare | Implement | Examples |
| --- | --- | --- | --- |
| Reads the current book when source book data changes | `book_update_subscriptions()` | `on_book_update`; optionally `on_multi_level_book_update` | `Midpoint`, `BookField`, `PriceForSize`, `PriceForNotional` |
| Reads trade prints | `trade_update_subscriptions()` | `on_trade_update` | `TradeAttrImpulse`, trade counters |
| Recomputes from other Signal values | `dependencies()` and `resolve_dependencies()` | `on_signal_update`, often `on_signal_valid_update` | `Expression`, `LinearCombination`, `Hold`, `EMA` |
| Emits a packet-final value after all updates in the packet | `before_end_of_packet_subscribed()`, plus dependencies for inputs | `on_before_end_of_packet` | `Accumulator` |
| Emits an event inside the packet, then resets before the next | `after_packet_subscribed()` | `on_after_packet` | `TradeAttrImpulse`, `TradePacketAccumulatorImpulse` |
| Reacts to cleanup-driven changes from upstream impulses | `dependencies()` and `resolve_dependencies()` | `on_after_packet_signal_changed` | stateless derived Signals (`Expression`, `Cond`, `LinearCombination`) that must reflect reset impulse values; stateful EMA-family Signals do not resample during cleanup |
| Reacts to synthetic wall-clock events | `time_clock_interval_ns()` | `on_time_clock` (only on ticks of a clock with that interval) and `on_time_clock_cleanup` | `TimeClock` |
| Reads the time of the event being applied | `now_subscribed()` | `on_now_changed`, reading `ctx.now_ns()` | `Now` |
| Reads this strategy's own resting orders, which only a live strategy hands the graph | `own_resting_order_subscriptions()` | `on_own_resting_orders_update`, reading `ctx.own_resting_orders(instrument)` | `Microprice` with `exclude_own_orders` |

## Market-Data Callbacks

For each normalized book or trade update:

1. `MarketDataEngine` updates the `Feed` first.
2. Subscribed Signals get the matching callback, in
   [topological order](../architecture/packet-lifecycle.md#signal-order):
   - `on_book_update`: single-level or order-level book changes.
   - `on_multi_level_book_update`: venue snapshots and multi-level book
     batches. Defaults to calling `on_book_update` with an aggregate event.
   - `on_trade_update`: trade prints.
3. Each Signal's snapshot is refreshed after its callback; dirty flags
   schedule dependents.
4. The dependency phase runs `on_signal_update` and `on_signal_valid_update`
   downstream, in topological order.

- **The event carries the updated `Feed`.** Read best bid, best ask, depth, or
  book-derived prices from it or through `SignalContext` helpers.
- **A multi-level batch is one callback.** A Coinbase-style `l2update`
  touching many levels makes a Signal recompute once from the final Feed
  state, not once per level.
- **Synthetic book callbacks can follow trade cleaning.** They refresh
  book-derived Signals from the locally cleaned Feed but are not venue book
  messages. Signal sampling counts each as a book update, and as a BBO change
  when it moves the best bid or offer. A custom Signal should decide
  explicitly whether they count as market events.

## Dependency Callbacks

- **Declare and resolve.** A derived Signal lists every Signal it reads in
  `dependencies()`, stores each as a `Dependency`, and resolves them in
  `resolve_dependencies()`. The graph calls that once, after building the
  context and before any callback.
- **Reads are direct.** A resolved `Dependency` carries the input's index in
  `SignalContext`, so reads index the snapshot `Vec` instead of looking the
  ID up in the signal index map each time.
- **A scheduled Signal can get two callbacks in one visit:**
  1. `on_signal_update` if any dependency's value is dirty.
  2. `on_signal_valid_update` if any dependency's validity changed.
- **Value and validity are separate** because a dependency can become invalid
  without changing its last number, and that must still reach downstream.
- **Most derived Signals share one recompute helper** between the two. Clocked
  EMA-family Signals (`EMA`, `WeightedEMA`, `BollingerBand`) also sample on
  validity changes while their clock is active, deduplicating per propagation
  pass via `SignalContext::propagation_id()` so combined value and validity
  updates apply once.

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

- **`TimeClock` emits `1.0`** on each tick of its interval and resets to `0.0`
  in time-clock cleanup. Depend on one when a Signal should update on a time
  grid without subscribing to market data; `EMA` uses it as its `clock`
  input.
- **Several intervals interleave** as described in
  [Clock Ticks](../architecture/packet-lifecycle.md#clock-ticks), which also
  covers what each tick does in the strategy.
- **[Candle replay](../core-workflow/candle-replay.md)** resets `TimeClock`
  and advances `PreviousPacket` together after sampling. If a custom Signal
  needs to see the clock reset, implement `on_after_packet_signal_changed`.
  The reset does not trigger `on_signal_update` or `on_signal_valid_update`.

## Event Time

The graph keeps `now_ns`, the timestamp of the event being applied. Read it
as `ctx.now_ns()` in callbacks and `MarketDataEngine::now_ns()` outside.

- **Outside live trading, only these set it:**
  - `MarketDataEngine::on_update_into`, from each update's timestamp.
  - `on_time_clock`, from the clock event's timestamp.
  - candle replay, from the exclusive end of each candle.
  - signal sampling, from each `ClockSampler` tick, through
    `MarketDataEngine::set_now_ns`.
- **It is event time, not the wall clock.** It holds one value from a
  packet's first update through its after-packet cleanup, including the
  strategy cycle that responds to the packet. Order events do not move it.
- **Live trading sets it to this process's receive time,** once per packet
  through `MarketDataEngine::set_live_now_ns`, not the recorder timestamp the
  packet carries. Replay keeps the packets' own timestamps (the recorder's
  receive time). See [Timestamps](timestamps.md).
- **Live clock events run at the time they fired.** `TimeClock` events fire
  on the wall clock once no packet is waiting. `now_ns` never steps back,
  even if the wall clock does.
- **`now_subscribed()` Signals hear first.** When `now_ns` changes they get
  `on_now_changed`, and their dependents propagate, before the event itself
  is applied. For a packet, these notifications lead its first
  `MarketDataEngineCycle`.

### Depend on elapsed time, not on callback count

The number of `now_ns` changes depends on who is watching: signal sampling
adds one at every `ClockSampler` tick, while simulation and live trading have
no samplers.

- **Wrong:** a step of work per callback, such as decaying an EMA by a fixed
  factor in each `on_now_changed`, or counting callbacks. Its values change
  when a `ClockSampler` is added, removed, or retimed, so signal sampling no
  longer shows what the strategy sees.
- **Right:** keep the `now_ns` of the last update and compute from
  `ctx.now_ns() - last_ns`, for example decaying by `exp(-elapsed / tau)`. An
  extra callback with no other change then leaves the value unchanged.

## Where Consumers Fit

Strategy Actors and signal sampling are terminal consumers of the graph;
nothing they output feeds back into Signals.

- **Actors** run after market-update propagation, then again on the
  end-of-packet path when applicable. They react to valuation Signal value or
  validity changes.
- **Signal sampling** reads the same graph: intra-packet samplers see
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
