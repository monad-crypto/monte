# Callback Structure

The signal graph is callback-driven. A market-data packet updates one or more
Feeds, subscribed Signals react, derived Signals recompute from dependency
values, and packet-tail callbacks give impulse and packet-final Signals a
well-defined place to emit or reset.

This page is written for people adding new Signals. If you only remember one
thing, remember this:

> Subscribe to the raw event only when your Signal needs the raw event payload.
> Depend on other Signals when your Signal only needs their current output.

The detailed packet-by-packet order is documented in
[Packet Lifecycle](../architecture/packet-lifecycle.md). This page explains the
conceptual model and the callback choices a new Signal author needs.

## The Mental Model

Every Signal owns two output slots:

- `value`: a `SignalValue`, usually a number.
- `is_valid`: whether downstream consumers may use `value`.

The runtime stores a snapshot of every Signal output in `SignalContext`.
Callbacks read dependencies from that context, update their own internal state,
and return a `SignalUpdate`:

```rust
SignalUpdate {
    value_dirty: bool,
    validity_changed: bool,
}
```

`SignalUpdate` does not carry the new value. After a callback returns, the
runtime calls the Signal's `value()` and `is_valid()` methods and refreshes the
context snapshot. Downstream Signals are scheduled only if the returned dirty
flags say something changed.

The dependency graph is topologically sorted. If `B` depends on `A`, then `A`
is always visited before `B` within a propagation pass.

## Choosing The Right Callback

Use this table when deciding how a new Signal should update.

| Signal behavior | Declare | Implement | Typical examples |
| --- | --- | --- | --- |
| Reads the current book for an instrument when source book data changes | `book_update_subscriptions()` | `on_book_update`; optionally `on_multi_level_book_update` | `Midpoint`, `BookField`, `PriceForSize`, `PriceForNotional` |
| Reads trade prints for an instrument | `trade_update_subscriptions()` | `on_trade_update` | `TradeAttrImpulse`, trade counters |
| Recomputes from other Signal values | `dependencies()` and `resolve_dependencies()` | `on_signal_update` and often `on_signal_valid_update` | `Expression`, `LinearCombination`, `Hold`, `EMA` |
| Emits a packet-final value after all updates in the packet | `before_end_of_packet_subscribed()`, plus `dependencies()` and `resolve_dependencies()` for inputs | `on_before_end_of_packet` | `Accumulator` |
| Emits an event inside the packet, then resets before the next packet | `after_packet_subscribed()` | `on_after_packet` | `TradeAttrImpulse`, `TradePacketAccumulatorImpulse` |
| Reacts to cleanup-driven changes from upstream impulses | `dependencies()` and `resolve_dependencies()` | `on_after_packet_signal_changed` | clocked or impulse-driven derived Signals |
| Reacts to synthetic wall-clock events | `time_clock_subscribed()` | `on_time_clock` and `on_time_clock_cleanup` | `TimeClock` |
| Reads the time of the event being applied | `now_subscribed()` | `on_now_changed`, reading `ctx.now_ns()` | `Now` |

Dependencies and feed subscriptions are separate. A Signal that depends on
`Midpoint(KURU.MONUSDC)` does not automatically receive KURU book callbacks. It
will be called after `Midpoint` returns a dirty `SignalUpdate`.

## Market-Data Callbacks

Market-data callbacks are for source Signals, meaning Signals whose value is
computed directly from a Feed update.

For each normalized book or trade update:

1. `MarketDataEngine` updates the `Feed` first.
2. It dispatches the matching callback to subscribed Signals in topological
   order:
   - `on_book_update` for single-level or order-level book changes.
   - `on_multi_level_book_update` for snapshots and multi-level book batches.
   - `on_trade_update` for trade prints.
3. After each Signal callback, the runtime refreshes that Signal's snapshot in
   `SignalContext`.
4. If the callback returned dirty flags, downstream Signals are scheduled.
5. The dependency phase runs downstream `on_signal_update` and
   `on_signal_valid_update` callbacks in topological order.

The callback event contains the updated `Feed` view. If your Signal needs best
bid, best ask, depth, or book-derived prices, read them from the event's Feed
or through helpers on `SignalContext`.

Multi-level book updates are intentionally one callback. A Coinbase-style
`l2update` batch that touches many levels should usually produce one Signal
recompute from the final Feed state, not one recompute per touched level.

Synthetic book callbacks can be emitted after trade cleaning. They refresh
book-derived Signals from the locally cleaned Feed, but they are not source
venue book messages. Signal sampling counts each one as a book update, and as
a BBO change when it moves the best bid or offer; custom Signals should decide
explicitly whether synthetic callbacks should count as market events.

## Dependency Callbacks

Dependency callbacks are for derived Signals. These Signals do not need the raw
book or trade payload; they need other Signal outputs.

A derived Signal must list every Signal it reads in `dependencies()`. The
runtime uses that list to:

1. Validate that all inputs exist.
2. Topologically order the graph.
3. Schedule the derived Signal when an input returns dirty flags.

A derived Signal also stores each input it reads as a `Dependency` and resolves
it in `resolve_dependencies()`, which the graph calls once after building the
context and before any callback. A resolved `Dependency` carries that Signal's
index in `SignalContext`, so a callback reads the snapshot `Vec` directly
instead of searching the context's `BTreeMap<SignalId, usize>` on every read.

During the dependency phase, each scheduled Signal can receive two callbacks in
one visit:

1. `on_signal_update` if any dependency's value path is dirty.
2. `on_signal_valid_update` if any dependency's validity changed.

Value and validity are separate because both matter to trading logic. A
dependency can become invalid without changing its last numeric value, and that
must still reach downstream Signals.

Most derived Signals share one recompute helper between the two callbacks. For
example, a midpoint-spread expression may recompute on either value changes or
validity changes. Other Signals treat them differently. `EMA`, for example,
only invalidates on a validity change if its clock is active.

## Packet-Tail Callbacks

Some Signals are about the whole packet rather than one market update.

### Before End Of Packet

`on_before_end_of_packet` runs after all market updates in the packet have
updated Feeds and Signals, but before packet-final consumers sample state.

Use it when downstream code should observe a packet-final value. `Accumulator`
uses this phase: it waits until all updates in the packet are done, then adds
its input if its snap Signal fired.

If a Signal changes in this phase, normal dependency propagation runs. That
means downstream Signals receive `on_signal_update` and
`on_signal_valid_update` before end-of-packet consumers sample.

### After Packet

`on_after_packet` runs after packet-final consumers have had a chance to
observe state. Use it for cleanup.

Impulse Signals usually follow this pattern:

1. A feed callback emits an event value and returns `value_dirty = true`.
2. Downstream Signals, Actors, and signal sampling can observe that event inside the
   packet.
3. `on_after_packet` resets the value to the neutral value before the next
   packet.

After-packet changes do not use the normal dependency callbacks. Dependents are
called through `on_after_packet_signal_changed`. This keeps cleanup work from
looking like a new source market-data event.

## Time-Clock Callbacks

`VenueEventLoop` can emit synthetic clock events between real market-data
packets. These are used by `TimeClock`, signal sampling clock samplers, historical
simulation, and live runtime clock-driven Signals.

A time-clock event has no venue update, but it still runs the packet-tail
shape:

1. `on_time_clock` sets clock Signals for the timestamp.
2. Normal dependency propagation runs from those clock changes.
3. `on_before_end_of_packet` runs so packet-final Signals can react to the
   clock pulse.
4. Consumers such as samplers or strategy Actors can observe the
   packet-final values.
5. `on_time_clock_cleanup` resets clock Signals, and their dependents run
   through the normal `on_signal_update` and `on_signal_valid_update`.
6. `on_after_packet` runs as for any packet; its dependents run through
   `on_after_packet_signal_changed`.

Use a `TimeClock` dependency when a Signal should update on a time grid without
subscribing to market-data updates.

## Event Time

The graph keeps `now_ns`, the timestamp of the event it is applying, readable
from any callback as `ctx.now_ns()` and outside the graph as
`MarketDataEngine::now_ns()`. `MarketDataEngine::on_update_into` sets it from
each update's timestamp, `on_time_clock` from the clock event's, and signal
sampling from each `ClockSampler` tick's, through `MarketDataEngine::set_now_ns`.
Nothing else does, so it holds one value from a packet's first update through
its after-packet cleanup, including the strategy cycle that responds to the
packet. It is event time, not the wall clock, and order events do not move it.

Live trading reads a different clock: `now_ns` is when this process received
the packet, set once per packet through `MarketDataEngine::set_live_now_ns`,
not the recorder's timestamp the packet carries. `TimeClock` events fire on
the wall clock once no packet is waiting and run at the time they fired, though
`on_time_clock` still receives each tick's scheduled time. It never steps
back, even if the wall clock does. Replay has no such clock and
keeps the packets' own timestamps, which are when the recorder received them
(see [Timestamps](timestamps.md)).

When `now_ns` changes, `now_subscribed()` Signals get `on_now_changed` and
their dependents propagate before the event itself is applied. For a packet
those notifications lead the packet's first `MarketDataEngineCycle`.

**Make a Signal's value depend on elapsed time, never on how many times
`now_ns` changed.** How often it changes depends on who is watching: signal
sampling adds a change at every `ClockSampler` tick, and strategy simulation
and live trading have no samplers. A Signal that does a step of work per
callback, for example decaying an EMA by a fixed factor in each
`on_now_changed`, or counting callbacks, gives different values when a
`ClockSampler` is added, removed, or retimed. Then signal sampling no longer
shows what the strategy sees. Instead, keep the `now_ns` of the last update
and compute from `ctx.now_ns() - last_ns`, for example decaying by
`exp(-elapsed / tau)`. Then an extra callback with no other change leaves the
value unchanged.

## Returning Correct Dirty Flags

The most common bug in a new Signal is returning the wrong `SignalUpdate`.

Use these rules:

- Return `value_dirty = true` when downstream Signals should react to this
  callback as a value event.
- Return `validity_changed = true` when `is_valid` changed.
- Return both when both changed.
- Return `SignalUpdate::none()` only when downstream Signals should not run.

For ordinary continuous Signals, `value_dirty` usually means the stored value
actually changed. For impulse or event Signals, `value_dirty` may be true even
when the numeric value is the same as before. Example: two consecutive buy
trades both emit `+1`; downstream trade-driven Signals still need to see the
second event.

When a Signal becomes invalid, it may keep its old numeric value internally.
That is acceptable because consumers must check `is_valid`. The important part
is returning `validity_changed = true` if validity changed.

## Writing A Signal: Practical Patterns

### Source Book Signal

Use this when the Signal reads book state directly.

```rust
fn book_update_subscriptions(&self) -> &[InstrumentId] {
    &self.book_update_subscriptions
}

fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
    let next = compute_from_feed(ctx, &event.feed);
    self.set_number_and_validity(next)
}
```

If multi-level batches should be recomputed once from the final book, rely on
the default `on_multi_level_book_update`, which calls `on_book_update` with an
aggregate event. Override it only when the touched-level vector matters.

### Source Trade Impulse

Use this when each trade is an event.

```rust
fn trade_update_subscriptions(&self) -> &[InstrumentId] {
    &self.trade_update_subscriptions
}

fn after_packet_subscribed(&self) -> bool {
    true
}

fn on_trade_update(&mut self, _ctx: &SignalContext, event: &FeedTradeUpdate) -> SignalUpdate {
    self.value = SignalValue::Number(event.update.size);
    self.is_valid = true;
    SignalUpdate {
        value_dirty: true,
        validity_changed: false,
    }
}

fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
    self.set_number_and_validity(Some(0.0))
}
```

The event callback marks the value dirty even if the same size repeats. The
cleanup callback resets the impulse after consumers have observed it.

### Derived Signal

Use this when the Signal reads other Signal outputs.

```rust
fn dependencies(&self) -> &[SignalId] {
    &self.dependencies
}

fn resolve_dependencies(&mut self, ctx: &SignalContext) {
    self.input.resolve(ctx);
}

fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
    self.recompute(ctx)
}

fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
    self.recompute(ctx)
}
```

Inside `recompute`, read each input with `ctx.valid_number(&self.input)`, which
returns the number only when that dependency is valid. Use
`ctx.dependency_snapshot(&self.input)` when the Signal needs a non-numeric
`SignalValue`, and `ctx.dependency_is_valid(&self.input)` when it needs validity
alone. Do not read a Signal from context unless it appears in `dependencies()`.

### Packet-Final Signal

Use this when the Signal should update once per packet from final dependency
state.

```rust
fn before_end_of_packet_subscribed(&self) -> bool {
    true
}

fn on_before_end_of_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
    self.recompute_from_packet_final_state(ctx)
}
```

This is the right place for accumulators and end-of-packet snapshots. Do not
use `on_after_packet` if downstream consumers need to observe the value in the
same packet.

## Common Mistakes

- **Depending on a Signal is not a feed subscription.** If you need the raw
  trade or book event payload, subscribe to that feed directly.
- **Subscribing to a feed is not a dependency.** If you read another Signal
  from `SignalContext`, list it in `dependencies()`.
- **Every `Dependency` needs resolving.** `resolve_dependencies()` defaults to
  doing nothing, so a Signal that stores a `Dependency` and does not override it
  panics the first time a callback reads that input.
- **Context is a snapshot.** During a callback, use `self` for your own current
  mutable state. Use `SignalContext` for other Signals' last refreshed outputs.
- **Validity changes need callbacks too.** If an input becomes invalid, a
  downstream Signal must usually invalidate or stop updating.
- **Impulse Signals often dirty same-valued outputs.** Event identity can matter
  even when the number repeats.
- **Cleanup belongs after packet.** Packet-final values belong before end of
  packet; neutralizing impulses belongs after packet.
- **Tests should include timing.** Add tests for market-update callbacks,
  validity-only changes, end-of-packet behavior, and after-packet cleanup when
  the Signal uses those phases.

## Where Consumers Fit

Signals form the shared signal graph. Strategy Actors and signal sampling are
terminal consumers of that graph.

- Strategy Actors run after market-update Signal propagation, then again at the
  end-of-packet path when applicable. Actors can react to valuation Signal value
  or validity changes, but Actor outputs do not feed back into Signals.
- Signal sampling samples rows from the same Signal graph. Intra-packet samplers see
  market-update values. End-of-packet samplers see pre-reset packet-final
  values. After-packet cleanup prepares the graph for the next packet.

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

For a step-by-step trace of the full packet path, see
[Packet Lifecycle](../architecture/packet-lifecycle.md). For implementation
steps, see [Writing A New Signal](../core-workflow/writing-a-new-signal.md).
