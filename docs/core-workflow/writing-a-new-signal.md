# Writing A New Signal

Write a new Signal when existing Signals cannot express the desired behavior by
composition, especially when the behavior needs complex state or custom callback
timing.

Prefer this order:

1. Compose existing Signals with `Expression`, `LinearCombination`, `Hold`,
   `Accumulator`, or other library Signals.
2. Add a small stateless Signal when the operation is reusable and clearer as a
   named component.
3. Add a stateful Signal when the behavior requires custom packet, book, trade,
   or end-of-packet state.

New Signals should keep deterministic configuration, explicit dependencies, and
clear validity behavior. Python wrappers should produce deterministic IDs from
their parameters so research configs and production configs refer to the same
component graph.

## Rust Shape

A Rust Signal implements the `Signal` trait in
[`crates/signals/src/lib.rs`](../../crates/signals/src/lib.rs). At minimum,
it provides:

- `id()`: the deterministic Signal id from config.
- `dependencies()`: Signal ids this Signal reads from `SignalContext`.
- `resolve_dependencies()`: resolves each stored `Dependency`, for a Signal that
  reads other Signals.
- `value()` and `is_valid()`: the current output slot.

Most Signals also store parsed config fields, subscription lists, current value,
and current validity. The constructor reads a `SignalConfig`, validates required
fields, and returns `Box<dyn Signal>`.

For a compact stateful example, see
[`crates/signals/src/signals/ema.rs`](../../crates/signals/src/signals/ema.rs).
`EMA` depends on `input`, `clock`, and `length`, then updates only when the
clock Signal is valid and nonzero.

## Feed Callbacks

Signals can subscribe directly to market-data callbacks by returning instrument
ids from the subscription methods:

- `book_update_subscriptions()`: receive `on_book_update` for single-level changes.
  Snapshots and level batches use `on_multi_level_book_update`, which by
  default forwards to `on_book_update`.
- `trade_update_subscriptions()`: receive `on_trade_update` for trade prints on
  those instruments.

Use these when the Signal is a source Signal whose value is computed directly
from the feed. Examples include midpoint, book-field, price-for-size, trade
attribute impulse, and market-data counters.

Inside `on_book_update` or `on_trade_update`, read the updated `Feed` from the
event, update internal state, and return a `SignalUpdate` that says whether the
value changed, validity changed, both changed, or nothing changed. Downstream
dependencies are only scheduled when this returned update marks value or
validity dirty.

Feed subscriptions and dependency ordering work together. If multiple Signals
subscribe to the same feed callback, the runtime visits them in topological
order, so a Signal that depends on another Signal will be called after its
dependency. After the feed-callback phase, the runtime propagates dependency
changes through `on_signal_update` and `on_signal_valid_update`.

## End-Of-Packet Callbacks

Some Signals need packet-boundary behavior rather than per-update behavior.
There are two packet-boundary subscription methods:

- `before_end_of_packet_subscribed()`: receive `on_before_end_of_packet` after
  all market-data updates in the packet have run, but before downstream
  end-of-packet sampling.
- `after_packet_subscribed()`: receive `on_after_packet` during cleanup after
  downstream consumers have had a chance to observe packet-final state.

Use `on_before_end_of_packet` for Signals that should emit a packet-final value,
such as accumulators whose output is sampled at end of packet. Use
`on_after_packet` for cleanup, especially impulse-style Signals that should
reset before the next packet.

After a subscribed Signal changes during `on_before_end_of_packet`, ordinary
dependents receive `on_signal_update` or `on_signal_valid_update`. After a
subscribed Signal changes during `on_after_packet`, dependents receive
`on_after_packet_signal_changed` instead. This lets cleanup-driven graphs avoid
using the same callback path as market-data updates.

## Dependencies

A Signal indicates that it reads another Signal by returning that Signal's id
from `dependencies()`. Config constructors usually collect these from
Signal-id parameters:

```rust
let input = required_signal_id_param(config, "input")?;
let clock = required_signal_id_param(config, "clock")?;
let length = required_signal_id_param(config, "length")?;
let dependencies = vec![input.clone(), clock.clone(), length.clone()];
```

Dependencies have three effects:

- The runtime validates that every referenced Signal exists.
- The runtime topologically sorts Signals so dependencies are visited before
  dependents.
- When a dependency returns a dirty `SignalUpdate`, the dependent is scheduled
  for the appropriate Signal callback.

The Signal also stores each of those ids as a `Dependency`, alongside the
`dependencies()` list the runtime wires the graph from:

```rust
input: Dependency::new(input),
clock: Dependency::new(clock),
length: Dependency::new(length),
dependencies,
```

Then implement `resolve_dependencies`, which the graph calls once after building
the context and before any callback:

```rust
fn resolve_dependencies(&mut self, ctx: &SignalContext) {
    self.input.resolve(ctx);
    self.clock.resolve(ctx);
    self.length.resolve(ctx);
}
```

Resolving caches each input's index in `SignalContext`, so callbacks read
`ctx.valid_number(&self.input)`, `ctx.dependency_snapshot(&self.input)`, or
`ctx.dependency_is_valid(&self.input)` instead of searching the context by id.
`resolve_dependencies` defaults to doing nothing, so a stored `Dependency` that
the Signal never resolves panics the first time a callback reads it.

For market-data callbacks, dependencies affect ordering but do not by
themselves subscribe the dependent to the feed. If Signal `B` depends on Signal
`A`, and both subscribe to the same `on_book_update`, `A` is visited first, then
`B`. If only `A` subscribes to `on_book_update`, then `B` is not called during
the feed-callback phase; it is called afterward through `on_signal_update` or
`on_signal_valid_update` if `A` actually changed.

The same rule applies to `on_trade_update`: subscribe directly when the Signal
needs the trade event payload or wants to be a source Signal for that
instrument. Depend on another Signal when it only needs that Signal's output
slot from `SignalContext`.

For end-of-packet callbacks, subscribe directly when the Signal itself must run
at the packet boundary. Otherwise, declare dependencies and let the runtime call
`on_signal_update`, `on_signal_valid_update`, or
`on_after_packet_signal_changed` when upstream packet-boundary work changes a
dependency.

## Signal Update Callbacks

`on_signal_update` and `on_signal_valid_update` are the usual way to react to
dependency changes. Implement these when the Signal should recompute from values
already present in `SignalContext`.

Use `on_signal_update` when a dependency's value changed. Use
`on_signal_valid_update` when a dependency's validity changed. Many Signals
share one helper between both paths; others distinguish them so validity changes
can invalidate output without changing a held value.

This is the right pattern for compositional Signals such as `LinearCombination`,
`Expression`, `Hold`, and `EMA`: they do not need raw book or trade payloads,
only current dependency values and validities.

## Explicit Update Dependencies

Sometimes one Signal is not just an input value; it is the clock or trigger that
drives part of the computational graph. In that case, still include it in
`dependencies()`, but treat its dirty updates explicitly in your signal-update
callback.

`TimeClock` is a source Signal built specifically for this pattern. It emits
`1.0` on each tick of the runtime clock with its interval, then resets to
`0.0` during time-clock cleanup. Downstream Signals can depend on that output as
their clock, so the clock update drives the next part of the graph. See
[`crates/signals/src/signals/time_clock.rs`](../../crates/signals/src/signals/time_clock.rs),
and [Clock Ticks](../architecture/packet-lifecycle.md#clock-ticks) for how
ticks of several intervals interleave and what each tick does in the strategy.

`EMA` shows the downstream side of the same pattern. It depends on:

- `input`: the value being averaged.
- `clock`: the trigger that decides whether this packet should update the EMA.
- `length`: the smoothing parameter.

When any dependency changes, `EMA` receives `on_signal_update`; it then checks
whether `clock` is valid and nonzero before sampling `input`. This makes the
clock Signal the explicit update trigger while keeping `input` and `length`
available through the same dependency graph. See the implementation in
[`crates/signals/src/signals/ema.rs`](../../crates/signals/src/signals/ema.rs).

Use this pattern when the upstream Signal emits meaningful update events, not
just a passive value. Common cases:

- A trade impulse Signal triggers a computation only on trade packets.
- A clock Signal triggers periodic sampling or decay.
- An accumulator or end-of-packet Signal triggers packet-final computation.
- A hold/snapshot Signal copies another Signal only when an update trigger is
  active.

Avoid subscribing to a feed just to notice that another Signal changed. If the
other Signal is the thing that should trigger your computation, depend on it and
react in `on_signal_update`, `on_signal_valid_update`, or
`on_after_packet_signal_changed`.

## Checklist

When adding a Signal:

1. Add the Rust implementation under `crates/signals/src/signals/`.
2. Register the constructor in `SignalRegistry`.
3. Parse all Signal-id parameters into `dependencies()`, store each one the
   Signal reads as a `Dependency`, and resolve them in `resolve_dependencies()`.
4. Add feed or packet subscriptions only for callbacks the Signal truly needs.
5. Return precise `SignalUpdate` flags whenever value or validity changes.
6. Add a Python wrapper that emits deterministic config and ids.
7. Add tests for value updates, validity changes, and callback timing.
8. Add a signal sampling test with at least 200 rows.
9. Include `BookField(instrument, side, field, 0)` for best bid price and
   quantity and best ask quantity and price, plus
   `TradeAttrImpulse(signed_quantity)` and `TradeAttrImpulse(price)`.
10. Review every fixture difference.

Use `TradeSampler(intra_packet=True)` to inspect individual trades.
Use `EOPSignalSampler` to inspect packet-final behavior.
Before changing an existing signal or parser, check signal sampling test coverage.
If coverage is missing, add it and commit it before the behavior change.
See [AGENTS.md](../../AGENTS.md).

See [Signals](../concepts/signals.md),
[Callback Structure](../concepts/callback-structure.md), and
[Use the Signal Library](signal-library.md) for broader context.
