# Writing A New Signal

- **Compose first.** Prefer composing library Signals, then a small stateless
  Signal, and write a stateful one only when the behavior needs custom state
  or callback timing.
- **Implement `id()`, `dependencies()`, `resolve_dependencies()`, `value()`,
  and `is_valid()`.** Every other method defaults to no subscriptions and a
  no-op callback; override only what the behavior needs.
- **Read only Signals listed in `dependencies()`, and resolve every
  `Dependency`.** An unresolved one panics the first time a callback reads it.
  A dependency is not a feed subscription, and a feed subscription is not a
  dependency.
- **Return precise dirty flags;** wrong ones are the most common bug. An
  impulse may be dirty when its number repeats, and resets in
  `on_after_packet`.
- **Compute from elapsed time, never per callback,** or signal sampling and
  the strategy diverge.
- **Done means:** registered in `SignalRegistry` and `ValidationRegistry`, a Python wrapper with
  deterministic IDs, documented in [Signal Types](../reference/signal-types.md),
  Rust unit tests, and a signal sampling test of at least 200 rows with market
  context columns.

Read [Signals](../concepts/signals.md) first. Callback rules:
[Signal Callbacks](../concepts/signal-callbacks.md). Samplers and specs:
[Signal Sampling](signal-sampling.md).

## Contents

- [When To Write One](#when-to-write-one)
- [Rust Shape](#rust-shape)
- [Dependencies](#dependencies)
- [Practical Patterns](#practical-patterns)
- [Common Mistakes](#common-mistakes)
- [Checklist](#checklist)
- [Testing](#testing)

## When To Write One

Prefer, in order:

1. Compose existing Signals: `Expression`, `LinearCombination`, `Hold`,
   `Accumulator`, and the rest of the [Signal Library](signal-library.md).
2. A small stateless Signal, when the operation is reusable and clearer as a
   named component.
3. A stateful Signal, when the behavior needs custom packet, book, trade, or
   end-of-packet state or callback timing.

Whatever you write must have deterministic configuration, explicit
dependencies, and clear validity behavior. Its Python wrapper must produce
deterministic IDs from its parameters, so research and production configs
refer to the same component graph.

## Rust Shape

A Signal implements the `Signal` trait in
[`crates/signals/src/lib.rs`](../../crates/signals/src/lib.rs). At minimum:

- `id()`: the deterministic Signal ID from config.
- `dependencies()`: IDs of Signals it reads from `SignalContext`.
- `resolve_dependencies()`: resolves each stored `Dependency`, for a Signal
  that reads other Signals.
- `value()` and `is_valid()`: the current output slots.

Every other method has a default: no subscriptions, and callbacks that return
`SignalUpdate::none()` (except `on_multi_level_book_update`, which forwards to
`on_book_update`). Override only what the behavior needs (see
[Choosing The Right Callback](../concepts/signal-callbacks.md#choosing-the-right-callback)).

Most Signals also store parsed config fields, subscription lists, and the
current value and validity. The constructor reads a `SignalConfig`, validates
required fields, and returns `Box<dyn Signal>`.

For a compact stateful example, see
[`crates/signals/src/signals/ema.rs`](../../crates/signals/src/signals/ema.rs).

## Dependencies

Collect Signal-ID parameters into the `dependencies()` list, and store each
one the Signal reads as a `Dependency`:

```rust
let input = required_signal_id_param(config, "input")?;
let clock = required_signal_id_param(config, "clock")?;
let length = required_signal_id_param(config, "length")?;
let dependencies = vec![input.clone(), clock.clone(), length.clone()];

// in the struct literal:
input: Dependency::new(input),
clock: Dependency::new(clock),
length: Dependency::new(length),
dependencies,
```

Resolve each one in `resolve_dependencies`:

```rust
fn resolve_dependencies(&mut self, ctx: &SignalContext) {
    self.input.resolve(ctx);
    self.clock.resolve(ctx);
    self.length.resolve(ctx);
}
```

Then read inputs in callbacks with:

- `ctx.valid_number(&self.input)`: the number, only when the dependency is
  valid.
- `ctx.dependency_snapshot(&self.input)`: the full `SignalValue`, for
  non-numeric values.
- `ctx.dependency_is_valid(&self.input)`: validity alone.

## Practical Patterns

### Source Book Signal

Reads book state directly.

```rust
fn book_update_subscriptions(&self) -> &[InstrumentId] {
    &self.book_update_subscriptions
}

fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
    let next = compute_from_feed(ctx, &event.feed);
    self.set_number_and_validity(next)
}
```

The default `on_multi_level_book_update` calls `on_book_update` once with an
aggregate event, so the Signal recomputes once from the final book. Override
it only when the touched-level vector matters.

### Source Trade Impulse

Treats each trade as an event.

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

The trade callback marks the value dirty even if the same size repeats; the
cleanup callback resets the impulse after consumers have observed it.

### Derived Signal

Reads other Signals' outputs.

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

Share one helper between the two callbacks unless validity changes need
different handling (for example, invalidating output without changing a held
value).

### Triggered Signal

When an upstream Signal is a trigger rather than a passive value, still list
it in `dependencies()` and check it explicitly in `on_signal_update`.

- `EMA` depends on `input` (value averaged), `clock` (trigger), and `length`
  (smoothing). On any dependency change it gets `on_signal_update`, then
  samples `input` only if `clock` is valid and nonzero.
- `TimeClock`
  ([`time_clock.rs`](../../crates/signals/src/signals/time_clock.rs)) is the
  usual clock: `1.0` on each tick, `0.0` after time-clock cleanup.
- Other triggers: a trade impulse (compute only on trade packets), an
  accumulator or end-of-packet Signal (packet-final computation), a hold
  trigger (copy another Signal only when active).

### Packet-Final Signal

Updates once per packet from final dependency state, so end-of-packet
consumers see it. The right place for accumulators and end-of-packet
snapshots.

```rust
fn before_end_of_packet_subscribed(&self) -> bool {
    true
}

fn on_before_end_of_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
    self.recompute_from_packet_final_state(ctx)
}
```

## Common Mistakes

- **Wrong dirty flags.** The most common bug; see
  [Dirty Flags](../concepts/signal-callbacks.md#dirty-flags).
- **Depending on a Signal is not a feed subscription.** If you need the raw
  trade or book payload, subscribe to that feed.
- **Subscribing to a feed is not a dependency.** Never read a Signal from
  `SignalContext` unless it is in `dependencies()`.
- **Every `Dependency` needs resolving.** `resolve_dependencies()` defaults to
  doing nothing, so an unresolved `Dependency` panics the first time a
  callback reads it.
- **Context is a snapshot.** Use `self` for your own current state and
  `SignalContext` for other Signals' last refreshed outputs.
- **Validity changes need handling too.** If an input becomes invalid, a
  downstream Signal must usually invalidate or stop updating.
- **Impulses often dirty same-valued outputs.** Event identity can matter even
  when the number repeats.
- **Packet-final before end of packet; cleanup after packet.** Neutralizing
  impulses belongs in `on_after_packet`.
- **Elapsed time, not callback counts.** A value that changes per
  `on_now_changed` call diverges between signal sampling and the strategy; see
  [Event Time](../concepts/signal-callbacks.md#event-time).

## Checklist

1. Add the implementation under `crates/signals/src/signals/`.
2. Register the type name in both `SignalRegistry::with_builtins()`
   (`crates/signals/src/lib.rs`), which builds the Signal, and
   `ValidationRegistry::default()` (`crates/config/src/validation.rs`),
   which validates every signal sampling and strategy config.
   `every_built_in_signal_type_passes_config_validation` fails if they differ.
3. Parse every Signal-ID parameter into `dependencies()`, store each one the
   Signal reads as a `Dependency`, and resolve them in
   `resolve_dependencies()`.
4. Add feed or packet subscriptions only for callbacks the Signal needs.
5. Return precise `SignalUpdate` flags whenever value or validity changes.
6. Add a Python wrapper that emits deterministic config and IDs.
7. Document its parameters and behavior in
   [Signal Types](../reference/signal-types.md).
8. Add tests (below).

## Testing

- Rust unit tests for value updates, validity-only changes, and callback
  timing: market-update callbacks, end-of-packet behavior, and after-packet
  cleanup, for whichever phases the Signal uses.
- A signal sampling test (`tests/test_*signal_sampling*.py`), per
  [AGENTS.md](../../AGENTS.md) "New Signals":
  - at least 200 rows, sampled at interesting points in time.
  - `TradeSampler(intra_packet=True)` to inspect individual trades, or
    `EOPSignalSampler` to inspect packet-final behavior. An `Expression` such
    as `signal > X` can sample only meaningful changes.
  - market context columns: `BookField(instrument, side, field, 0)` for best
    bid price and quantity and best ask quantity and price, plus
    `TradeAttrImpulse(signed_quantity)` and `TradeAttrImpulse(price)`.
- Review every fixture difference.
- Before changing an existing Signal or venue parser, check its signal
  sampling coverage. If it is missing, add it and commit it before the
  behavior change.

See [Signal Sampling](signal-sampling.md) for samplers and specs.
