# Writing A New Signal

How to implement, register, and test a new Rust Signal. Read
[Signals](../concepts/signals.md) first for validity, impulses, dependencies,
dirty flags, and which callback to use.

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

Whatever you write needs deterministic configuration and IDs, explicit
dependencies, and clear validity behavior.

## Rust Shape

A Signal implements the `Signal` trait in
[`crates/signals/src/lib.rs`](../../crates/signals/src/lib.rs). At minimum:

- `id()`: the deterministic Signal ID from config.
- `dependencies()`: IDs of Signals it reads from `SignalContext`.
- `resolve_dependencies()`: resolves each stored `Dependency`, for a Signal
  that reads other Signals.
- `value()` and `is_valid()`: the current output slots.

Every other method defaults to no subscriptions and `SignalUpdate::none()`;
override only what the behavior needs (see
[Choosing The Right Callback](../concepts/signals.md#choosing-the-right-callback)).
The constructor reads a `SignalConfig`, validates required fields, and
returns `Box<dyn Signal>`. Compact stateful example:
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

An unresolved `Dependency` panics the first time a callback reads it
(`resolve_dependencies()` defaults to doing nothing). Read inputs in
callbacks with:

- `ctx.valid_number(&self.input)`: the number, only when the dependency is
  valid.
- `ctx.dependency_snapshot(&self.input)`: the full `SignalValue`, for
  non-numeric values.
- `ctx.dependency_is_valid(&self.input)`: validity alone.

## Practical Patterns

### Source Book Signal

```rust
fn book_update_subscriptions(&self) -> &[InstrumentId] {
    &self.book_update_subscriptions
}

fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
    let next = compute_from_feed(ctx, &event.feed);
    self.set_number_and_validity(next)
}
```

Override `on_multi_level_book_update` only when the touched-level vector
matters.

### Source Trade Impulse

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

The trade callback marks the value dirty even if the size repeats.

### Derived Signal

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

Share one helper unless validity changes need different handling.

### Triggered Signal

List a trigger in `dependencies()` like any input and check it explicitly in
`on_signal_update`. `EMA` depends on `input`, `clock` (the trigger, usually a
`TimeClock`), and `length`, and samples `input` only when `clock` is valid and
nonzero.

### Packet-Final Signal

Updates once per packet from final dependency state, for accumulators and
end-of-packet snapshots.

```rust
fn before_end_of_packet_subscribed(&self) -> bool {
    true
}

fn on_before_end_of_packet(&mut self, ctx: &SignalContext) -> SignalUpdate {
    self.recompute_from_packet_final_state(ctx)
}
```

## Common Mistakes

- **Wrong dirty flags**, the most common bug; see
  [Dirty Flags](../concepts/signals.md#dirty-flags).
- **Reading an undeclared Signal.** Never read a Signal from `SignalContext`
  unless it is in `dependencies()`; a feed subscription is not one.
- **Reading your own output from context.** `SignalContext` holds other
  Signals' last refreshed outputs; keep your own state on `self`.
- **Ignoring validity changes.** If an input becomes invalid, the Signal must
  usually invalidate or stop updating.
- **Counting callbacks instead of elapsed time**; see
  [Event Time](../concepts/signals.md#event-time).

## Checklist

1. Add the implementation under `crates/signals/src/signals/`.
2. Register the constructor in `SignalRegistry`.
3. Parse every Signal-ID parameter into `dependencies()`, store each one the
   Signal reads as a `Dependency`, and resolve them in
   `resolve_dependencies()`.
4. Add feed or packet subscriptions only for callbacks the Signal needs.
5. Return precise `SignalUpdate` flags.
6. Add a Python wrapper under `src/algo_trading/signals/` that emits
   deterministic config and IDs.
7. Add tests (below).

## Testing

- Rust unit tests for value updates, validity-only changes, and callback
  timing: market-update callbacks, end-of-packet behavior, and after-packet
  cleanup, for whichever phases the Signal uses.
- A signal sampling test (`tests/test_*signal_sampling*.py`) with at least
  200 rows and the market context columns required by
  [AGENTS.md](../../AGENTS.md) "New Signals". Sample with
  `TradeSampler(intra_packet=True)` for individual trades or
  `EOPSignalSampler` for packet-final behavior; an `Expression` such as
  `signal > X` samples only meaningful changes.
- Review every fixture difference.
- Before changing an existing Signal, check its signal sampling coverage; if
  missing, add it and commit it before the behavior change.

See [Signal Sampling](signal-sampling.md) for samplers and specs.
