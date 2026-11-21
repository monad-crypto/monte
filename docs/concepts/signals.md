# Signals

What a Signal is: its value and validity, impulses, and how Signals depend on
each other. For anyone reading or composing Signals.

- How the graph calls a Signal, packet by packet:
  [Signal Callbacks](signal-callbacks.md).
- Implementing one in Rust:
  [Writing A New Signal](../core-workflow/writing-a-new-signal.md).

## Contents

- [Overview](#overview)
- [Python Construction](#python-construction)
- [Validity](#validity)
- [Impulses](#impulses)
- [Dependencies Vs Feed Subscriptions](#dependencies-vs-feed-subscriptions)

## Overview

- **A Signal is a deterministic value** computed from market data or from
  other Signals.
- **Signals are the shared feature layer.** Signal sampling, replay, and live
  Actors all read the same Signals.
- **Rust implementations** live in the `signals` crate; the catalog of
  built-in Signals is [Signal Types](../reference/signal-types.md).
- **Python wrappers** live under `src/algo_trading/signals/`.
- **To pick from the library,** see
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

Every Signal has two outputs:

| Output | Meaning |
| --- | --- |
| `value` | A `SignalValue`, usually a number. |
| `is_valid` | Whether consumers may use `value`. |

- **Actors must check validity.** Signal sampling writes a blank cell for an
  invalid Signal.
- **Read `is_valid`, not the number.** An invalid Signal may keep its old
  number internally.
- **Examples of invalidity:**
  - a book field when the requested level is missing.
  - fixed-notional depth when displayed depth is insufficient.
  - a composed Signal when a required dependency is invalid.

## Impulses

An impulse Signal carries a value only within the packet that produced it.
`TradeAttrImpulse` and `TradePacketAccumulatorImpulse` are impulses.

- **They update during a packet,** so downstream consumers observe the packet
  value.
- **They reset in after-packet cleanup,** after the pre-reset end-of-packet
  phase.
- **Packet-final consumers read them before the reset.** `Accumulator`,
  signal sampling's `EOPSignalSampler` rows, and Actors'
  `on_end_of_packet_signal_changed` decisions all observe the pre-reset
  end-of-packet phase.

The phases are in
[Packet-Tail Callbacks](signal-callbacks.md#packet-tail-callbacks).

## Dependencies Vs Feed Subscriptions

> Subscribe to the raw event only when your Signal needs the raw event payload.
> Depend on other Signals when your Signal only needs their current output.

| | Feed subscription | Dependency |
| --- | --- | --- |
| Declared by | `book_update_subscriptions()`, `trade_update_subscriptions()` | `dependencies()` |
| Signal kind | **Source** Signal | **Derived** Signal |
| Called with | The raw book or trade update for those instruments | Nothing raw: it reads other Signals' outputs from `SignalContext` |

Dependencies are used to:

- validate that every referenced Signal exists.
- topologically sort the graph: if `B` depends on `A`, `A` is always visited
  before `B` within a propagation pass. Unrelated Signals run in Signal ID
  order; see [Signal Order](../architecture/packet-lifecycle.md#signal-order).
- schedule the dependent when an input returns dirty flags.

How the two interact:

- **They are independent.** Depending on `Midpoint(KURU.MONUSDC)` does not
  deliver KURU book callbacks; the dependent is called after `Midpoint`
  returns a dirty `SignalUpdate`.
- **Shared subscriptions run in order.** If `A` and `B` both subscribe to the
  same feed callback, `A` is visited first.
- **A dependent runs only if its input changed.** If only `A` subscribes, `B`
  is not called in the feed-callback phase; it runs afterwards through
  `on_signal_update` or `on_signal_valid_update`, and only if `A` changed.
- **A trigger is still just a dependency.** For a clock, a trade impulse, or
  an accumulator that drives part of the graph, depend on it. Do not
  subscribe to a feed to notice that another Signal changed.
