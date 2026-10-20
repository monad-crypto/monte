# Signals

Signals are deterministic values computed from market data or other signals.
They are the core feature layer used by signal sampling, replay, and live actors.

The detailed signal reference lives in
[Valuation Signals](../../crates/valuation/SIGNALS.md). Python wrappers live in
the package under `src/algo_trading/signals/`.

See [Writing A New Signal](../core-workflow/writing-a-new-signal.md) when the
existing Signal library cannot express the behavior you need.

## Python Construction

Signals are ordinary Python objects until they are serialized into a Strategy or
Signal sampling spec. Nested Signals serialize as deterministic ID references, while
the top-level spec includes the full Signal definitions.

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

Signals carry a value and a validity flag. Actors must check signal validity.
Signal sampling writes a blank sample table cell for an invalid signal. Examples:

- a book field is invalid when the requested level is missing.
- fixed-notional depth can be invalid when displayed depth is insufficient.
- a composed signal is invalid when a required dependency is invalid.

## Impulses

`TradeAttrImpulse` and `TradePacketAccumulatorImpulse` are impulse signals. They
update during a packet, let downstream consumers observe the packet value, then
reset during after-packet cleanup after the pre-reset end-of-packet phase.

Signals that need packet-final impulse values, such as `Accumulator`, use the
pre-reset end-of-packet phase. Signal sampling `EOPSignalSampler` rows and Strategy
Actor `on_end_of_packet_signal_changed` decisions observe this phase before
after-packet impulse cleanup.
