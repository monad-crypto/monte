# Signal Library

The signal catalog is in
[`crates/signals/SIGNALS.md`](../../crates/signals/SIGNALS.md).

Use the library first when building research features. Many strategy features
should be expressible as compositions of simple Signals rather than one large
custom Signal. This page explains how to choose a signal family.
It also explains when to add a signal.

## Choosing A Signal Shape

Start with the simplest object that can express the idea:

| Need | Prefer |
| --- | --- |
| Best executable reference price | `Midpoint`, `PriceForNotional`, `PriceForSize`, or `PriceForRestingQuantity` |
| One book field for diagnostics or formulas | `BookField` |
| Trade-time impulse or recent trade price | `TradeAttrImpulse`, `TradePacketAccumulatorImpulse`, `Hold`, `EMA`, `WeightedEMA`, or `VolumeClockedEMA` |
| Fixed formula over existing values | `Expression` |
| Linear fitted fair value | `LinearCombination` |
| Market-regime gate with validity semantics | `Cond(..., real_signal, Invalid())` |
| Snapshot latest value when a trigger fires | `Hold` |
| Packet-local accumulation | `Accumulator` |
| Periodic sampling or decay | `TimeClock` plus `EMA` |

Write a new Rust Signal only when composition would hide important state,
require custom callback timing, or produce a graph that is harder to reason
about than a named reusable component.

## Validity As A First-Class Output

Do not treat invalidity as only a pandas cleaning step. Actors, PnL mark
signals, signal sampling, and strategy simulation all see Signal validity.

Useful patterns:

- A book-derived price should be invalid when the relevant side or depth is
  missing.
- A fair value should be invalid when a reference venue is too wide, empty, or
  otherwise not trustworthy.
- A `Cond` is valid only when its condition and selected branch are valid. The
  unselected branch does not affect output validity.
- `Cond(condition, signal_if_true, Invalid())` is the standard way to make a
  Signal disappear outside a regime.
- `Expression` supports lazy `if(condition, true_value, false_value)`, so an
  invalid unselected branch does not make the expression invalid.

Example spread-filtered midpoint:

```python
from algo_trading.signals import BookField, Cond, Expression, Invalid, Midpoint

instrument = "KURU.MONUSDC"
bid = BookField(instrument, side="bid", field="price")
ask = BookField(instrument, side="ask", field="price")
spread_ok = Expression("(s1 - s0) * 2 / (s1 + s0) <= 0.01", [bid, ask])
fair_value = Cond(spread_ok, Midpoint(instrument), Invalid())
```

The same construction is available as
`SpreadFilteredMidpointFitSignal` in `algo_trading.fit_signals.book`.

## Fit Signals

Common signal compositions live in
[`algo_trading.fit_signals`](../../src/algo_trading/fit_signals). Fit signals
serve two related purposes:

- They annotate a signal with metadata used when preparing data for fitting
  routines, such as whether the signal is price-centered or zero-centered.
- They encode recipes for standard useful signal constructions, wrapping
  lower-level Signals behind a small parameterized class and exposing the
  concrete signal graph with `get_signal()`.

### Annotation-Only Fit Signals

These fit signals mostly provide fitting metadata and a stable feature name
around a single underlying Signal:

- `MidpointFitSignal`: wraps `Midpoint` for one instrument.
- `PriceForNotionalFitSignal`: size-aware book price for a target quote
  notional, backed by `PriceForNotional`. `max_depth_bps` ignores far-away
  levels and adds `_d<bps>` to the feature name. It defaults to 25; pass
  `None` to walk the whole book.
- `PriceForSizeFitSignal`: size-aware book price for a target base quantity,
  backed by `PriceForSize`, with an optional `max_depth_bps` that behaves the
  same way but defaults to `None`.
- `PriceForRestingQuantityFitSignal`: book price inferred from resting quantity
  across one or more levels, backed by `PriceForRestingQuantity`. The underlying
  signal requires `max_depth_bps`, and can optionally cap resting quantity with
  `max_size`.

### Construction Recipes

These fit signals build a more nontrivial signal graph from lower-level Signals:

- `SpreadFilteredMidpointFitSignal`: midpoint that becomes invalid when the
  relative spread is too wide.
- `StaticRatioRelativePriceFitSignal`: traded-instrument price adjusted by a
  fixed ratio to a reference instrument. Both book walks are limited by
  `max_depth_bps`, which defaults to 25 and adds `_d<bps>` to the feature name.
- `AutoRatioRelativePriceFitSignal`: traded-instrument price adjusted by an
  observed ratio to a reference instrument, with the same `max_depth_bps`.
- `EventWeightedEMATradePriceFitSignal`: event-clocked, quantity-weighted trade
  price EMA.
- `VolumeClockedEMATradePriceFitSignal`: trade price EMA whose decay advances
  by observed volume.
- `CumulativeTradeVolumeFitSignal`: accumulated trade volume over the sampled
  window.

## Common Recipes

### Spread-Gated Baseline Price

Use as a PnL mark signal or as the current price column in a fit:

```python
from algo_trading.fit_signals import SpreadFilteredMidpointFitSignal

baseline = SpreadFilteredMidpointFitSignal(
    "KURU.MONUSDC",
    max_relative_spread=0.01,
).get_signal()
```

This emits midpoint while the relative spread is at most one percent, otherwise
it is invalid.

### Fixed-Notional Cross-Venue Fair Value

Use fixed-notional book prices when displayed size matters:

```python
from algo_trading.signals import LinearCombination, PriceForNotional

fair_value = LinearCombination(
    weights=[0.7, 0.3],
    signals=[
        PriceForNotional("COINBASE.MONUSD", 10_000, metric="mean"),
        PriceForNotional("BINANCE.MONUSDTP", 10_000, metric="mean"),
    ],
)
```

`PriceForNotional` defaults to `invalid_if_out_of_size=True`. Set it to `False`
when the valuation should fall back to the outermost available level instead of
becoming invalid.

On thin books, set `max_depth_bps` on `PriceForNotional` or `PriceForSize`.
Levels priced more than that many basis points from the best level are ignored.
Without it, a stray far-away order can dominate the walk. For example, a
2-cent bid behind about $1,000 of real XAUt0 depth priced a $1,000 sale near
zero. Depth missing inside the limit makes the signal invalid. With
`invalid_if_out_of_size=False`, it is priced at the limit when the limit cut
off a level, as in `PriceForRestingQuantity`. If the book simply ends inside
the limit, it is priced at the last level, as without a limit, so the limit
changes nothing unless it excludes a level. `invalid_if_out_of_size=True` alone
does not protect against this: a large enough stray order counts as available
depth.

```python
PriceForNotional("KURU.XAUT0USDC", 1_000, metric="mean", max_depth_bps=25)
```

`PriceForNotionalFitSignal`, the relative-price fit signals, and the
`get_pfn_signals`, `get_pfs_signals`, and relative-price helpers in
`algo_trading.signal_families` default to `max_depth_bps=25`, so their feature
names carry `_d25`. Large walks on deep books can reach past
25 bps: 50k MON walks often do. That depth is then priced at the limit, so pass
a wider limit for those sizes, or `max_depth_bps=None` to walk the whole book.

### Event-Weighted Recent Trade Price

Use when trades, not time, should drive the update:

```python
from algo_trading.fit_signals import EventWeightedEMATradePriceFitSignal

recent_trade_price = EventWeightedEMATradePriceFitSignal(
    instrument="COINBASE.MONUSD",
    length=40,
).get_signal()
```

This composes trade price and trade quantity impulses with `WeightedEMA`.

### Relative Price Adjustment

Use relative-price recipes when a reference instrument should explain moves in
the traded instrument:

```python
from algo_trading.fit_signals import StaticRatioRelativePriceFitSignal

relative = StaticRatioRelativePriceFitSignal(
    instrument="KURU.MONUSDC",
    ref_instrument="COINBASE.MONUSD",
    traded_size=10_000,
    ref_size=10_000,
    ema_length=100,
    ratio=1.0,
).get_signal()
```

The recipe compares the current reference price to a short EMA of that
reference, then applies the reference move to a short EMA of the traded
instrument.

## When To Add A New FitSignal

Add a Python `FitSignal` wrapper when the Signal graph is useful for fitting
and should have a stable feature name or metadata. A new `FitSignal` does not
need a new Rust Signal if it can be expressed by composition.

Good candidates:

- a recurring book-price recipe with standard parameters.
- a feature that needs `price_centered=True` or `False` metadata for fitting.
- a multi-Signal construction that would otherwise be copied across scripts.

Keep bespoke experiment code in a research script until the pattern repeats.

## When To Add A New Rust Signal

Add a Rust Signal when existing pieces cannot express the behavior cleanly.
Common reasons:

- it needs direct access to raw book, trade, blockchain, or packet metadata.
- it has state that must update at a specific callback phase.
- the composed graph would be very large or easy to misuse.
- the behavior is reusable enough to deserve a named validated config type.

Before adding one, read [Writing A New Signal](writing-a-new-signal.md) and
[Callback Structure](../concepts/callback-structure.md).
