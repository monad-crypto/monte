# Signal Library

Use this page to pick and compose built-in Signals in Python (without writing
Rust) for fair-value models, book/trade features, and regime guards. New to how
Signals work? Read [Signals](../concepts/signals.md) first.

Key rules:

- **Compose building blocks when they fit, or write a Rust Signal when
  needed.** Both workflows are first-class; composing simple library Signals is
  usually cleaner when existing pieces express the idea.
- **Validity is an output, not a cleaning step.** Actors, PnL mark signals,
  signal sampling, and strategy simulation all see it.
  `Cond(condition, signal, Invalid())` makes a Signal disappear outside a
  regime.
- **The unselected branch does not count.** An invalid unselected branch of
  `Cond` or of `Expression`'s `if(...)` does not make the result invalid.
- **Fit signals** (`algo_trading.fit_signals`) add fitting metadata and a
  stable feature name; `get_signal()` returns the concrete graph.
- **Limit book walks on thin books with `max_depth_bps`.** Without it a stray
  far-away order can dominate `PriceForNotional` or `PriceForSize`. The fit
  signals and signal families default to 25 bps, so their feature names carry
  `_d25`; deep walks may need a wider limit.
- **Add a Python `FitSignal` for a recurring recipe, or a new Rust Signal**
  when custom state, callback timing, or logic is cleaner than a large
  composition.

Catalog: [Signal Types](../reference/signal-types.md). Validity and impulses:
[Signals](../concepts/signals.md). Implementing one:
[Writing A New Signal](writing-a-new-signal.md).

## Contents

- [Choosing A Signal Shape](#choosing-a-signal-shape)
- [Validity As A First-Class Output](#validity-as-a-first-class-output)
- [Common Recipes](#common-recipes)
- [Fit Signals](#fit-signals)
- [When To Add A New FitSignal](#when-to-add-a-new-fitsignal)
- [When To Add A New Rust Signal](#when-to-add-a-new-rust-signal)

## Choosing A Signal Shape

Start with the simplest object that can express the idea:

| Need | Prefer |
| --- | --- |
| Best executable reference price | `Midpoint`, `PriceForNotional`, `PriceForSize`, or `PriceForRestingQuantity` |
| Reference price leaning toward the thinner side of the best level, optionally without our own orders | `Microprice` |
| One book field for diagnostics or formulas | `BookField` |
| Trade-time impulse or recent trade price | `TradeAttrImpulse`, `TradePacketAccumulatorImpulse`, `Hold`, `EMA`, `WeightedEMA`, or `VolumeClockedEMA` |
| Fixed formula over existing values | `Expression` |
| Linear fitted fair value | `LinearCombination` |
| Market-regime gate with validity semantics | `Cond(..., real_signal, Invalid())` |
| Snapshot latest value when a trigger fires | `Hold` |
| Packet-local accumulation | `Accumulator` |
| Window statistics in one row: totals, ranges, averages | `Aggregate` with `EndSampler` |
| Periodic sampling or decay | `TimeClock` plus `EMA` |
| Recent range or dispersion of a value, or where it sits in that range | `BollingerBand` (`upper`, `lower`, `percent_b`) on the same clock as an `EMA` |

## Validity As A First-Class Output

Invalidity is not just a pandas cleaning step: Actors, PnL mark signals,
signal sampling, and strategy simulation all see it. Patterns:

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

instrument = "KURU2.MONUSDC"
bid = BookField(instrument, side="bid", field="price")
ask = BookField(instrument, side="ask", field="price")
spread_ok = Expression("(s1 - s0) * 2 / (s1 + s0) <= 0.01", [bid, ask])
fair_value = Cond(spread_ok, Midpoint(instrument), Invalid())
```

The same construction is available as
`SpreadFilteredMidpointFitSignal` in `algo_trading.fit_signals.book`.

## Common Recipes

### Spread-Gated Baseline Price

Use as a PnL mark signal or as the current price column in a fit:

```python
from algo_trading.fit_signals import SpreadFilteredMidpointFitSignal

baseline = SpreadFilteredMidpointFitSignal(
    "KURU2.MONUSDC",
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

- `PriceForNotional` defaults to `invalid_if_out_of_size=True`. Set it to
  `False` to fall back to the outermost available level instead of becoming
  invalid.
- On thin books, set `max_depth_bps` on `PriceForNotional` or
  `PriceForSize`: levels more than that many basis points from the best level
  are ignored. Without it, a stray far-away order can dominate the walk; for
  example, a 2-cent bid behind about $1,000 of real XAUt0 depth priced a
  $1,000 sale near zero.
  - `invalid_if_out_of_size=True` alone does not protect against this: a
    large enough stray order counts as available depth.
  - Depth missing inside the limit makes the signal invalid. With
    `invalid_if_out_of_size=False`, it is priced at the limit when the limit
    cut off a level, as in `PriceForRestingQuantity`.
  - If the book simply ends inside the limit, it is priced at the last level,
    as without a limit; the limit changes nothing unless it excludes a level.

```python
PriceForNotional("KURU2.XAUT0USDC", 1_000, metric="mean", max_depth_bps=25)
```

- `PriceForNotionalFitSignal`, `PriceForSizeFitSignal`, the relative-price
  fit signals, and the `get_pfn_signals`, `get_pfs_signals`, and
  relative-price helpers in `algo_trading.signal_families` default to
  `max_depth_bps=25`, so their feature names carry `_d25`.
- Large walks on deep books can reach past 25 bps (50k MON walks often do),
  and that depth is then priced at the limit. Pass a wider limit for those
  sizes, or `max_depth_bps=None` to walk the whole book.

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
    instrument="KURU2.MONUSDC",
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

## Fit Signals

Common compositions live in
[`algo_trading.fit_signals`](../../src/algo_trading/fit_signals). A fit
signal:

- annotates a Signal with metadata for fitting, such as whether it is
  price-centered or zero-centered.
- may encode a standard recipe, wrapping lower-level Signals in a small
  parameterized class; `get_signal()` returns the concrete graph.

### Annotation-Only Fit Signals

Fitting metadata and a stable feature name around one underlying Signal:

- `MidpointFitSignal`: wraps `Midpoint` for one instrument.
- `PriceForNotionalFitSignal`: size-aware book price for a target quote
  notional, backed by `PriceForNotional`. `max_depth_bps` ignores far-away
  levels and adds `_d<bps>` to the feature name. It defaults to 25; pass
  `None` to walk the whole book.
- `PriceForSizeFitSignal`: size-aware book price for a target base quantity,
  backed by `PriceForSize`, with the same `max_depth_bps` and default.
- `PriceForRestingQuantityFitSignal`: book price inferred from resting quantity
  across one or more levels, backed by `PriceForRestingQuantity`. The underlying
  signal requires `max_depth_bps`, and can optionally cap resting quantity with
  `max_size`.

### Construction Recipes

These build a nontrivial graph from lower-level Signals:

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
- `TopOfBookImbalanceFitSignal`: best-level quantity imbalance,
  `(bid_quantity - ask_quantity) / (bid_quantity + ask_quantity)`, in
  `[-1, 1]`. Invalid, like `MicropriceFitSignal`, when a side is empty or
  the book is crossed. Zero-centered.
- `MicropriceFitSignal`: wraps `Microprice`, the midpoint moved toward the
  best-level side with less resting quantity, `(bid * ask_quantity + ask *
  bid_quantity) / (bid_quantity + ask_quantity)`. Invalid when the book is
  empty on a side or crossed, like `Midpoint`; a locked book gives the shared
  price. `exclude_own_orders` defaults to true: the recorded books a fit
  samples never show our orders, so live the model reads the book without
  them too. `Microprice` itself defaults to false.
- `TradeFlowImbalanceFitSignal`: net aggressor flow as a fraction of recent
  volume, in `[-1, 1]`: a bias-corrected `VolumeClockedEMA` of trade side
  weighted by quantity, so the first trades count only for their own volume.
  `half_life` is in traded quantity. Zero-centered.

## When To Add A New FitSignal

Add a Python `FitSignal` when a graph is useful for fitting and should have a
stable feature name or metadata. It needs no new Rust Signal if composition
can express it. Good candidates:

- a recurring book-price recipe with standard parameters.
- a feature that needs `price_centered=True` or `False` metadata for fitting.
- a multi-Signal construction that would otherwise be copied across scripts.

Keep bespoke experiment code in a research script until the pattern repeats.

## When To Add A New Rust Signal

Only when existing pieces cannot express the behavior cleanly, that is,
composition would hide important state, need custom callback timing, or be
harder to reason about than a named component. Common reasons:

- it needs direct access to raw book, trade, blockchain, or packet metadata.
- it has state that must update at a specific callback phase.
- the composed graph would be very large or easy to misuse.
- the behavior is reusable enough to deserve a named validated config type.

Then follow [Writing A New Signal](writing-a-new-signal.md).
