# Signal Library

How to pick and compose library Signals and fit signals for research, and
when to add a new one. The full catalog is
[`crates/signals/SIGNALS.md`](../../crates/signals/SIGNALS.md); validity and
impulse semantics are in [Signals](../concepts/signals.md). Most strategy
features should be compositions of simple Signals, not one large custom Signal.

## Contents

- [Choosing A Signal Shape](#choosing-a-signal-shape)
- [Validity As A First-Class Output](#validity-as-a-first-class-output)
- [Fit Signals](#fit-signals)
- [Common Recipes](#common-recipes)
- [When To Add A New FitSignal](#when-to-add-a-new-fitsignal)
- [When To Add A New Rust Signal](#when-to-add-a-new-rust-signal)

## Choosing A Signal Shape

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

## Validity As A First-Class Output

Actors, PnL mark signals, signal sampling, and strategy simulation all see
invalidity, so encode it in the graph rather than cleaning it in pandas:

- A book-derived price should be invalid when the relevant side or depth is
  missing.
- A fair value should be invalid when a reference venue is too wide, empty, or
  otherwise untrustworthy.
- `Cond(condition, signal_if_true, Invalid())` makes a Signal disappear
  outside a regime; the unselected branch does not affect validity. The same
  holds for `Expression`'s lazy `if(condition, true_value, false_value)`.

Spread-filtered midpoint (also available as `SpreadFilteredMidpointFitSignal`):

```python
from algo_trading.signals import BookField, Cond, Expression, Invalid, Midpoint

instrument = "KURU.MONUSDC"
bid = BookField(instrument, side="bid", field="price")
ask = BookField(instrument, side="ask", field="price")
spread_ok = Expression("(s1 - s0) * 2 / (s1 + s0) <= 0.01", [bid, ask])
fair_value = Cond(spread_ok, Midpoint(instrument), Invalid())
```

## Fit Signals

[`algo_trading.fit_signals`](../../src/algo_trading/fit_signals) wraps a
Signal with fitting metadata (price-centered or zero-centered) and a stable
feature name; recipes wrap a parameterized graph. `get_signal()` returns the
concrete graph.

### Annotation-Only Fit Signals

- `MidpointFitSignal`: `Midpoint` for one instrument.
- `PriceForNotionalFitSignal`: `PriceForNotional` for a quote notional.
- `PriceForSizeFitSignal`: `PriceForSize` for a base quantity.
- `PriceForRestingQuantityFitSignal`: `PriceForRestingQuantity`; requires
  `max_depth_bps`, optional `max_size` cap.

### Construction Recipes

- `SpreadFilteredMidpointFitSignal`: midpoint, invalid when the relative
  spread is too wide.
- `StaticRatioRelativePriceFitSignal`: traded-instrument price adjusted by a
  fixed ratio to a reference instrument.
- `AutoRatioRelativePriceFitSignal`: same, with an observed ratio.
- `EventWeightedEMATradePriceFitSignal`: event-clocked, quantity-weighted
  trade price EMA.
- `VolumeClockedEMATradePriceFitSignal`: trade price EMA whose decay advances
  by observed volume.
- `CumulativeTradeVolumeFitSignal`: accumulated trade volume over the sampled
  window.

### Depth Limits

- `PriceForNotionalFitSignal`, `PriceForSizeFitSignal`, the relative-price fit
  signals, and the `get_pfn_signals`, `get_pfs_signals`, and relative-price
  helpers in `algo_trading.signal_families` default to `max_depth_bps=25` and
  add `_d<bps>` to the feature name. Pass `None` to walk the whole book.
- The raw `PriceForNotional` and `PriceForSize` Signals default to no limit.
  Set `max_depth_bps` on thin books: without it, a stray far-away order can
  dominate the walk, and `invalid_if_out_of_size=True` does not help because
  the stray order counts as depth. Limit semantics are in
  [SIGNALS.md](../../crates/signals/SIGNALS.md#depth-limits).

  ```python
  PriceForNotional("KURU.XAUT0USDC", 1_000, metric="mean", max_depth_bps=25)
  ```

- Large walks on deep books can reach past 25 bps and get priced at the limit;
  pass a wider limit or `None` for those sizes.

## Common Recipes

### Spread-Gated Baseline Price

A PnL mark signal or the current-price column in a fit; emits midpoint while
the relative spread is at most 1%, otherwise invalid:

```python
from algo_trading.fit_signals import SpreadFilteredMidpointFitSignal

baseline = SpreadFilteredMidpointFitSignal(
    "KURU.MONUSDC",
    max_relative_spread=0.01,
).get_signal()
```

### Fixed-Notional Cross-Venue Fair Value

```python
from algo_trading.signals import LinearCombination, PriceForNotional

fair_value = LinearCombination(
    weights=[0.7, 0.3],
    signals=[
        PriceForNotional("COINBASE.MONUSD", 10_000, metric="mean", max_depth_bps=25),
        PriceForNotional("BINANCE.MONUSDTP", 10_000, metric="mean", max_depth_bps=25),
    ],
)
```

`PriceForNotional` defaults to `invalid_if_out_of_size=True`; set `False` to
fall back to the outermost available level instead.

### Event-Weighted Recent Trade Price

Trades, not time, drive the update (`WeightedEMA` over trade price and
quantity impulses):

```python
from algo_trading.fit_signals import EventWeightedEMATradePriceFitSignal

recent_trade_price = EventWeightedEMATradePriceFitSignal(
    instrument="COINBASE.MONUSD",
    length=40,
).get_signal()
```

### Relative Price Adjustment

Applies the reference instrument's move (current price vs a short EMA) to a
short EMA of the traded instrument:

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

## When To Add A New FitSignal

Add a Python `FitSignal` (no Rust needed) when a composed graph recurs across
scripts, needs a stable feature name, or needs `price_centered` metadata. Keep
one-off experiment code in a research script until the pattern repeats.

## When To Add A New Rust Signal

Only when composition cannot express the behavior cleanly:

- it needs direct access to raw book, trade, blockchain, or packet metadata.
- it has state that must update at a specific callback phase.
- the composed graph would be very large or easy to misuse.

Then follow [Writing A New Signal](writing-a-new-signal.md).
