# Fit Signals

Common Signal wrappers and multi-Signal recipes live in
[`algo_trading.fit_signals`](../../src/algo_trading/fit_signals).

A **FitSignal** is a small parameterized Python class that wraps a built-in
[Signal](README.md) (or composes several of them) to add two things needed for
model fitting:

- **Fitting metadata:** whether the feature is `price_centered` (same units as
  the traded price) or `zero_centered` (a dimensionless or signed feature like
  imbalance or cumulative volume).
- **A stable feature name:** `.name` produces a deterministic column name for
  sampling and regression tables, and `.get_signal()` returns the concrete
  Signal graph that Rust executes.

Back to the full built-in catalog: [Signal Library](README.md).

## Contents

- [Annotation-Only Fit Signals](#annotation-only-fit-signals)
- [Construction Recipes](#construction-recipes)
- [Common Usage Examples](#common-usage-examples)
- [When To Add A New FitSignal](#when-to-add-a-new-fitsignal)

## Annotation-Only Fit Signals

These add fitting metadata and a stable feature name around a single underlying
Rust Signal. Note that some choose different defaults than the raw Signal for
offline fitting and live parity.

### MidpointFitSignal

- **Wraps:** [`Midpoint`](midpoint.md)
- **Centered:** `price_centered`
- **Feature name:** `midpt_<instrument>`
- **Notes:** Direct wrapper around `Midpoint(instrument)`.

### MicropriceFitSignal

- **Wraps:** [`Microprice`](microprice.md)
- **Centered:** `price_centered`
- **Feature name:** `microprice_<instrument>` (or `microprice_incl_own_<instrument>` when `exclude_own_orders=False`)
- **Defaults:** `exclude_own_orders=True` (unlike raw `Microprice`, which
  defaults to `False`). Recorded books sampled during a fit never show our own
  orders, so live the fitted model reads the book without them too.

### PriceForNotionalFitSignal

- **Wraps:** [`PriceForNotional`](price-for-notional.md)
- **Centered:** `price_centered`
- **Feature name:** `pfn_<notional>[_d<bps>]_<instrument>` (or `pfn_<metric>_...` when `metric != "mean"`)
- **Defaults:** `metric="mean"`, `invalid_if_out_of_size=False`,
  `max_depth_bps=25` (unlike raw `PriceForNotional`, which defaults to
  `invalid_if_out_of_size=True` and `max_depth_bps=None`). Pass
  `max_depth_bps=None` to walk the whole book, or a wider limit for deep walks.

### PriceForSizeFitSignal

- **Wraps:** [`PriceForSize`](price-for-size.md)
- **Centered:** `price_centered`
- **Feature name:** `pfs_<quantity>[_d<bps>]_<instrument>` (or `pfs_<metric>_...` when `metric != "mean"`)
- **Defaults:** `metric="mean"`, `invalid_if_out_of_size=False`,
  `max_depth_bps=25` (same depth-limit behavior as `PriceForNotionalFitSignal`).

### PriceForRestingQuantityFitSignal

- **Wraps:** [`PriceForRestingQuantity`](price-for-resting-quantity.md)
- **Centered:** `price_centered`
- **Feature name:** `pfrq_<metric>_l<levels>_d<max_depth_bps>[_max<max_size>]_<instrument>`
- **Defaults:** `levels=1`, `metric="mean"`, `max_size=None`; `max_depth_bps` is
  required.

## Construction Recipes

These compose a nontrivial graph from lower-level Signals.

### SpreadFilteredMidpointFitSignal

- **Composes:** [`BookField`](book-field.md), [`Expression`](expression.md),
  [`Cond`](cond.md), [`Midpoint`](midpoint.md), [`Invalid`](invalid.md)
- **Centered:** `price_centered`
- **Behavior:** Emits `Midpoint(instrument)` while the relative spread
  `(ask - bid) * 2 / (ask + bid)` is at most `max_relative_spread` (default
  `0.01`), otherwise `Invalid`.

### StaticRatioRelativePriceFitSignal

- **Composes:** [`PriceForNotional`](price-for-notional.md), [`EMA`](ema.md),
  [`TimeClock`](time-clock.md), [`Constant`](constant.md),
  [`Expression`](expression.md)
- **Centered:** `price_centered`
- **Behavior:** Adjusts a short EMA of the traded instrument's book price by
  `ratio * (ref_price - ref_ema)`. Both book walks use `invalid_if_out_of_size=False`
  and default to `max_depth_bps=25` (adding `_d25` to the feature name).

### AutoRatioRelativePriceFitSignal

- **Composes:** [`PriceForNotional`](price-for-notional.md), [`EMA`](ema.md),
  [`TimeClock`](time-clock.md), [`Hold`](hold.md), [`Constant`](constant.md),
  [`Expression`](expression.md)
- **Centered:** `price_centered`
- **Behavior:** Like `StaticRatioRelativePriceFitSignal`, but estimates the
  ratio from the observed move of short vs. long EMAs on both instruments and
  latches it with `Hold` whenever `abs(ref_delta) > tol`. Uses the same
  `max_depth_bps=25` default.

### EventWeightedEMATradePriceFitSignal

- **Composes:** [`TradeAttrImpulse`](trade-attr-impulse.md),
  [`Expression`](expression.md), [`WeightedEMA`](weighted-ema.md),
  [`Constant`](constant.md)
- **Centered:** `price_centered`
- **Behavior:** Event-clocked, quantity-weighted trade-price EMA that updates on
  each nonzero trade quantity.

### VolumeClockedEMATradePriceFitSignal

- **Composes:** [`TradeAttrImpulse`](trade-attr-impulse.md),
  [`VolumeClockedEMA`](volume-clocked-ema.md), [`Constant`](constant.md)
- **Centered:** `price_centered`
- **Behavior:** Trade-price EMA whose decay advances by observed traded quantity
  (`half_life` in base units).

### CumulativeTradeVolumeFitSignal

- **Composes:** [`TradePacketAccumulatorImpulse`](trade-packet-accumulator-impulse.md),
  [`Accumulator`](accumulator.md)
- **Centered:** `zero_centered`
- **Behavior:** Monotonic cumulative traded quantity over the sampled window.

### TopOfBookImbalanceFitSignal

- **Composes:** [`BookField`](book-field.md), [`Expression`](expression.md),
  [`Cond`](cond.md), [`Invalid`](invalid.md)
- **Centered:** `zero_centered`
- **Behavior:** Best-level quantity imbalance,
  `(bid_quantity - ask_quantity) / (bid_quantity + ask_quantity)`, in `[-1, 1]`.
  Invalid, like `MicropriceFitSignal`, when either side is empty or the book is
  crossed.

### TradeFlowImbalanceFitSignal

- **Composes:** [`TradeAttrImpulse`](trade-attr-impulse.md),
  [`VolumeClockedEMA`](volume-clocked-ema.md), [`Constant`](constant.md)
- **Centered:** `zero_centered`
- **Behavior:** Net aggressor flow as a fraction of recent volume, in
  `[-1, 1]`: a bias-corrected `VolumeClockedEMA` of trade side (`+1` / `-1`)
  weighted by trade quantity, so the first trades count only for their own
  volume. `half_life` is in traded quantity. Invalid until the first trade.

## Common Usage Examples

### Spread-Gated Baseline Price

Use as a PnL mark signal or as the current price column in a fit:

```python
from algo_trading.fit_signals import SpreadFilteredMidpointFitSignal

baseline = SpreadFilteredMidpointFitSignal(
    "KURU2.MONUSDC",
    max_relative_spread=0.01,
).get_signal()
```

### Event-Weighted Recent Trade Price

Use when trades, not time, should drive the update:

```python
from algo_trading.fit_signals import EventWeightedEMATradePriceFitSignal

recent_trade_price = EventWeightedEMATradePriceFitSignal(
    instrument="COINBASE.MONUSD",
    length=40,
).get_signal()
```

### Relative Price Adjustment

Use when a reference instrument should explain moves in the traded instrument:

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

## When To Add A New FitSignal

Add a Python `FitSignal` when a graph is useful for fitting and should have a
stable feature name or metadata. It needs no new Rust Signal if composition can
express it. Good candidates:

- A recurring book-price recipe with standard parameters.
- A feature that needs `price_centered=True` or `False` metadata for fitting.
- A multi-Signal construction that would otherwise be copied across scripts.

Keep bespoke experiment code in a research script until the pattern repeats. If
existing Signals cannot express the behavior cleanly, see
[When To Add A New Rust Signal](README.md#when-to-add-a-new-rust-signal).
