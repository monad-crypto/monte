# Cond

Selects between two Signals based on a condition Signal, with lazy validity:
the unselected branch does not affect output validity.

- **Dependencies:** `condition`, `signal_if_true`, `signal_if_false`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `condition` | `Signal` | required | Numeric Signal; nonzero selects `signal_if_true`, `0.0` selects `signal_if_false` |
| `signal_if_true` | `Signal` | required | Selected when `condition != 0.0` |
| `signal_if_false` | `Signal` | required | Selected when `condition == 0.0` |

## Behavior And Validity

- Emits `signal_if_true` when `condition != 0.0`, otherwise emits
  `signal_if_false`.
- Valid if and only if `condition` is valid **and** the selected branch is
  valid. An invalid unselected branch does not invalidate `Cond`.
- Pairing `Cond` with [`Invalid`](invalid.md)`()` is the standard pattern for
  making a Signal disappear outside a regime (for example, when a spread is too
  wide).

## Python Usage

```python
from algo_trading.signals import BookField, Cond, Expression, Invalid, Midpoint

instrument = "KURU2.MONUSDC"
bid = BookField(instrument, side="bid", field="price")
ask = BookField(instrument, side="ask", field="price")
spread_ok = Expression("(s1 - s0) * 2 / (s1 + s0) <= 0.01", [bid, ask])

fair_value = Cond(spread_ok, Midpoint(instrument), Invalid())
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

`Cond` is used for validity gating in
[`SpreadFilteredMidpointFitSignal`](fit-signals.md#spreadfilteredmidpointfitsignal)
and [`TopOfBookImbalanceFitSignal`](fit-signals.md#topofbookimbalancefitsignal).

## Related Signals

- [`Invalid`](invalid.md): always-invalid branch for regime gating.
- [`Expression`](expression.md): supports inline lazy
  `if(condition, true_value, false_value)`.
