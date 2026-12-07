# VolumeClockedEMA

Exponential moving average whose decay advances by observed volume (`weight`)
rather than by wall-clock ticks or event count:

```text
alpha = 1.0 - 2.0^(-weight / half_life)
ema   = alpha * input + (1.0 - alpha) * previous
```

Because decay depends only on cumulative volume, a single large update has the
same effect as many same-price smaller updates with the same total volume.

- **Dependencies:** `input`, `weight`, `half_life`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `input` | `Signal` | required | Numeric Signal to average |
| `weight` | `Signal` | required | Numeric Signal; must be non-negative when sampled. Updates occur only when `weight` is valid, finite, and positive |
| `half_life` | `Signal` | required | Numeric Signal (typically [`Constant`](constant.md)); must be positive when sampled, in the same units as `weight` |
| `bias_corrected` | `bool` | `false` | If `true`, starts from zero and divides by the accumulated decay weight |

## Behavior And Validity

- Starts invalid until the first update with valid, finite, positive `weight`,
  valid `input`, and valid positive `half_life`.
- Updates only when `weight` is valid, finite, and positive.
- **Default (`bias_corrected=false`):** the first valid update seeds the
  average directly (`ema = input`), and subsequent updates apply
  `alpha * input + (1.0 - alpha) * previous`.
- **Bias-corrected (`bias_corrected=true`):** starts from zero and divides by
  the same exponential average of a constant `1.0`. This makes the first inputs
  count only for their own volume instead of pinning the average to the first
  sample until `half_life` has traded—especially useful for zero-centered
  features like trade flow imbalance.

## Python Usage

```python
from algo_trading.signals import Constant, TradeAttrImpulse, VolumeClockedEMA

# Volume-clocked trade price:
vc_price = VolumeClockedEMA(
    input=TradeAttrImpulse("COINBASE.MONUSD", attr="price"),
    weight=TradeAttrImpulse("COINBASE.MONUSD", attr="quantity"),
    half_life=Constant(10_000),
)

# Bias-corrected trade flow imbalance in [-1, 1]:
tfi = VolumeClockedEMA(
    input=TradeAttrImpulse("COINBASE.MONUSD", attr="side"),
    weight=TradeAttrImpulse("COINBASE.MONUSD", attr="quantity"),
    half_life=Constant(10_000),
    bias_corrected=True,
)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

- [`VolumeClockedEMATradePriceFitSignal`](fit-signals.md#volumeclockedematradepricefitsignal):
  `price_centered` trade-price recipe using `VolumeClockedEMA`.
- [`TradeFlowImbalanceFitSignal`](fit-signals.md#tradeflowimbalancefitsignal):
  `zero_centered` net aggressor flow recipe using `VolumeClockedEMA(..., bias_corrected=True)`.

## Related Signals

- [`WeightedEMA`](weighted-ema.md): event-clocked weighted average where decay
  advances by one step per clock tick.
- [`EMA`](ema.md): unweighted clock-driven EMA.
