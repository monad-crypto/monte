# TimeClock

Pulses `1.0` on an absolute fixed-interval time grid and resets to `0.0` during
time-clock cleanup.

- **Feed subscription:** none (driven by the runtime's time clock)
- **Impulse:** clock pulse (resets to `0.0` during time-clock cleanup)

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `interval_seconds` | `int \| float` | required | Must be positive |

## Behavior And Validity

- Starts valid at `0.0`.
- Emits `1.0` on each tick of the runtime's clock matching `interval_seconds`;
  the graph routes it no other clock's ticks.
- Resets to `0.0` during time-clock cleanup.
- Every tick also runs the strategy's time-clock cycle, which re-prices Actors
  only if their valuation changed. See
  [Clock Ticks](../architecture/packet-lifecycle.md#clock-ticks).
- Commonly used as the `clock` input to [`EMA`](ema.md),
  [`WeightedEMA`](weighted-ema.md), or [`BollingerBand`](bollinger-band.md), or
  as the `sample_signal` of [`Aggregate`](aggregate.md) for fixed-time sampling.

## Python Usage

```python
from algo_trading.signals import Constant, EMA, Midpoint, TimeClock

clock = TimeClock(interval_seconds=0.5)
mid_ema = EMA(
    input=Midpoint("COINBASE.MONUSD"),
    clock=clock,
    length=Constant(100),
)
```

## Related Signals

- [`Now`](now.md): timestamp in integer nanoseconds of the current packet or
  clock event.
- [`EMA`](ema.md), [`BollingerBand`](bollinger-band.md),
  [`Aggregate`](aggregate.md): Signals commonly driven by `TimeClock`.
