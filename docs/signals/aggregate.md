# Aggregate

Computes a run-wide statistic (`sum`, `delta`, `min`, `max`, `mean`, `first`,
`last`, or `count`) over samples of `input_signal`, optionally gated by a
`sample_signal` and a `start_ns` timestamp. Pair with `EndSampler` to emit a
window's summary statistics in a single row.

- **Dependencies:** `input_signal`, and optionally `sample_signal`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `input_signal` | `Signal` | required | Numeric Signal to sample |
| `mode` | `str` | required | `"sum"`, `"delta"`, `"min"`, `"max"`, `"mean"`, `"first"`, `"last"`, or `"count"` |
| `sample_signal` | `Signal \| None` | `None` | Optional trigger Signal; when set, samples only when it turns valid and nonzero |
| `start_ns` | `int \| None` | `None` | Optional non-negative integer nanoseconds; samples while `now_ns < start_ns` are excluded |

## Behavior And Validity

- **Sampling schedule:**
  - Without `sample_signal`: samples `input_signal` during every pre-reset
    end-of-packet phase (which a time-clock tick also runs).
  - With `sample_signal`: samples `input_signal` each time `sample_signal`
    turns valid and nonzero (as a [`TimeClock`](time-clock.md) does on each
    tick).
- **Filtering:**
  - Excludes samples while `now_ns < start_ns`, so replay's book seeding and
    warmup before a window do not count.
  - Excludes samples whose `input_signal` is invalid or not finite.
- **Modes:**
  - `sum`: running sum of counted samples. Starts valid at `0.0`.
  - `count`: number of counted samples. Starts valid at `0.0`.
  - `delta`: sums the input's change since its previous sample, taking the
    prior value as `0.0` before the first sample. Over a
    [`MarketDataCounter`](market-data-counter.md), this gives the window's
    increase; samples before `start_ns` advance the baseline only. Starts valid
    at `0.0`.
  - `min`, `max`, `mean`, `first`, `last`: start **invalid** and become valid
    on the first counted sample.
- **No reset:** `Aggregate` never resets during a run. To aggregate a new
  window, run a new sampling job with `EndSampler`.

## Python Usage

```python
from algo_trading.signals import Aggregate, MarketDataCounter, Midpoint, TimeClock

mid = Midpoint("KURU2.MONUSDC")
clock = TimeClock(interval_seconds=1.0)

mean_mid = Aggregate(mid, mode="mean", sample_signal=clock, start_ns=start_ns)
max_mid = Aggregate(mid, mode="max", sample_signal=clock, start_ns=start_ns)

packets = MarketDataCounter("KURU2.MONUSDC", mode="packets")
window_packets = Aggregate(packets, mode="delta", start_ns=start_ns)
```

## Related Signals

- [`Accumulator`](accumulator.md): rolling sum across packets with an optional
  reset trigger.
- [`TimeClock`](time-clock.md): commonly passed as `sample_signal` for
  fixed-interval sampling.
- [`MarketDataCounter`](market-data-counter.md): commonly paired with
  `mode="delta"`.
