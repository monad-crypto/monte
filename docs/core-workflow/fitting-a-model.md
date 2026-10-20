# Fitting A Model

This page explains how to fit a valuation signal.
Signal sampling, simulation, and live strategies can use the resulting signal graph.

The core rule is simple: fit on values produced by the same Signal graph that
will run in simulation or live trading. Research code may decide which columns
to keep and how to fit coefficients, but the final valuation should be
expressed as ordinary Signals such as `LinearCombination`, `Expression`, `Cond`,
and book/trade source Signals.

## Workflow

1. Choose the traded instrument and reference instruments.
2. Build candidate Signals with `algo_trading.fit_signals` or
   `algo_trading.signals`.
3. Build a feature matrix with signal sampling.
4. Build future-price targets from lookahead columns.
5. Fit and validate the model.
6. Convert the selected fit back into a runtime Signal.
7. Save the valuation artifact and run out-of-sample simulations.

## Choose Inputs

Start by defining the prediction problem:

- the traded instrument, for example `KURU.MONUSDC`.
- one or more reference instruments, for example `COINBASE.MONUSD` or
  `BINANCE.MONUSDTP`.
- the sampling event: book update, trade, clock, or end-of-packet signal move.
- the target horizon: fixed time, trade count, volume, BBO move count, or
  another Signal threshold.

Prefer price-like features that are well-defined in the same market regimes as
the Strategy. If a reference book is sometimes empty or extremely wide, encode
that as Signal validity rather than cleaning it away only in pandas.

## Build Candidate Signals

Use `algo_trading.fit_signals` when there is a standard recipe. A `FitSignal`
wraps a concrete Signal graph and carries fitting metadata, most importantly
whether the feature is price-centered. Price-centered features can be converted
to deltas against the fit instrument midpoint before regression.

Common starting points:

- `SpreadFilteredMidpointFitSignal`: midpoint that becomes invalid when the
  relative spread is wider than a threshold.
- `PriceForNotionalFitSignal`: size-aware book price for a quote notional.
- `PriceForSizeFitSignal`: size-aware book price for a base quantity.
- `PriceForRestingQuantityFitSignal`: price implied by resting quantity across
  the top book levels, with a required maximum depth in basis points.
- `StaticRatioRelativePriceFitSignal`: reference price adjusted by a fixed
  traded/reference ratio.
- `AutoRatioRelativePriceFitSignal`: reference price adjusted by an observed
  ratio.
- `EventWeightedEMATradePriceFitSignal`: trade-price EMA clocked by trade
  events.
- `VolumeClockedEMATradePriceFitSignal`: trade-price EMA whose decay advances
  with observed volume.

When no recipe fits, compose lower-level Signals directly. See
[Use the Signal Library](signal-library.md) and
[Valuation Signals](../../crates/valuation/SIGNALS.md).

## Build A Matrix

Signal sampling writes sampled rows from historical market data. A typical fit
sample table contains:

- candidate feature Signals.
- a baseline current price for the fit instrument, usually a spread-filtered
  midpoint.
- lookaheads of that baseline price at the horizons being tested.
- enough context columns to inspect bad rows, such as best bid/ask and trade
  impulses.

Sampling controls which rows are written into the fit matrix, not when the
final model will run. Once converted back into a valuation Signal, the model is
evaluated over every packet in simulation and live runtime whenever its inputs
change. Choose samplers that emphasize moments where the label is likely to be
informative: trades, BBO changes, clock ticks at a useful cadence, or
end-of-packet Signal moves that mark interesting market states.

The Python `SignalSamplingSpec` helper infers feed instruments from the Signals,
samplers, and lookaheads:

```python
from algo_trading.signal_sampling import (
    ClockSampler,
    SignalSamplingSpec,
    TimeLookahead,
)
from algo_trading.fit_signals import SpreadFilteredMidpointFitSignal

fit_instrument = "KURU.MONUSDC"
baseline = SpreadFilteredMidpointFitSignal(fit_instrument).get_signal()
features = [
    # FitSignal.get_signal() outputs or ordinary Signal objects.
]

spec = SignalSamplingSpec(
    signals=[baseline, *features],
    output_signals=[baseline, *features],
    samplers=[ClockSampler(500)],
    lookaheads=[
        TimeLookahead(baseline, 1.0),
        TimeLookahead(baseline, 5.0),
        TimeLookahead(baseline, 30.0),
    ],
    init_ts="2026-06-20T00:00:00Z",
    start_ts="2026-06-20T00:05:00Z",
    end_ts="2026-06-21T00:00:00Z",
    output_path="target/samples/fit_samples.csv",
    output_format="csv",
)
```

Use an `init_ts` before `start_ts` when Signals need warmup. EMA, Hold,
relative-price, and clocked Signals can otherwise start the sampling run invalid or
underinitialized.

## Define Targets

The most common target is future price change from the current baseline:

```text
target = future_fit_midpoint - current_fit_midpoint
```

For bps targets:

```text
target_bps = 10000 * (future_fit_midpoint - current_fit_midpoint)
             / current_fit_midpoint
```

Target columns usually come from signal sampling lookaheads. Keep the live Signal
graph causal: lookaheads are labels for fitting and must not appear in the
valuation Signal used by an Actor.

## Clean And Validate Rows

Before fitting, inspect row quality:

- missing feature values.
- missing lookahead targets near the end of the sampling range.
- invalid or stale reference books.
- rows from market regimes the Strategy should not trade.
- duplicate or overly dense sampling around the same market event.

Dropping rows is fine for research, but recurring invalidity should usually be
encoded in the Signal graph. For example, use `Cond(spread_ok, midpoint,
Invalid())` for a spread-filtered fair value so simulation and live runtime
pause or avoid trading in the same regime.

## Fit And Select

Start with a zero-intercept linear model unless there is a strong reason not to.
A zero intercept makes it easy to convert the fit back into
`LinearCombination` without adding a constant bias to fair value.

Validate out of sample and compare against simple baselines:

- current fit-instrument midpoint.
- single-reference midpoint or fixed-notional price.
- prior fitted valuation.
- a no-trade simulation over the same period.

Selection should consider both statistical quality and simulated behavior.
Better target fit is not useful if it trades only during invalid market states
or causes unstable inventory.

## Convert Back To Signals

The final valuation should be a normal Signal graph. For linear fits, this is
usually a `LinearCombination` over the feature Signals. The helper
`algo_trading.fitting.fitted_delta_signal` converts fitted price-change weights
into a flattened delta Signal, and scripts can add that delta to a baseline
price Signal to produce fair value.

Persist valuation artifacts with `algo_trading.fitting.save_signal`. The saved
JSON should include metadata that explains:

- fit window.
- feature sample table path or job id.
- selected target horizon.
- row count after cleaning.
- selected coefficients or feature summary.
- instruments and market-data root used to produce the sample table.

## Analyze Valuation Quality

Before moving a valuation forward, analyze the valuation itself over replayed
market data, not only the cleaned training rows:

- inspect valuation outliers and the packets or market states that produced
  them.
- measure what percentage of replay time or sampled rows the valuation is
  invalid.
- when possible, break invalidity down by dependency so the source signal is
  visible.

Recurring outliers or invalid periods can surface behavioral quirks in the
underlying Signals, such as depth fallbacks, spread filters, stale references,
missing book levels, or clocked Signals holding old values. Treat those as
signal-design issues to understand before relying on the valuation in simulation
or live trading.

## Simulate Before Promotion

After saving the valuation:

1. plug it into a `Strategy` or strategy JSON.
2. run out-of-sample historical simulations.
3. inspect `actions.csv`, `responses.csv`, `states.csv`, and `result.json`.
4. compare PnL, closed USD, ending inventory, fill counts, and max position.
5. open interesting fills in Signal Viewer and confirm the valuation looked
   sensible at the packet that caused the action.

If the valuation frequently becomes invalid, confirm that the Strategy's PnL
valuation and Actor valuation pause/resume behavior is intentional. The default
PnL valuation resume delay is documented in
[Strategies](../concepts/strategies/README.md).

## Checklist

Before treating a fit as usable:

- the signal sampling spec can be regenerated from code.
- output Signals are the same Signals used by the Strategy.
- feature invalidity is understood and documented.
- valuation outliers and invalid-time percentage have been reviewed.
- the selected target horizon has enough fulfilled lookaheads.
- the fitted Signal artifact has metadata.
- the Strategy simulation is out of sample relative to the fit window.
- fixture or research outputs make it easy to reproduce the result.

## Related Docs

- [Quant Workflow](../quant-workflow.md)
- [SignalSampling](signal-sampling.md)
- [Use the Signal Library](signal-library.md)
- [Build A Strategy](build-a-strategy.md)
- [Config Schema](../reference/config-schema.md)
