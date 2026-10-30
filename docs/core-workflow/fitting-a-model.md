# Fitting A Model

How to turn a sample table into a valuation: a signal that signal sampling,
strategy simulation, and live strategies can all run.

The core rule: fit on values produced by the same signal graph that runs in
simulation and live trading. Research code chooses columns and fits
coefficients, but the final valuation must be ordinary signals such as
`LinearCombination`, `Expression`, `Cond`, and book/trade source signals.

## Workflow

1. Choose the traded instrument and reference instruments.
2. Build candidate signals with `algo_trading.fit_signals` or
   `algo_trading.signals`.
3. Build a feature matrix with signal sampling.
4. Build future-price targets from lookahead columns.
5. Fit and validate the model.
6. Convert the selected fit back into a runtime signal.
7. Save the valuation artifact and run out-of-sample simulations.

## Choose Inputs

- traded instrument, for example `KURU.MONUSDC`.
- reference instruments, for example `COINBASE.MONUSD` or `BINANCE.MONUSDTP`.
- sampling event: book update, trade, clock, or end-of-packet signal move.
- target horizon: fixed time, trade count, volume, BBO move count, or another
  signal threshold.

If a reference book is sometimes empty or extremely wide, encode that as
signal validity rather than cleaning it away in pandas.

## Build Candidate Signals

Use a `FitSignal` recipe when one exists; see
[Fit Signals](signal-library.md#fit-signals). Its price-centered metadata lets
fitting convert the feature to a delta against the fit instrument midpoint
before regression. Otherwise compose lower-level signals from
[SIGNALS.md](../../crates/signals/SIGNALS.md).

## Build A Matrix

A typical sample table contains:

- candidate feature signals.
- a baseline current price for the fit instrument, usually a spread-filtered
  midpoint.
- lookaheads of that baseline at the horizons being tested.
- context columns for inspecting bad rows, such as best bid/ask and trade
  impulses.

Samplers control which rows enter the matrix, not when the model runs: the
valuation evaluates on every packet where its inputs change. Choose samplers
where the label is informative: trades, BBO changes, a clock cadence, or
end-of-packet signal moves.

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

Set `init_ts` before `start_ts` so EMA, `Hold`, relative-price, and clocked
signals warm up instead of starting invalid.

## Define Targets

The usual target is the future price change from the current baseline:

```text
target = future_fit_midpoint - current_fit_midpoint
target_bps = 10000 * (future_fit_midpoint - current_fit_midpoint)
             / current_fit_midpoint
```

Lookaheads are fitting labels and must never appear in the valuation an actor
uses.

## Clean And Validate Rows

Check for:

- missing feature values.
- missing lookahead targets near the end of the sampling range.
- invalid or stale reference books.
- rows from market regimes the strategy should not trade.
- duplicate or overly dense sampling around one market event.

Dropping rows is fine for research, but recurring invalidity belongs in the
signal graph (for example `Cond(spread_ok, midpoint, Invalid())`), so
simulation and live trading pause in the same regime.

## Fit And Select

- Start with a zero-intercept linear model; it converts to
  `LinearCombination` without a constant bias on fair value.
- Validate out of sample against simple baselines: current fit-instrument
  midpoint, a single-reference midpoint or fixed-notional price, the prior
  fitted valuation, and a no-trade simulation over the same period.
- Select on both statistical quality and simulated behavior: a better fit is
  useless if it trades only in invalid market states or destabilizes
  inventory.

## Convert Back To Signals

- For linear fits the valuation is usually a `LinearCombination` over the
  feature signals.
- `algo_trading.fitting.fitted_delta_signal` turns fitted price-change weights
  into a flattened delta signal; add it to a baseline price signal to get fair
  value.
- Save with `algo_trading.fitting.save_signal`, with metadata recording the
  fit window, sample table path or job id, target horizon, row count after
  cleaning, coefficients or feature summary, and the instruments and
  market-data root used.

## Analyze Valuation Quality

Over replayed market data, not only the cleaned training rows:

- inspect outliers and the packets or market states that produced them.
- measure the share of time or rows where it is invalid, broken down by
  dependency where possible.

Recurring outliers or invalid periods usually expose signal-design quirks:
depth fallbacks, spread filters, stale references, missing book levels, or
clocked signals holding old values.

## Simulate Before Promotion

1. Plug the valuation into a `Strategy` or strategy JSON.
2. Run out-of-sample strategy simulations.
3. Inspect `actions.csv`, `responses.csv`, `states.csv`, and `result.json`.
4. Compare PnL, closed USD, ending inventory, fill counts, and max position.
5. Open interesting fills in [Signal Viewer](signal-viewer.md) and confirm the
   valuation looked sensible at the packet that caused the action.

If the valuation is often invalid, confirm the pause/resume behavior of the
PnL mark signal and actor valuation is intentional; the PnL mark resume delay
is in [Strategies](../concepts/strategies/README.md).

## Checklist

- the signal sampling spec can be regenerated from code.
- output signals are the same signals the strategy uses.
- feature invalidity, valuation outliers, and invalid-time share have been
  reviewed.
- the selected target horizon has enough fulfilled lookaheads.
- the fitted signal artifact has metadata.
- the strategy simulation is out of sample relative to the fit window.

## Related Docs

- [Quant Workflow](../quant-workflow.md)
- [Signal Sampling](signal-sampling.md)
- [Build A Strategy](build-a-strategy.md)
- [Config Schema](../reference/config-schema.md)
