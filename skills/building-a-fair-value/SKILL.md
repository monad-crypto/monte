---
name: building-a-fair-value
description: Design, fit, and evaluate a fair-value predictor in algo-trading, choosing signals, sampling moments, lookaheads, target instruments, fitting constraints, and model-selection criteria.
---

# Building a fair value

Assemble signals carrying information about future market behaviour, sample them over history alongside current state and near-future outcomes, and fit a forward predictor from a subset.

The choices below are part of the model. Explain them, preserve the user's choices, and record enough to reproduce the experiment.

Each section ends with a **Start with** line: a default to beat, not an answer. Depart from it whenever the market or the hypothesis says to, and say why.

## Choose the signal set

- Pick indicators with a plausible link to future behaviour: book imbalance and depth, trade activity and trade-price averages, prices from related markets.
- Vary depth, size, and smoothing length where they represent real differences in information.
- Distinguish the candidate set sampled for research from the subset the predictor uses.
- Inspect coverage, missing values, variation, and redundancy before fitting. Keep the context needed to interpret failures.
- The builders below are starting points, not a menu. Let the hypothesis drive the search.

Family builders in `algo_trading.signal_families`:

- `book.get_midpoint_signal` — market midpoints.
- `book.get_pfn_signals` / `get_pfs_signals` — price at a notional size / base quantity.
- `book.get_pfrq_signals` — resting quantity across levels and depth limits.
- `trade_price.get_event_weighted_ema_trade_price_signals` — event-clocked, quantity-weighted trade-price average.
- `trade_price.get_volume_clocked_ema_trade_price_signals` — the same on a volume clock.
- `relative_price.get_relative_price_signals_static_ratio` — reference at a fixed ratio.
- `relative_price.get_relative_price_signals_auto_ratio` — ratio adjusted to the observed reference trend.

**Start with:** the target's own midpoint, `PriceForNotional` at three notionals spanning the size you would trade, and trade-price EMAs at 5/20/100, plus relative-price features for each external reference. Around 50 candidates is comfortable for NNLS.

## Handle the basis between markets

- A reference usually sits at a persistent offset to the target: a different quote currency (USDT vs USD/USDC), or structure (a perp against spot, carrying funding). Price-level features inherit it.
- **Zero-centering does not remove it.** Subtracting the target midpoint leaves a near-constant term far larger than the signal: a few bps of basis is whole dollars on ETH, a 1s move is cents.
- A zero-intercept fit has no other way to represent it, so it assigns weight. The fit looks sound in sample and biases every out-of-sample prediction by however far the basis has drifted.
- **Prefer constructions where the basis cancels.** The relative-price families enter a reference only as its deviation from its own EMA, so a constant offset drops out. Default to them for any reference not quoted in the target's unit, and any perp against spot.
- **Prefer the static form where the ratio is known.** `get_relative_price_signals_static_ratio` applies a fixed multiplier, `ratio=1` by default. That is correct whenever the reference carries the same risk one-for-one — a BTC perp against BTC spot, or the same asset on another venue — where a $1 move should map to $1.
- **Reach for the auto form only when the ratio is genuinely unknown or moves.** `get_relative_price_signals_auto_ratio` estimates it from the observed trend, which adds noise to every observation. That cost is only worth paying when the static assumption would not have held.
- Converting with a stablecoin market is not a substitute: it leaves funding basis untouched and ties the fit to that market's recording history, often far shorter.
- Symptom: good out-of-sample correlation but negative R² against a no-change baseline, with a large constant mean error.
- Check first: a feature whose centered mean shifts between splits is carrying a basis, not information.

**Start with:** `get_relative_price_signals_static_ratio` at `ratio=1`, reference sizes {$10k, $50k}, EMA lengths {2, 20, 100}. Add the auto form only if the ratio is not 1 by construction.

## Choose when to sample—and when to use the model

- **Sample where information has just arrived and the market is in flux.** That is when a fair value has to be right, and what the fitter should be learning. Sampling uniformly over-weights quiet periods where little is predictable and the near future barely moves.
- **Large trades are usually the best such moment.** A big print is information arriving, and it forces the market to reprice. `TradeSampler(instrument, min_quantity=...)` selects them; set the threshold from the market's own size distribution rather than a fixed number. Best-price changes are the next most useful.
- Choose samplers by when the signals should have predictive power, then decide how the model is used outside those moments:
  - evaluate and send order updates only at the sampled event types;
  - use a separate model elsewhere;
  - apply the same model more broadly and test whether it generalises.
- Holding the last valuation between events differs from recomputing on new inputs; a fit on selected events justifies neither automatically.
- Evaluate on the intended usage population; simulate to assess the order-update policy. If undecided, compare alternatives explicitly.

| Sampler | When to use it |
| --- | --- |
| `BookSampler(instrument, ...)` | Book updates; use `bbo_price_only=True` for best-price changes or `bbo_quantity_only=True` for best-price or best-quantity changes. |
| `TradeSampler(instrument, min_quantity=...)` | Trade-driven information, optionally filtering out small trades. |
| `ClockSampler(interval_ms=...)` | Regular elapsed-time observations, including quiet periods with no market-data packet. |
| `EOPSignalSampler(input_signal, threshold, mode)` | Packet-end observations. `"absolute"` checks `abs(input) >= threshold`. `"relative"` first samples a valid input, then checks the absolute difference from the last sampled value. Relative mode does not compute a percentage. |
| `ImpulseSampler(input_signal)` | Observations during update processing when the input emits a value or validity notification, particularly for impulse-style signals. |

- `BookSampler` and `TradeSampler` sample once per matching packet at packet end. `intra_packet=True` samples individual updates instead, changing the state the model sees.
- Combine samplers across event types or instruments when the hypothesis calls for it.

**Start with:** `TradeSampler(instrument, min_quantity=...)` on every reference instrument, the threshold near the market's upper-quartile trade size.

## Choose lookaheads

- Long enough for information at a sampled event to reach the market; short enough to avoid noise from unrelated later events.
- Decide whether elapsed time or an event clock matches the hypothesis. For an event clock, define which events and which market advance it.

| Lookahead | Future observation point |
| --- | --- |
| `TimeLookahead(signal, seconds)` | After the specified elapsed time. |
| `TradeCountLookahead(signal, instrument, length)` | After the specified number of future trades. |
| `BBOPriceChangeLookahead(signal, instrument, length)` | After the specified number of future packets containing best-price changes. |
| `BBOQuantityChangeLookahead(signal, instrument, length)` | After the specified number of future packets containing best-price or best-quantity changes. |
| `VolumeLookahead(signal, instrument, volume)` | Once cumulative future trade volume reaches the threshold. |
| `SignalLookahead(observation_signal, clock_signal, threshold_signal)` | Once a custom clock reaches its value at sampling plus the threshold captured at sampling. Use a clock that advances monotonically. |

- The instrument advancing a clock can differ from the one underlying the observed signal.
- BBO lookaheads read the feed, so a trade that cleans the book and moves the BBO counts.
- Several horizons show how information propagates; choosing among them is model selection.
- Exclude unfulfilled labels per horizon, not from every fit.

**Start with:** 1s, 2s, 4s, 8s plus BBO quantity changes of 16, 32, 64. Expect the shortest to score best and keep the shortest that still does.

## Choose the target market and price

- Choose the instrument whose future value is predicted. It need not be the traded one: a lagging venue is a poor place to learn where price discovery happens.
- Consider a leading or more informative market, and explain how its prediction translates into a valuation for the traded instrument, including price units and any persistent basis.
- Choose midpoint or another central measure based on what the model should predict. Define the future target and the current baseline explicitly:

`target = future target price - current baseline`

`fair value = current baseline + predicted change`

**Start with:** the most liquid venue for the asset, and `SpreadFilteredMidpointFitSignal` on it as the baseline.

## Check historical coverage and data quality

- Choose explicit training and evaluation periods; verify coverage for every required instrument.
- **Verify each window has segments for every instrument before sampling.** A window landing in a recording gap produces an empty table, not an error.
- **Size windows against sampling output before committing.** A busy market at a low trade threshold can produce gigabytes per day, making a long contiguous window impractical. Several shorter windows spread across the range usually buy more regime diversity per byte anyway.
- Sample current market context alongside features and future outcomes. Keep future observations exclusively in labels.
- Measure invalid-value fractions per candidate and set an explicit exclusion threshold — say, drop features above 5% missing, then rows missing any retained input. The threshold is an experiment choice.
- Confirm the baseline stays usable. Report excluded features and sample counts before and after.
- Filtering changes the population learnt from; check whether it removes particular periods or event types disproportionately.
- Inspect feature statistics and target distributions for constant inputs, unusual values, and unexpected concentrations of zero changes.
- Count usable labels separately per horizon. Investigate unexplained gaps before interpreting fit quality.

**Start with:** half-day windows spread across the recorded range — say four train, one validation, two test — after sampling one day to measure its output size.

## Choose the fitting method and constraints

- Start with a method whose assumptions fit the signal set and whose output can be represented at runtime.
- Non-negative least squares (NNLS) suits features with a justified positive relationship to future returns.
- For price-valued signals, subtract midpoint or another central signal so inputs are deviations around zero, making both directions compatible with non-negative coefficients. This means removing the baseline price, not the sample mean; directional indicators need their own treatment.
- Centering does not create positive correlation. Orient features so the positive relationship is justified before imposing the constraint.
- Non-negative coefficients curb overfitting by stopping large opposing weights on correlated signals, which nearly cancel and let the model chase noise. Unhelpful features still get zero weight.
- Inspect retained observations, weights, residuals, and training diagnostics. Confirm transformations and coefficient scaling are reproduced exactly at runtime.

**Start with:** zero-intercept NNLS on baseline-centered, standard-deviation-scaled features, via `fit_target_horizons`.

## Decide how to choose the best fit

- Define "best" before comparing: prediction error, directional behaviour, stability, and simulated trading answer different questions.
- **Score a fair value against "price does not move", not against the sample mean.** The alternative a quoter actually has is the current baseline, so use `1 - SSE / sum(y^2)`. Mean-relative R² removes a drift term the model never had to predict and flatters it; the two diverge exactly when the target has a non-zero mean.
- If choosing by trading results, account for costs, drawdown, and the order-update policy.
- Separate training, selection validation, and a final chronological holdout. Keep future labels from crossing split boundaries.
- Repeatedly choosing signals, samplers, horizons or algorithms on an evaluation period makes it part of selection — no longer an untouched test.
- Record the trials; compare on consistent data and execution assumptions.
- Report the selection criterion and held-out results, including weaknesses. Prefer a stable, understandable fit when a complex one has no convincing advantage.

**Start with:** R² against no-change on the held-out split, shortest horizon first, and confirm the mean error is near zero before believing any of it.

## Reconstruct an executable valuation

- Convert the fit into a runtime predictor preserving feature definitions, baseline subtractions, coefficient units, and any intercept.
- Retain the mapping from sample-table columns to source signals, so reconstruction does not rely on column names.
- For a supported linear fit: `fitted_delta_signal` for the predicted change, then add the baseline with `LinearCombination`. Merge duplicate terms by summing weights; drop zero-weight terms. A zero predicted change must leave the baseline intact.
- For other methods, use a compatible runtime representation rather than forcing a linear combination.
- Check reconstructed predictions agree with the fitted model on representative valid observations.
- Save with `save_signal`, recording training period, horizon, signal and sampler configuration, transformations, and fit-selection information in the metadata.

**Start with:** `fitted_delta_signal` plus `LinearCombination` over the baseline, saved with `save_signal` and the windows, horizon and feature configuration in its metadata.

## Optionally evaluate a trading strategy

- When trading evaluation is requested or is the selection criterion, attach the valuation to the intended actors and run `StrategySimulation` on a later period.
- Configure order size, edge, inventory limits, drawdown controls, tick size and order-update policy explicitly. Check the simulator supports it and data cover all inferred instruments.
- Use a separate market-based PnL mark (`pnl_mark_signal`), such as `SpreadFilteredMidpointFitSignal` on the traded instrument.
- Inspect the summary and action/response outputs to see how predictions become orders.
- Strategy settings affect results; hold them consistent when comparing predictors unless they are part of the experiment.

**Start with:** one out-of-sample day in no split, a small sweep of the quoting edge, and a check that inventory stays inside its limits.

## Implement and deliver

- `algo_trading.signal_families` for candidate signals; retain mappings to `Signal` and `FitSignal` objects.
- `SignalSamplingSpec` with the chosen samplers and lookaheads from `algo_trading.signal_sampling`.
- `read_labeled_sample_table`, target-building helpers, and `build_regression_features` from `algo_trading.fitting` for preparation. `fit_target_horizons` provides zero-intercept NNLS with standard-deviation scaling and raw-unit coefficients.
- Deliver the predictor artifact, reproducible configuration, rationale for the modelling decisions, and fit and evaluation results.
- Follow repository signal sampling and simulation test requirements when introducing signals or changing signal, parser, actor, or strategy logic.

**Start with:** the valuation artifact, the spec-building and fit scripts, and the window list, so the fit regenerates from the repository alone.
