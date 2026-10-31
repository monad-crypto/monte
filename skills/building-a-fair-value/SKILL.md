---
name: building-a-fair-value
description: Design, fit, and evaluate a fair-value predictor in algo-trading, choosing signals, sampling moments, lookaheads, target instruments, fitting constraints, and model-selection criteria.
---

# Building a fair value

Building a fair value means assembling signals that provide information about what will happen in the market, sampling them over a historical period alongside the current market state and near-future outcomes, and fitting a forward predictor from a subset of those signals. Linear regression is a simple starting point; other statistical methods can be used when appropriate.

Treat the choices below as part of the model. Explain the rationale for them, preserve the user's specified choices, and record enough configuration to reproduce the experiment.

## Choose the signal set

Choose indicators with a plausible relationship to future market behavior. Candidates include book imbalance and depth, trade activity and trade-price averages, and prices or relative-price signals from related markets. Vary parameters such as depth, size, and smoothing length where they represent useful differences in information.

Distinguish the candidate set sampled for research from the subset ultimately used by the predictor. Inspect coverage, missing values, variation, and redundancy before fitting. Keep the market context needed to interpret the signals and their failures.

The signal ideas and builders listed here are only a tiny fraction of reasonable possibilities. Treat them as starting points, not an exhaustive menu or a restriction to existing families. Let the market hypothesis guide the search, including other existing signals, combinations and transformations, or new indicators when justified.

Examples of available family builders in `algo_trading.signal_families` include:

- `book.get_midpoint_signal` for market midpoints; `get_pfn_signals` for prices at specified notional sizes; `get_pfs_signals` for specified base quantities; and `get_pfrq_signals` for resting-quantity features across levels and depth limits.
- `trade_price.get_event_weighted_ema_trade_price_signals` for event-clocked, quantity-weighted trade-price averages, or `get_volume_clocked_ema_trade_price_signals` for smoothing on a volume clock.
- `relative_price.get_relative_price_signals_static_ratio` for a specified reference ratio, or `get_relative_price_signals_auto_ratio` for a ratio adjusted using the observed reference trend.

## Handle the basis between markets

A reference market usually sits at a persistent offset to the target: quoted in a different currency (USDT against USD or USDC), or structurally different (a perpetual against spot, carrying funding). Price-level features from such a reference inherit that offset.

Zero-centering against the target's baseline does not remove it. Subtracting the target midpoint from a reference price leaves the basis behind as a near-constant term in the feature, typically far larger than the predictive signal: a few basis points of stablecoin or funding basis is whole dollars on an ETH price, while the move being predicted at a one-second horizon is cents. A zero-intercept fit has no other way to represent that term, so it assigns weight to it. The fit then looks sound in sample and biases every prediction out of sample by the amount the basis has drifted since.

Prefer feature constructions where the basis cancels. The relative-price families do this: `relative_price.get_relative_price_signals_static_ratio` enters a reference only as its deviation from its own EMA, added to a price in the target's own units, so any constant offset drops out. `get_relative_price_signals_auto_ratio` additionally tracks a ratio that moves. These are the appropriate default for any reference not quoted in the target's unit, and for any perpetual referenced against spot.

Converting prices with a stablecoin market is not an adequate substitute. It addresses only the quote-currency basis, leaving funding and other structural bases untouched, and it ties the fit's usable history to that market's recording history, which is often much shorter than the markets being studied.

The signature of this failure is a model with good out-of-sample correlation but negative R² against a no-change baseline, together with a large and roughly constant mean error. Check the mean of each feature's centered value across splits before trusting a fit: a feature whose mean shifts between training and evaluation windows is carrying a basis, not information.

## Handle the basis between markets

A reference market usually sits at a persistent offset to the target: quoted in a different currency (USDT against USD or USDC), or structurally different (a perpetual against spot, carrying funding). Price-level features from such a reference inherit that offset.

Zero-centering against the target's baseline does not remove it. Subtracting the target midpoint from a reference price leaves the basis behind as a near-constant term in the feature, typically far larger than the predictive signal: a few basis points of stablecoin or funding basis is whole dollars on an ETH price, while the move being predicted at a one-second horizon is cents. A zero-intercept fit has no other way to represent that term, so it assigns weight to it. The fit then looks sound in sample and biases every prediction out of sample by the amount the basis has drifted since.

Prefer feature constructions where the basis cancels. The relative-price families do this: `relative_price.get_relative_price_signals_static_ratio` enters a reference only as its deviation from its own EMA, added to a price in the target's own units, so any constant offset drops out. `get_relative_price_signals_auto_ratio` additionally tracks a ratio that moves. These are the appropriate default for any reference not quoted in the target's unit, and for any perpetual referenced against spot.

Converting prices with a stablecoin market is not an adequate substitute. It addresses only the quote-currency basis, leaving funding and other structural bases untouched, and it ties the fit's usable history to that market's recording history, which is often much shorter than the markets being studied.

The signature of this failure is a model with good out-of-sample correlation but negative R² against a no-change baseline, together with a large and roughly constant mean error. Check the mean of each feature's centered value across splits before trusting a fit: a feature whose mean shifts between training and evaluation windows is carrying a basis, not information.

## Choose when to sample—and when to use the model

Sampling determines which situations the fitter learns to predict. Sampling every moment can give excessive weight to quiet periods where the signals contain little predictive information and the near-future market does not change. A narrower sample, such as trades or best-price changes, deliberately gives greater weight to potentially informative events.

Choose samplers based on when the candidate signals should have predictive power. Then decide how the fitted model will be used outside those moments:

- Evaluate the model and send order updates only at the sampled event types.
- Use a separate model for other moments.
- Apply the same model more broadly and test whether it generalizes.

Distinguish holding the last valuation between events from recomputing it on new inputs. Neither is automatically justified by a fit on selected events. Evaluate predictions on the intended usage population and use simulation to assess the resulting order-update policy. If the policy remains undecided, compare the alternatives explicitly.

Available samplers from `algo_trading.signal_sampling` are:

| Sampler | When to use it |
| --- | --- |
| `BookSampler(instrument, ...)` | Book updates; use `bbo_price_only=True` for best-price changes or `bbo_quantity_only=True` for best-price or best-quantity changes. |
| `TradeSampler(instrument, min_quantity=...)` | Trade-driven information, optionally filtering out small trades. |
| `ClockSampler(interval_ms=...)` | Regular elapsed-time observations, including quiet periods with no market-data packet. |
| `EOPSignalSampler(input_signal, threshold, mode)` | Packet-end observations. `"absolute"` checks `abs(input) >= threshold`. `"relative"` first samples a valid input, then checks the absolute difference from the last sampled value. Relative mode does not compute a percentage. |
| `ImpulseSampler(input_signal)` | Observations during update processing when the input emits a value or validity notification, particularly for impulse-style signals. |

`BookSampler` and `TradeSampler` default to one sample per matching packet at packet end. Set `intra_packet=True` when individual matching updates are the intended observation points. This timing choice changes the state visible to the model. Combine samplers across event types or instruments when the hypothesis calls for it.

## Choose lookaheads

Choose a horizon long enough for the information arriving at a sampled event to be reflected in the market, but short enough to avoid adding excessive noise from unrelated subsequent events.

Decide whether elapsed time or an event clock better matches the hypothesis. A constant-time lookahead measures what happens after a fixed duration. An event-clock lookahead measures what happens after a defined number of relevant events; define which events and which market advance that clock.

Available lookaheads from `algo_trading.signal_sampling` are:

| Lookahead | Future observation point |
| --- | --- |
| `TimeLookahead(signal, seconds)` | After the specified elapsed time. |
| `TradeCountLookahead(signal, instrument, length)` | After the specified number of future trades. |
| `BBOPriceChangeLookahead(signal, instrument, length)` | After the specified number of future packets containing best-price changes. |
| `BBOQuantityChangeLookahead(signal, instrument, length)` | After the specified number of future packets containing best-price or best-quantity changes. |
| `VolumeLookahead(signal, instrument, volume)` | Once cumulative future trade volume reaches the threshold. |
| `SignalLookahead(observation_signal, clock_signal, threshold_signal)` | Once a custom clock reaches its value at sampling plus the threshold captured at sampling. Use a clock that advances monotonically. |

For instrument-based clocks, the instrument advancing the clock can differ from the instrument underlying the observed signal. BBO lookaheads read the feed, so a trade that cleans the book and moves the BBO counts as a BBO change.

Several horizons can help explore how information propagates. Treat choosing among them as model selection. Exclude unfulfilled future labels separately for each horizon rather than discarding otherwise usable observations from every fit.

## Choose the target market and price

Choose the instrument whose future value should be predicted. It need not be the instrument being traded: a lagging venue may be a poor target for learning where price discovery occurs. Consider a leading or more informative market, and explain how its prediction will translate into a valuation for the traded instrument, including price units and any persistent basis.

Choose midpoint or another central price measure based on what the model is intended to predict. Define both the future target and the current baseline explicitly. For a price-change model:

`target = future target price - current baseline`

`fair value = current baseline + predicted change`

## Check historical coverage and data quality

Choose explicit training and evaluation periods and verify coverage for every required instrument. Run signal sampling where those data are available. Sample current market context alongside features and future outcomes; keep future observations exclusively in labels.

Measure invalid-value fractions for each candidate signal and choose an explicit exclusion threshold. For example, exclude features with more than 5% missing values, then remove rows missing any retained input. Treat the threshold as an experiment choice. Confirm that the baseline remains usable, and report excluded features and sample counts before and after filtering. Missing-data filtering changes the population the model learns from; inspect whether it disproportionately removes particular periods or event types.

Inspect feature statistics and target distributions for constant inputs, unusual values, and unexpected concentrations of zero changes. Count usable labels separately for each horizon. Investigate unexplained data gaps or distributions before interpreting fit quality.

## Choose the fitting method and constraints

Start with a method whose assumptions fit the signal set and whose output can be represented at runtime. Linear regression is convenient, but is not required.

Non-negative least squares (NNLS) is useful when features have a justified positive relationship to future returns. For price-valued signals, subtract midpoint or another appropriate central signal so inputs express deviations around zero. This makes positive and negative directional information compatible with non-negative coefficients. Here, zero-centering means removing the baseline price, not subtracting the sample mean; indicators already expressed as directional deviations need their own appropriate treatment.

Centering does not itself create positive correlation. Choose and orient the features so the positive relationship is justified before imposing the constraint.

Non-negative coefficients can reduce overfitting by preventing the fitter from assigning large positive and negative weights to highly correlated signals. Those opposing contributions can nearly cancel, allowing the model to fit small differences and noise that may not generalize. The constraint incorporates prior knowledge of direction while still allowing unhelpful features to receive zero weight.

Inspect retained observations, feature weights, residuals, and training diagnostics. Confirm that feature transformations and coefficient scaling are reproduced exactly in the runtime predictor.

## Decide how to choose the best fit

Before comparing candidates, define what “best” means for the intended use. Prediction error, directional behavior, stability across periods, and simulated trading results answer different questions. If choosing by trading results, account for costs, drawdown, and the intended order-update policy.

Separate training, validation used to select candidates, and a final chronological holdout. Keep future labels from crossing split boundaries. Repeatedly choosing signals, samplers, horizons, or algorithms on an evaluation period makes that period part of model selection; it is no longer an untouched final test.

Record the trials and compare candidates on consistent data and execution assumptions. Report both the selection criterion and final held-out results, including weaknesses. Prefer a stable, understandable fit when a more complex alternative has no convincing advantage.

## Reconstruct an executable valuation

Convert the selected fit into a runtime predictor that preserves the training feature definitions, baseline subtractions, coefficient units, and any intercept. Retain the mappings between sample table columns and source signals so reconstruction does not depend on column names alone.

For a supported linear fit, use `fitted_delta_signal` to reconstruct the predicted change, then add the baseline with `LinearCombination`. Merge duplicate signal terms by summing their weights and remove zero-weight terms. A zero predicted change should leave the baseline valuation intact. For other fitting methods, use a compatible runtime representation rather than forcing the model into a linear combination.

Inspect the expanded signal expression and check that reconstructed predictions agree with the fitted model on representative valid observations. Save the valuation with `save_signal` where supported. Record the training period, selected horizon, signal and sampler configuration, transformations, and fit-selection information in the artifact metadata or accompanying experiment configuration.

## Optionally evaluate a trading strategy

When trading evaluation is requested or is the model-selection criterion, attach the valuation to the intended actors and run `StrategySimulation` on a later period. Configure order size, edge, inventory limits, drawdown controls, tick size, and order-update policy explicitly. Verify that the simulator supports the chosen behavior and that data cover all inferred instruments.

Use a separate market-based PnL mark signal (the strategy's `pnl_mark_signal`), such as `SpreadFilteredMidpointFitSignal` on the traded instrument. Inspect the summary and action/response outputs to understand how predictions translate into orders and outcomes. Strategy settings affect these results; record them and hold them consistent when comparing predictors unless they are an explicit part of the experiment.

## Implement and deliver

Use the repository's existing components where they match the experiment:

- `algo_trading.signal_families` for candidate signals; retain mappings to `Signal` and `FitSignal` objects.
- `SignalSamplingSpec` with the chosen samplers and lookaheads from `algo_trading.signal_sampling` for historical signal sampling.
- `read_labeled_sample_table`, target-building helpers, and `build_regression_features` from `algo_trading.fitting` for preparation. `fit_target_horizons` provides zero-intercept NNLS with standard-deviation scaling and raw-unit coefficients.

Deliver the predictor artifact, reproducible configuration, rationale for the modeling decisions, and fit and evaluation results. Follow repository signal sampling and simulation test requirements when introducing signals or changing signal, parser, actor, or strategy logic.
