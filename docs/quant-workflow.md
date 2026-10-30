# Quant Workflow

The research loop from signal idea to live strategy, with the doc that owns
each step. Research, replay, and live trading share one market-data and signal
path, so a signal that works in signal sampling is the signal a live actor
reads.

## 1. Have A Signal Idea

- Start from a hypothesis about market state: short-term momentum (an `EMA`
  over trades), cross-venue fair value, depth imbalance (`PriceForNotional`
  bid vs ask), or a spread/liquidity regime. Keep it parameterized.

## 2. Write Signals

- Compose existing signals first: [Use the Signal Library](core-workflow/signal-library.md),
  [Signals](concepts/signals.md), and
  [SIGNALS.md](../crates/signals/SIGNALS.md). Add a Rust signal only when
  needed: [Writing A New Signal](core-workflow/writing-a-new-signal.md).

## 3. Sample At Informative Moments

- Samplers choose which rows the fit sees; the fitted valuation still runs on
  every packet where its inputs change. See
  [Signal Sampling](core-workflow/signal-sampling.md#samplers).

## 4. Build A Matrix

- Signal sampling replays segments through `MarketDataEngine`, the same Engine
  strategy simulation and live trading use, and writes the sample table
  (`samples.csv`). See [Signal Sampling](core-workflow/signal-sampling.md).

## 5. Define A Target

- Usually a future price move built from lookahead columns:

  ```text
  future_midpoint_bps = (future_midpoint - current_midpoint) / current_midpoint * 10000
  ```

- Targets are research-side labels, never inputs to a live signal.

## 6. Fit A Model

- Fit a linear regression, validate out of sample against simple baselines,
  and inspect the valuation's outliers and invalid time before advancing it.
  See [Fitting A Model](core-workflow/fitting-a-model.md).

## 7. Plug The Valuation Into Actors

- `Quoter` places passive orders around fair value; `Aggressor` sends IOC
  orders when the market is mispriced. See [Actors](concepts/actors.md) and
  [Build A Strategy](core-workflow/build-a-strategy.md).

## 8. Simulate, Then Run Live

- Run strategy simulation before live trading; both use the same signal graph
  and actor logic. See [Replay Vs Live](architecture/overview.md#replay-vs-live).

## 9. Measure And Iterate

- [Post-Trade Analysis](core-workflow/post-trade-analysis.md): action and fill
  context from simulation and live runs.
- [Market Stats](core-workflow/market-stats.md): hourly volume, spreads, and
  update counts.
- [Profiling](core-workflow/profiling.md): where Engine and signal time goes.
- [CLI Commands](reference/cli-commands.md): commands for each step.
