# Quant Workflow

A map of the research loop, from signal idea to live strategy, with a link to
the doc that owns each step. The premise: research, replay, recording, and live
trading share one market-data and signal path, so a signal that works in signal
sampling is the same signal a live actor reads.

## 1. Have A Signal Idea

- Start from a hypothesis about market state: short-term momentum (an `EMA`
  over trades), cross-venue fair value (external midpoints), book imbalance
  (`TopOfBookImbalanceFitSignal`, `MicropriceFitSignal`,
  `DepthImbalanceFitSignal`, or
  `PriceForNotional` bid vs ask), trade flow
  (`TradeFlowImbalanceFitSignal`), or a spread/liquidity regime
  (fixed-notional depth).
- Keep it parameterized so it can be fitted, swept, and reused.

## 2. Write Signals

- Signals are deterministic functions of market data and other signals; some
  subscribe to updates (level changes, trades), others compose signals.
- Compose existing signals first: [Use the Signal Library](core-workflow/signal-library.md),
  [Signals](concepts/signals.md), and the Rust reference
  [Signal Types](reference/signal-types.md). Add a new Rust signal only when
  needed: [Writing A New Signal](core-workflow/writing-a-new-signal.md).

## 3. Sample At Informative Moments

- Samplers (`BookSampler`, `TradeSampler`, `ClockSampler`, `ImpulseSampler`,
  `EOPSignalSampler`) choose which rows the fit sees. The fitted valuation
  still evaluates on every packet where its inputs change, so pick samplers
  that emphasize informative moments.
- Exact sampler conditions: [Signal Sampling](core-workflow/signal-sampling.md#samplers).

## 4. Build A Matrix

- Signal sampling replays segments through `MarketDataEngine`, the same Engine
  strategy simulation and live trading use, and writes a sample table
  (`samples.csv`): the feature matrix.
- See [Signal Sampling](core-workflow/signal-sampling.md).

## 5. Define A Target

- Usually a future price move from the sample time, built from lookahead
  columns, for example:

  ```text
  future_midpoint_bps = (future_midpoint - current_midpoint) / current_midpoint * 10000
  ```

- Targets are research-side labels, never inputs to a live signal.

## 6. Fit A Model

- Start simple: check missing and invalid values, fit a linear regression,
  validate out of sample, and compare against simple baselines.
- Before advancing a valuation, inspect its outliers and how often it is
  invalid; this often exposes bad behavior in underlying signals.
- See [Fitting A Model](core-workflow/fitting-a-model.md).

## 7. Plug The Valuation Into Actors

- `Quoter` places passive orders around the actor's fair value; `Aggressor`
  sends IOC orders when the market is sufficiently mispriced.
- See [Actors](concepts/actors/README.md) and
  [Build A Strategy](core-workflow/build-a-strategy.md).

## 8. Simulate, Then Run Live

- Run strategy simulation before live trading; both use the same signal graph
  and actor logic. See [Replay Vs Live](architecture/overview.md#replay-vs-live).

## 9. Measure And Iterate

- [Post-Trade Analysis](core-workflow/post-trade-analysis.md): action and fill
  context from simulation and live runs.
- [Market Stats](operations/market-stats.md): hourly volume, spreads, and
  update counts.
- [Profiling](core-workflow/profiling.md): where Engine and signal time goes.
- [CLI Commands](reference/cli-commands.md): commands for each step.
