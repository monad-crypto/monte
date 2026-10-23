# Quant Workflow

This system is built around one idea: research, replay, data recording, and live
trading should share the same market-data and signal path. A signal that works
in signal sampling should be the same signal a live actor reads.

## Contents

- [1. Have A Signal Idea](#1-have-a-signal-idea)
- [2. Write Signals](#2-write-signals)
- [3. Sample At Reasonable Moments](#3-sample-at-reasonable-moments)
- [4. Build A Matrix](#4-build-a-matrix)
- [5. Define A Target](#5-define-a-target)
- [6. Fit A Model](#6-fit-a-model)
- [7. Plug Fair Value Into Actors](#7-plug-fair-value-into-actors)
- [8. Replay, Simulate, Then Run Live](#8-replay-simulate-then-run-live)
- [9. Measure And Iterate](#9-measure-and-iterate)

## 1. Have A Signal Idea

Start with a hypothesis about market state.

Examples:

- short-term momentum from an `EMA` over trades.
- cross-venue fair value from external midpoint prices.
- depth imbalance from `PriceForNotional` bid and ask prices.
- spread or liquidity regime from fixed-notional depth.

Keep the idea parameterized. A parameterized signal can be fitted, swept, and
reused.

## 2. Write Signals

Signals are deterministic functions over market data and other signals. Some
subscribe directly to market-data updates, such as level changes or trades. Others compose
existing signals.

See [Signals](concepts/signals.md) for the available signal types and
[Signals](../crates/signals/SIGNALS.md) for the Rust-facing
reference. Use [Use the Signal Library](core-workflow/signal-library.md)
before adding a new Rust Signal.

## 3. Sample At Reasonable Moments

A model matrix needs rows. Rows are produced by samplers:

- `BookSampler`: sample on packets with book changes, or on each matching
  update with `intra_packet=True`. A multi-level book batch counts as one
  update.
- `TradeSampler`: sample on packets with trades, or on each matching trade
  with `intra_packet=True`.
- `ClockSampler`: sample on absolute time intervals.
- `ImpulseSampler`: sample when an impulse-style Signal emits a notification.
- `EOPSignalSampler`: sample at packet end using a magnitude or change threshold.
  See [Signal Sampling](core-workflow/signal-sampling.md#samplers) for the exact conditions.

Sampling chooses the rows used for fitting. The fitted valuation Signal still
evaluates over every packet in simulation and live runtime when its inputs
change, so choose samplers that emphasize informative market moments.

See [Signal Sampling](core-workflow/signal-sampling.md).

## 4. Build A Matrix

Signal sampling replays normalized market data and writes sampled signal values to a
sample table (`samples.csv`). This is the feature matrix for research.

The important point is that signal sampling uses `MarketDataEngine`, feeds, and
signals from the same path used by strategy replay and live trading.

See [Signal Sampling](core-workflow/signal-sampling.md).

## 5. Define A Target

A target is usually a future price move from the sampling point, for example:

```text
future_midpoint_bps = (future_midpoint - current_midpoint) / current_midpoint * 10000
```

Targets are research-side labels. They are not live signals unless you explicitly
turn them into a model output.

## 6. Fit A Model

Start simple:

- inspect missing values and invalid signals.
- fit a linear regression.
- validate out of sample.
- compare against simple baselines.

The fitted model produces fair value or edge. Before advancing that valuation,
inspect its outliers and measure what percentage of time or sampled rows it is
invalid; this often exposes undesirable behavior in the underlying signals.

See [Fitting A Model](core-workflow/fitting-a-model.md).

## 7. Plug Fair Value Into Actors

Actors consume fair value and market state:

- `Quoter` places passive orders around fair value.
- `Aggressor` sends IOC orders when the market is sufficiently mispriced.

See [Actors](concepts/actors.md) and
[Build A Strategy](core-workflow/build-a-strategy.md).

## 8. Replay, Simulate, Then Run Live

Use replay and simulation before live trading.
Use the same signal graph and actor logic in research and live execution.

See [Replay Vs Live](concepts/replay-vs-live.md).

## 9. Measure And Iterate

Operational stats and post-trade data close the loop:

- [Market Stats](core-workflow/market-stats.md) summarizes volume, spreads, and
  update counts by hour.
- [Profiling](core-workflow/profiling.md) shows where engine and signal time is
  spent.
- [CLI Commands](reference/cli-commands.md) gives command examples for
  fixtures, signal sampling, simulation, viewer, market data, and stats workflows.
- Post-trade records capture action and fill context for later analysis.
