# Profiling

Profiling answers a narrower question than "why is this command slow?": where
inside replay, market-data application, Signal evaluation, signal sampling, simulation,
or strategy processing did this run spend time?

The built-in profiler is compile-time gated. Binaries built without the
`profiling` feature do not include the timing counters.

## Quick Start

Run signal sampling with profiling:

```sh
ALGO_MM_PROFILE=1 cargo run -q \
  -p algo-mm-signal-sampling \
  --features profiling \
  --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/profiled.csv
```

Run strategy simulation with profiling:

```sh
cargo run -q \
  -p algo-mm-runtime \
  --features profiling \
  --bin strategy_simulation -- \
  --config tests/fixtures/simulations/kuru_monusdc_20260628/simulation.json \
  --profile
```

The summary prints to stderr. Signal sampling CSV output and simulation result JSON
are unchanged.

For repeated timing work, build the profiling binary once and call it directly:

```sh
cargo build --release -p algo-mm-signal-sampling --features profiling --bin signal_sampling
cargo build --release -p algo-mm-runtime --features profiling --bin strategy_simulation
```

Then run the release binary with the same flags. This avoids measuring Cargo
startup or incremental compilation.

## Enabling Profiling

Signal sampling enables runtime profiling from `ALGO_MM_PROFILE`:

```text
ALGO_MM_PROFILE=1
ALGO_MM_PROFILE=true
ALGO_MM_PROFILE=yes
```

False values disable runtime profiling even in a profiling build:

```text
ALGO_MM_PROFILE=0
ALGO_MM_PROFILE=false
ALGO_MM_PROFILE=off
ALGO_MM_PROFILE=no
```

`strategy_simulation` uses a CLI flag instead:

```sh
target/release/strategy_simulation \
  --config /path/to/simulation.json \
  --profile
```

If the binary was not built with `--features profiling`, `--profile` exits with
an error.

## Reading The Summary

Counter lines have this shape:

```text
  label: count=123 total=45.678ms avg=371.366us
```

- `count` is the number of times that region was measured.
- `total` is cumulative time spent in that region.
- `avg` is `total / count`.

Counters are often nested. Do not add every line together and expect wall-clock
time. Use the profile to find where time concentrates, and use external wall
timing to measure end-to-end impact.

## Signal Sampling Sections

Signal sampling profiling emits these high-level blocks:

- `signal_sampling`: sampling-specific work, including packet application,
  sampler/lookahead processing, row construction, and CSV writing.
- `historical_replay`: loading normalized historical data into packet streams.
- `profile`: shared `MarketDataEngine` work, including feed mutation and
  signal graph dispatch.
- `signal_graph`: Signal callback and dependency propagation totals.
- `signal_graph_book_phases` and `signal_graph_trade_phases`: lower-level callback
  dispatch costs inside book and trade event processing.
- `signals`: per-Signal totals sorted by cumulative time.

Start with the large top-level totals:

- `replay_load_total`, `historical_replay.avro_read`, or
  `historical_replay.packet_normalize`: data loading or normalization is
  dominating.
- `market_data_update`, `feed_apply`, `feed_mutate`, or `feed_clone`: book
  maintenance or feed copying is dominating.
- `signal_graph_book`, `signal_graph_trade`, `feed_callbacks`, `signal_updates`, or
  `signal_valid_updates`: Signal graph computation is dominating.
- `sampling_update`, `sampler_cycle`, `sampler_end_of_packet`,
  `event_clock_lookaheads`, `signal_lookaheads`, or `lookahead_instantiate`:
  sampling or lookahead work is dominating.
- `append_rows`, `row_signal_snapshots`, `csv_total`, or `csv_rows`: row
  materialization or output writing is dominating.

The `signals:` block is usually the fastest way to find an expensive valuation.
It attributes callback time by Signal id and breaks that time into feed
callbacks, dependency updates, validity updates, and after-packet callbacks.

## Simulation Sections

Simulation profiling emits the shared replay and market-data/signal-graph blocks,
plus simulation-specific blocks:

- `simulation`: whole-run totals, replay load, event-loop time, final venue
  polling, CSV writing, validation, and summary generation.
- `simulation_handler`: per-packet and clock callback handling around the exchange
  simulator and `StrategyRunner`.
- `strategy_engine`: strategy-side work, including signal snapshots, shared
  book aggregation, PnL marking, resting-order sync, actor callbacks, order
  manager updates, and post-trade records.
- `profile`, `signal_graph`, `signal_graph_*_phases`, and `signals`: the same shared
  market-data and Signal counters used by signal sampling.

Good first reads:

- If `replay_load_total` is large, the run is mostly loading historical data.
- If `event_loop` is large but `replay_load_total` is small, focus on runtime
  packet, clock, simulator, strategy, or Signal work.
- If `time_clock_ticks` is high, the strategy has timer-driven Signals. Those
  clock callbacks can affect valuation and order decisions, but they should not require
  book maintenance.
- If `venue_on_market_data`, `venue_advance`, or `venue_poll` is large, inspect
  simulator order-book or response processing.
- If `strategy_market_data` or `strategy_time_clock` is large, inspect
  `strategy_engine` and shared `signals` counters.
- If `actor_intents`, `order_manager_apply_intents`, `action_records`, or
  `fill_records` is large, focus on actor/order state rather than Signal
  evaluation.

## Benchmarking Workflow

Use the built-in profiler and wall-clock timing together.

1. Choose one fixed command, time window, data root, market-data config, and
   build mode. Do not compare a 15-minute debug run to a 2-hour release run.
2. Build the profiling binary before measuring.
3. Run the command once to warm filesystem and OS caches if you care about
   steady-state CPU time.
4. Record stdout and stderr separately. The useful profile text is on stderr;
   simulation result JSON is on stdout.
5. Record wall time and the profile totals before changing code.
6. Make one optimization at a time.
7. Rerun the exact same command and compare both wall time and profile totals.
8. If performance improves, run both fixture suites before committing.
9. Inspect changed fixture output. Explain every difference.

The repository requires both suites after a successful optimization:

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'
PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation
```

Commit only after the comparison improves and both suites pass.
See [AGENTS.md](../../AGENTS.md).

## What It Does Not Measure

The built-in profiler is not a sampling CPU profiler. It does not tell you
which source lines consumed CPU inside a measured region, and it does not
attribute time spent before the binary starts.

Use external profilers when you need whole-process CPU stacks, allocation
profiles, cache behavior, or OS-level I/O detail. Use the built-in profile first
when you need to decide which repo subsystem deserves that deeper inspection.

## Common Pitfalls

- Comparing different windows. Market data can have dense bursts, sparse
  periods, and very different clock/update ratios.
- Comparing different builds. Debug, release, profiling-release, and
  non-profiling-release timings are not interchangeable.
- Measuring Cargo. `cargo run` is convenient, but release binaries are better
  for repeated timing.
- Ignoring output equality. A faster run that changes sample rows, actions,
  responses, or PnL is not an optimization.
- Treating nested counters as additive. Use the large totals to locate a
  bottleneck, then drill down into the relevant section.

## Signal sampling input memory

CSV signal sampling runs read historical input in one-minute windows through
`HistoricalReplayRun::load_continuous_packet_stream`, and strategy simulation
reads its input the same way, unless a simulator models fill lookahead (a
negative `fill_delta_vs_md_ms`), which needs the whole range at once. The
initial window also loads any bootstrap data needed to reconstruct the book.
Each feed retains its parser/book state between windows, and the sampling run
retains its signal, sampler, and lookahead state; later windows do not reapply
seed snapshots. Consumed input packets are released as replay proceeds. Each
feed reads its windows on its own thread, up to two windows ahead of the
replay, so loading the next windows overlaps processing the current one.

CSV output is also incremental: after each packet or clock callback, completed rows
are written in row order through the buffered writer and released. Without
lookaheads, output memory covers only rows from the current callback. With time
lookaheads, rows are retained until their lookahead targets are fulfilled;
lookaheads beyond the sampling end remain blank and do not delay writing.

This is not a hard bound on total signal sampling memory. An unresolved trade-count,
BBO-change, volume, or signal lookahead can hold up the front of the output queue,
retaining later rows and pending lookahead state until completion. At completion,
unfulfilled lookahead cells remain blank.

Before any window is read, a replay that requires its data to reach the end
checks the last window once, so an archive that stops short fails at the start
of the run rather than after it.

A replay or output error can leave a partial CSV on disk. Treat output as complete
only when the command exits successfully. `csv_total` and `csv_rows` now measure
incremental serialization during replay as well as the final drain.

Each window walks every record of the archive files it overlaps and keeps a
record only when that record's own timestamp falls in the window. Archives are
not sorted -- live recordings interleave streams keyed by venue event time -- so
a record's window can never be inferred from its position in the file. Each
feed decodes a segment once and keeps its rows until the windows move past it,
so a fifteen-minute segment is decoded once, not once per one-minute window it
spans. A feed therefore holds the decoded rows of the one or two segments its
current window overlaps.

Within a window records still replay in file order, so where an archive is out
of order the window size is observable: a record whose timestamp sits just
before a boundary replays ahead of the later-timestamped records it trails in
the file, instead of behind them. Only websocket venues are affected --
binance, bybit, coinbase, databento, hyperliquid and lighter archives interleave
streams, while on-chain venues are block ordered. Compare sample tables at one chunk
size, not across sizes. Signal sampling and strategy simulation share the window
size (`CONTINUOUS_REPLAY_WINDOW_NS`), so both replay these records in the same order.

When profiling, `replay_load_total` includes the lazy iterator reads, and
packet/update counts are collected after replay completes.
