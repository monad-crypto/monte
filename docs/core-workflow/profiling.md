# Profiling

- **Build with `--features profiling`.** The profiler is compile-time gated:
  without it there are no counters, and `strategy_simulation --profile`
  exits with an error.
- **Turn it on per run:** `ALGO_MM_PROFILE=1` for `signal_sampling`,
  `--profile` for `strategy_simulation`. The summary goes to stderr; outputs
  are unchanged.
- **Counters nest, so they do not sum to wall time.** Use the profile to find
  where time concentrates, and wall-clock timing for end-to-end impact. The
  `signals` block attributes time per Signal.
- **Compare like with like:** the same command, window, data, and build mode,
  on release binaries rather than `cargo run`.
- **A faster run that changes output is not an optimization.** Run both
  fixture suites and explain every difference before committing.
- **Signal sampling streams its input in one-minute windows and writes rows
  as they complete,** but an unresolved lookahead can hold rows in memory, so
  memory is not hard-bounded.

Repository rules for optimizations: [AGENTS.md](../../AGENTS.md).

## Contents

- [Quick Start](#quick-start)
- [Enabling Profiling](#enabling-profiling)
- [Reading The Summary](#reading-the-summary)
- [Signal Sampling Sections](#signal-sampling-sections)
- [Simulation Sections](#simulation-sections)
- [Benchmarking Workflow](#benchmarking-workflow)
- [What It Does Not Measure](#what-it-does-not-measure)
- [Common Pitfalls](#common-pitfalls)
- [Signal sampling input memory](#signal-sampling-input-memory)

## Quick Start

Signal sampling:

```sh
ALGO_MM_PROFILE=1 cargo run -q \
  -p algo-mm-signal-sampling \
  --features profiling \
  --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/profiled.csv
```

Strategy simulation:

```sh
cargo run -q \
  -p algo-mm-runtime \
  --features profiling \
  --bin strategy_simulation -- \
  --config tests/fixtures/simulations/kuru_monusdc_20260628/simulation.json \
  --profile
```

- The summary prints to stderr. The sample table and simulation result JSON are
  unchanged.
- For repeated timing, build once and run the release binary with the same
  flags, so Cargo startup and incremental compilation are not measured:

  ```sh
  cargo build --release -p algo-mm-signal-sampling --features profiling --bin signal_sampling
  cargo build --release -p algo-mm-runtime --features profiling --bin strategy_simulation
  ```

## Enabling Profiling

- `signal_sampling` reads `ALGO_MM_PROFILE`:
  - on: `1`, `true`, `yes`.
  - off, even in a profiling build: `0`, `false`, `off`, `no`.
- `strategy_simulation` takes `--profile` instead, and exits with an error if
  the binary was not built with `--features profiling`:

  ```sh
  target/release/strategy_simulation \
    --config /path/to/simulation.json \
    --profile
  ```

## Reading The Summary

```text
  label: count=123 total=45.678ms avg=371.366us
```

- `count`: times the region was measured.
- `total`: cumulative time in the region.
- `avg`: `total / count`.

Counters nest, so lines do not sum to wall-clock time. Use the profile to find
where time concentrates, and external wall timing to measure end-to-end impact.

## Signal Sampling Sections

| Block | Covers |
| --- | --- |
| `signal_sampling` | Sampling-specific work: packet application, sampler/lookahead processing, row construction, CSV writing. |
| `historical_replay` | Loading normalized historical data into packet streams. |
| `profile` | Shared `MarketDataEngine` work, including feed mutation and signal graph dispatch. |
| `signal_graph` | Signal callback and dependency propagation totals. |
| `signal_graph_book_phases`, `signal_graph_trade_phases` | Lower-level callback dispatch inside book and trade processing. |
| `signals` | Per-signal totals, sorted by cumulative time. |

Which large top-level total points where:

| Counters | Dominant cost |
| --- | --- |
| `replay_load_total`, `historical_replay.avro_read`, `historical_replay.packet_normalize` | Data loading or normalization. |
| `market_data_update`, `feed_apply`, `feed_mutate`, `feed_clone` | Book maintenance or feed copying. |
| `signal_graph_book`, `signal_graph_trade`, `feed_callbacks`, `signal_updates`, `signal_valid_updates` | Signal graph computation. |
| `sampling_update`, `sampler_cycle`, `sampler_end_of_packet`, `event_clock_lookaheads`, `signal_lookaheads`, `lookahead_instantiate` | Sampling or lookahead work. |
| `append_rows`, `row_signal_snapshots`, `csv_total`, `csv_rows` | Row materialization or output writing. |

The `signals:` block is usually the fastest way to find an expensive valuation:
it attributes callback time by signal id, split into feed callbacks, dependency
updates, validity updates, and after-packet callbacks.

## Simulation Sections

Simulation emits the shared blocks (`profile`, `signal_graph`,
`signal_graph_*_phases`, `signals`, same as signal sampling) plus:

| Block | Covers |
| --- | --- |
| `simulation` | Whole-run totals: replay load, event loop, final venue polling, CSV writing, validation, summary generation. |
| `simulation_handler` | Per-packet and clock callback handling around the exchange simulator and `StrategyRunner`. |
| `strategy_engine` | Strategy-side work: signal snapshots, shared book aggregation, PnL marking, resting-order sync, actor callbacks, order manager updates, post-trade records. |

Good first reads:

- `replay_load_total` large: the run is mostly loading historical data.
- `event_loop` large but `replay_load_total` small: look at runtime packet,
  clock, simulator, strategy, or signal work.
- `time_clock_ticks` high: the strategy has timer-driven signals. Their clock
  callbacks can affect valuation and orders but should not need book
  maintenance.
- `venue_on_market_data`, `venue_advance`, or `venue_poll` large: inspect
  simulator order-book or response processing.
- `strategy_market_data` or `strategy_time_clock` large: inspect
  `strategy_engine` and the shared `signals` counters.
- `actor_intents`, `order_manager_apply_intents`, `action_records`, or
  `fill_records` large: focus on actor/order state, not signal evaluation.

## Benchmarking Workflow

Use the built-in profiler and wall-clock timing together.

1. Fix one command, time window, data root, and build mode.
   Do not compare a 15-minute debug run to a 2-hour release run.
2. Build the profiling binary before measuring.
3. Run once to warm filesystem and OS caches if you care about steady-state CPU
   time.
4. Record stdout and stderr separately: the profile is on stderr, simulation
   result JSON on stdout.
5. Record wall time and profile totals before changing code.
6. Make one optimization at a time.
7. Rerun the exact same command; compare wall time and profile totals.
8. If performance improves, run both fixture suites before committing.
9. Inspect changed fixture output and explain every difference.

The repository requires both suites after a successful optimization:

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'
PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation
```

Commit only after the comparison improves and both suites pass. See
[AGENTS.md](../../AGENTS.md).

## What It Does Not Measure

- It is not a sampling CPU profiler: it does not attribute CPU to source lines
  within a region, or time spent before the binary starts.
- For whole-process CPU stacks, allocation profiles, cache behavior, or OS-level
  I/O, use an external profiler. Use the built-in profile first to decide which
  subsystem deserves that deeper look.

## Common Pitfalls

- Comparing different windows: market data has dense bursts, sparse periods,
  and very different clock/update ratios.
- Comparing different builds: debug, release, profiling-release, and
  non-profiling-release timings are not interchangeable.
- Measuring Cargo: `cargo run` is convenient; release binaries are better for
  repeated timing.
- Ignoring output equality: a faster run that changes sample rows, actions,
  responses, or PnL is not an optimization.
- Treating nested counters as additive: locate the bottleneck with the large
  totals, then drill into the relevant section.

## Signal sampling input memory

Input:

- CSV signal sampling reads historical input in one-minute windows through
  `HistoricalReplayRun::load_continuous_packet_stream`. Strategy simulation
  reads the same way, unless a simulator models fill lookahead (a negative
  `fill_delta_vs_md_ms`), which needs the whole range at once.
- The initial window also loads any bootstrap data needed to reconstruct the
  book.
- Each feed keeps its parser/book state between windows, and the sampling run
  keeps its signal, sampler, and lookahead state; later windows do not reapply
  seed snapshots.
- Consumed input packets are released as replay proceeds.
- Each feed reads its windows on its own thread, up to two windows ahead of
  replay, so loading overlaps processing.
- Before any window is read, a replay that requires its data to reach the end
  checks the last window once, so an archive that stops short fails at the start
  of the run rather than after it.

Output:

- CSV output is incremental: after each packet or clock callback, completed
  rows are written in row order through the buffered writer and released.
- Without lookaheads, output memory covers only the current callback's rows.
- With time lookaheads, rows are held until their lookahead targets are
  fulfilled; lookaheads past the sampling end stay blank and do not delay
  writing.
- This is not a hard memory bound: an unresolved trade-count, BBO-change,
  volume, or signal lookahead can hold the front of the output queue, retaining
  later rows and pending lookahead state until completion. At completion,
  unfulfilled lookahead cells stay blank.
- A replay or output error can leave a partial CSV. Treat output as complete
  only when the command exits successfully.

Segment decoding and record order:

- Each window walks every record of the segments it overlaps and keeps a record
  only when its own timestamp falls in the window. Segments are not sorted
  (live recordings interleave streams keyed by venue event time), so a record's
  window cannot be inferred from its position in the file.
- Each feed decodes a segment once and keeps its rows until the windows move
  past it: a fifteen-minute segment is decoded once, not once per one-minute
  window. A feed therefore holds the decoded rows of the one or two segments its
  current window overlaps.
- Within a window, records replay in file order, so for an out-of-order segment
  the window size is observable: a record timestamped just before a boundary
  replays ahead of later-timestamped records it trails in the file, instead of
  behind them.
- Only websocket venues are affected: binance, bybit, coinbase, databento,
  hyperliquid, and lighter segments interleave streams; on-chain venues are
  block ordered. Compare sample tables at one window size, not across sizes.
- Signal sampling and strategy simulation share the window size
  (`CONTINUOUS_REPLAY_WINDOW_NS`), so both replay these records in the same
  order.

Profiling counters:

- `replay_load_total` includes the lazy iterator reads.
- `csv_total` and `csv_rows` measure incremental serialization during replay as
  well as the final drain.
- Packet/update counts are collected after replay completes.
