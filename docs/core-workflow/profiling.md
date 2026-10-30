# Profiling

How to find where a signal sampling or strategy simulation run spends time,
and how signal sampling holds input and output in memory.

The built-in profiler is compile-time gated: binaries built without the
`profiling` feature have no timing counters.

## Contents

- [Quick Start](#quick-start)
- [Enabling Profiling](#enabling-profiling)
- [Reading The Summary](#reading-the-summary)
- [Signal Sampling Sections](#signal-sampling-sections)
- [Simulation Sections](#simulation-sections)
- [Benchmarking Workflow](#benchmarking-workflow)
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

The summary prints to stderr; the sample table and simulation result JSON
(stdout) are unchanged. For repeated timing, build release binaries once and
run them with the same flags:

```sh
cargo build --release -p algo-mm-signal-sampling --features profiling --bin signal_sampling
cargo build --release -p algo-mm-runtime --features profiling --bin strategy_simulation
```

## Enabling Profiling

- `signal_sampling` reads `ALGO_MM_PROFILE`: on with `1`, `true`, `yes`; off,
  even in a profiling build, with `0`, `false`, `off`, `no`.
- `strategy_simulation` takes `--profile` instead, and exits with an error if
  the binary was not built with `--features profiling`.

## Reading The Summary

```text
  label: count=123 total=45.678ms avg=371.366us
```

`count` is times measured, `total` cumulative time, `avg` is `total / count`.
Counters nest, so lines do not sum to wall-clock time: use the profile to find
where time concentrates and wall timing for end-to-end impact. It does not
attribute time to source lines; for CPU stacks, allocations, or I/O, use an
external profiler on the subsystem the built-in profile points to.

## Signal Sampling Sections

| Block | Covers |
| --- | --- |
| `signal_sampling` | Sampling-specific work: packet application, sampler/lookahead processing, row construction, CSV writing. |
| `historical_replay` | Loading normalized historical data into packet streams. |
| `profile` | Shared `MarketDataEngine` work, including feed mutation and signal graph dispatch. |
| `signal_graph` | Signal callback and dependency propagation totals. |
| `signal_graph_book_phases`, `signal_graph_trade_phases` | Lower-level callback dispatch inside book and trade processing. |
| `signals` | Per-signal totals, sorted by cumulative time. |

| Large counters | Dominant cost |
| --- | --- |
| `replay_load_total`, `historical_replay.avro_read`, `historical_replay.packet_normalize` | Data loading or normalization. |
| `market_data_update`, `feed_apply`, `feed_mutate`, `feed_clone` | Book maintenance or feed copying. |
| `signal_graph_book`, `signal_graph_trade`, `feed_callbacks`, `signal_updates`, `signal_valid_updates` | Signal graph computation. |
| `sampling_update`, `sampler_cycle`, `sampler_end_of_packet`, `event_clock_lookaheads`, `signal_lookaheads`, `lookahead_instantiate` | Sampling or lookahead work. |
| `append_rows`, `row_signal_snapshots`, `csv_total`, `csv_rows` | Row materialization or output writing. |

The `signals:` block is usually the fastest way to find an expensive valuation:
it attributes time by signal id, split into feed callbacks, dependency
updates, validity updates, and after-packet callbacks.

## Simulation Sections

Simulation emits the shared blocks (`profile`, `signal_graph`,
`signal_graph_*_phases`, `signals`) plus:

| Block | Covers |
| --- | --- |
| `simulation` | Whole-run totals: replay load, event loop, final venue polling, CSV writing, validation, summary generation. |
| `simulation_handler` | Per-packet and clock callback handling around the exchange simulator and `StrategyRunner`. |
| `strategy_engine` | Strategy-side work: signal snapshots, shared book aggregation, PnL marking, resting-order sync, actor callbacks, order manager updates, post-trade records. |

| Large counters | Look at |
| --- | --- |
| `replay_load_total` | Historical data loading. |
| `event_loop` (with small `replay_load_total`) | Runtime packet, clock, simulator, strategy, or signal work. |
| `time_clock_ticks` | Timer-driven signals. |
| `venue_on_market_data`, `venue_advance`, `venue_poll` | Simulator order-book or response processing. |
| `strategy_market_data`, `strategy_time_clock` | `strategy_engine` and the shared `signals` counters. |
| `actor_intents`, `order_manager_apply_intents`, `action_records`, `fill_records` | Actor/order state, not signal evaluation. |

## Benchmarking Workflow

1. Fix one command, time window, data root, market-data config, and build mode
   (debug, release, and profiling-release timings are not comparable; neither
   are different windows).
2. Build the profiling binary first; use release binaries, not `cargo run`.
3. Run once to warm filesystem caches if you care about steady-state time.
4. Record wall time and profile totals (stderr) before changing code.
5. Make one optimization at a time; rerun the exact same command and compare.
6. If performance improves, run both fixture suites and explain every changed
   output; a faster run that changes rows, actions, responses, or PnL is not
   an optimization:

   ```sh
   PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'
   PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation
   ```

See [AGENTS.md](../../AGENTS.md).

## Signal sampling input memory

Input:

- CSV signal sampling reads historical input in one-minute windows through
  `HistoricalReplayRun::load_continuous_packet_stream`. Strategy simulation
  reads the same way, unless a simulator models fill lookahead (a negative
  `fill_delta_vs_md_ms`), which needs the whole range at once.
- The initial window also loads bootstrap data to reconstruct the book; later
  windows keep feed, signal, sampler, and lookahead state and do not reapply
  seed snapshots. Consumed packets are released as replay proceeds.
- Each feed reads on its own thread, up to two windows ahead of replay.
- A replay that requires data to the end checks the last window before
  reading any, so an archive that stops short fails at the start of the run.

Output:

- After each packet or clock callback, completed rows are written in row order
  through a buffered writer and released. Without lookaheads, only the current
  callback's rows are held.
- Rows wait for their lookaheads; lookaheads past the sampling end stay blank
  and do not delay writing. This is not a hard bound: an unresolved
  trade-count, BBO-change, volume, or signal lookahead holds the front of the
  queue and every later row until it resolves or the run ends.
- A replay or output error can leave a partial CSV. Treat output as complete
  only when the command exits successfully.

Segment decoding and record order:

- Each feed decodes a segment once and keeps its rows while its window
  overlaps it, so a feed holds the decoded rows of one or two segments.
- Each window keeps only records whose own timestamp falls in it and replays
  them in file order. Websocket venue segments (binance, bybit, coinbase,
  databento, hyperliquid, lighter) interleave streams and are not sorted, so
  the window size changes the order of near-boundary records; on-chain venues
  are block ordered. Compare sample tables at one window size.
- Signal sampling and strategy simulation share the window size
  (`CONTINUOUS_REPLAY_WINDOW_NS`), so both replay records in the same order.

Profiling counters: `replay_load_total` includes the lazy iterator reads;
`csv_total` and `csv_rows` include incremental writes during replay; packet
and update counts are collected after replay completes.
