# Testing

- **Fixtures are the behavior spec.** A change to signals, venue parsers,
  actors, or strategies shows up as a fixture diff, and that diff is what a
  reviewer reads.
- **Run both suites before a PR, whatever the change touches.** The Python
  signal sampling and simulation tests build and run the Rust binaries, so a
  Rust-only change can break them. The Python suite needs Python 3.10+.
- **Never edit a fixture by hand, or regenerate one just to pass.**
  Regenerate it, then explain every changed row, column, and value;
  unexplained churn blocks the commit.
- **There is no single regenerate switch.** Each signal sampling test file
  reads its own environment variable; simulation fixtures use
  `REGENERATE_SIMULATION_FIXTURES=1`.
- **Before changing a signal or venue parser,** make sure a signal sampling
  test shows the current behavior, adding one in an earlier commit if not.
- **Every input is checked in;** CI downloads no data, and tests that call
  live venue APIs or a chain are `#[ignore]`d.

Commands: [CLI Commands](../reference/cli-commands.md#fixture-checks).
Writing a signal sampling test:
[Write a New Signal](writing-a-new-signal.md).

## Contents

- [Suites](#suites)
- [Fixtures And Test Data](#fixtures-and-test-data)
- [Signal Sampling Tests](#signal-sampling-tests)
- [Simulation Tests](#simulation-tests)
- [Other Pinned Behavior](#other-pinned-behavior)
- [Making Test Data](#making-test-data)
- [Reviewing A Fixture Diff](#reviewing-a-fixture-diff)

## Suites

Run both before opening a PR, whatever the change touches:

```bash
cargo test --workspace
PYTHONPATH=src python3 -m unittest discover -s tests
```

- The Python suite needs Python 3.10 or newer; use `python3.12` where
  `python3` is older. It needs only the standard library; with pandas
  installed, one DataFrame test also runs.
- Python signal sampling and simulation tests run `cargo build` and the Rust
  binaries themselves, so a Rust-only change can break them.
- CI (`.github/workflows/tests.yml`) runs both suites on every PR and on
  pushes to `main`, on Python 3.12, with `cargo test --workspace --locked`.
  It downloads no data: every input is checked in.
- Rust tests that call live venue APIs or a chain are `#[ignore]`d. Run one
  with `cargo test -p <crate> -- --ignored <test path>`.

Narrower runs while iterating:

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'
PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation
```

More single-test commands are in
[CLI Commands](../reference/cli-commands.md#fixture-checks).

## Fixtures And Test Data

The glossary separates two things that share `tests/fixtures/`:

- **Fixture**: a checked-in expected output a test compares against: a
  sample table, or a simulation's actions, responses, states, and result.
- **Test data**: checked-in inputs a test reads: segments under
  `tests/fixtures/market_data/<venue>/`, raw venue messages
  (`tests/fixtures/kraken/messages*.jsonl`,
  `tests/fixtures/hellotrade/messages.jsonl`), and fake RPC servers
  (`tests/perpl_rpc_fixture.py`, `tests/drake_rpc_fixture.py`).

Never edit a fixture by hand; regenerate it and review the diff. Never
regenerate a fixture to make a test pass without explaining every change.

## Signal Sampling Tests

`tests/test_*signal_sampling*.py`. Each runs signal sampling over test data
through the production API (`SignalSampling.run` in
`algo_trading.signal_sampling`), which builds the `signal_sampling` binary
with cargo, and compares the sample table to a CSV fixture. Tests that
exercise a venue parser end to end (HelloTrade, Perpl) first run that
venue's recorder over test data to produce segments.

Fixtures are named
`tests/fixtures/<venue>_<symbol>_<what>_<date>_<start>_<end>.csv`, with a
few in subdirectories (`hellotrade/`, `perpl_book/`,
`perpl_position_closed/`) that have their own READMEs.

What a signal sampling test must contain is in
[Write a New Signal](writing-a-new-signal.md): at least 200 rows, a sampler
that hits the interesting moments, and the book and trade context columns.
[Market Data Correctness](../architecture/market-data-correctness.md#fixture-requirements-for-new-feeds)
has the equivalent for a new feed.

### Regenerating

There is no single switch: each file reads its own environment variable.
A new signal sampling test should read
`REGENERATE_SIGNAL_SAMPLING_FIXTURES=1` and join its row below.

| Variable | Test files |
| --- | --- |
| `REGENERATE_SIGNAL_SAMPLING_FIXTURES=1` | `test_signal_sampling`, `test_coinbase_trade_age_signal_sampling`, `test_now_signal_sampling`, `test_kuru2_signal_sampling`, `test_aggregate_signal_sampling`, `test_book_imbalance_signal_sampling` |
| `UPDATE_BOOK_SAMPLER_ANY_UPDATE_FIXTURES=1` | `test_book_sampler_any_update_signal_sampling` |
| `UPDATE_BBO_CHANGE_LOOKAHEAD_FIXTURES=1` | `test_bbo_change_lookahead_signal_sampling` |
| `UPDATE_LEVEL_BOOK_FIXTURES=1` | `test_level_book_signal_sampling` |
| `UPDATE_BYBIT_BOOK_DEPTH_LIMIT_FIXTURE=1` | `test_bybit_book_depth_limit_signal_sampling` |
| `UPDATE_KURU_BOOK_DEPTH_FIXTURE=1` | `test_kuru_book_depth_pricing_signal_sampling` |
| `UPDATE_RELATIVE_PRICE_FIXTURE=1` | `test_relative_price_signal_sampling` |
| `UPDATE_HELLOTRADE_FIXTURE=1` | `test_hellotrade_signal_sampling` |
| `REGENERATE_PERPL_SIGNAL_SAMPLING=1` | `test_perpl_book_signal_sampling` |
| None: update the CSV from the test's output | `test_crystal_signal_sampling`, `test_crystal_event_signal_sampling`, `test_kuru_stale_orders_signal_sampling`, `test_perpl_position_closed_signal_sampling` |

For example:

```bash
REGENERATE_SIGNAL_SAMPLING_FIXTURES=1 PYTHONPATH=src \
  python3 -m unittest tests.test_kuru2_signal_sampling
```

## Simulation Tests

`tests/test_strategy_simulation.py` runs strategy simulation
(`cargo run -p algo-mm-runtime --bin strategy_simulation`) over
`tests/fixtures/market_data`. Each case is a directory under
`tests/fixtures/simulations/` holding its inputs (`simulation.json`,
`strategy.json`) and fixtures:

| File | Pins |
| --- | --- |
| `actions.csv` | Every order request the strategy sent, with the market and valuation it saw |
| `responses.csv` | Every simulated venue response but fills |
| `fills.csv` | Every simulated fill, with the position after each |
| `states.csv` | Each Strategy mode change, with PnL, high-water mark, drawdown, and valuation at that moment |
| `result.json` | Summary: `pnl`, `closed_usd`, and per-instrument fills, volume, positions, and attempt/reject counts |

A batch case (several strategies over one window) has a `summary.json` and
one subdirectory per strategy instead.

- Regenerate with `REGENERATE_SIMULATION_FIXTURES=1`. The inline assertions
  on fill counts, positions, and PnL still run against the new numbers.
- Every result is checked for the PnL identity
  `closed_usd + sum(ending_position * ending_mark_price) == pnl` and for
  `pass_volume + aggr_volume == volume`.
- Run the simulation tests after any actor or strategy change. A change that
  makes any case's `pnl` reach -1000 or below needs calling out in review.

## Other Pinned Behavior

| Test | Pins |
| --- | --- |
| `every_update_round_trips_through_the_live_envelope` (`crates/market_data/src/live_publish.rs`) | Every `MarketDataUpdate` variant survives the live stream unchanged. A new field or variant needs a case with every optional field set. |
| `markets_recorded_before_the_rule_keep_their_names` (each resolver in `crates/venues`) | The instrument names already recorded for each venue. |
| Venue parser tests in `crates/market_data` | Parsing of checked-in raw messages and archives (Kraken, HelloTrade, Crystal, Perpl, Drake). |
| `crates/market_data/tests/simple_strategy_replay.rs` | A small replay that drives orders from a valuation, end to end in Rust. |

Feed replay has unit tests only, no fixtures.

## Making Test Data

On-chain test data (Kuru, Perpl, Drake) comes from
`scripts/market_data/fixture.py`, which writes the seed book snapshot from the
minute before the window and the events through 60 seconds after it, as
`SEGMENT_SECONDS=900` segments. Run it with `plan` first, then `run`; the full
example is in
[Data Backfill](../operations/data-backfill/fixtures.md). Keep windows
short: every segment is checked in.

## Reviewing A Fixture Diff

Review it as an independent reviewer would:

- Every changed row, column, timestamp, and value must follow from the
  intended change. Unrelated churn, missing rows, or extra rows block the
  commit until they are explained.
- Before changing a signal or venue parser, check the existing signal
  sampling tests show the current behavior. If they do not, add the missing
  test in an earlier commit, so the parser change's diff shows exactly what
  it changed.
- For simulation diffs, read actions, responses, states, and result together:
  a changed fill should explain the changed position, and the changed
  position the changed PnL.
