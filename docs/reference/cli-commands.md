# CLI Commands

This page is a cookbook for common repo commands. Run commands from the repo
root unless a section says otherwise. Use each command's `--help` output as the
source of truth for less common flags.

## Environment

Common environment variables:

| Variable | Used by | Meaning |
| --- | --- | --- |
| `PYTHONPATH=src` | Python scripts/tests | Makes the local `algo_trading` package importable without installing it. |
| `MARKET_DATA_ROOT` | replay, signal sampling, viewer, stats | Local root containing normalized historical market-data files. |
| `MARKET_DATA_CONFIG` | replay, signal sampling, viewer | Optional market-data config override. |
| `SIGNAL_SAMPLING_ROOT` | `SignalSamplingSpec(name=...)` | Root for named sampling runs when `output_path` is omitted. |
| `ALGO_MM_PROFILE=1` | profiling builds | Enables runtime profile output when the binary was built with the `profiling` feature. |
| `RUST_LOG` | Rust binaries using logging | Optional log filtering. |
| `ALGO_DEPLOY_DIR` | research/deployment helpers | Override deploy config discovery. |

Most commands can be run through Cargo while developing. For repeated work,
build release binaries once and call `target/release/<binary>` directly:

```sh
cargo build --release -p algo-mm-signal-sampling --bin signal_sampling
cargo build --release -p algo-mm-runtime --bin strategy_simulation
```

## Fixture Checks

Run all simulation fixture tests:

```sh
PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation
```

Run all signal sampling tests (every `tests/test_*signal_sampling*.py`):

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'
```

Run one simulation fixture test:

```sh
PYTHONPATH=src python3 -m unittest \
  tests.test_strategy_simulation.StrategySimulationTests.test_kuru_monusdc_20260628_simulation_matches_fixtures
```

Run one signal sampling test:

```sh
PYTHONPATH=src python3 -m unittest \
  tests.test_signal_sampling.SignalSamplingSpecTests.test_kuru_monusdc_bbo_csv_signal_sampling_uses_rust_engine
```

When intentionally regenerating a simulation fixture, run the replay binary
against that fixture's `simulation.json`. This writes to the output paths inside
the fixture config, so inspect `actions.csv`, `responses.csv`, `states.csv`,
and summary JSON diffs carefully. Single-case fixtures store stdout in
`result.json`:

```sh
cargo run -q -p algo-mm-runtime --bin strategy_simulation -- \
  --config tests/fixtures/simulations/kuru_monusdc_20260628/simulation.json \
  > tests/fixtures/simulations/kuru_monusdc_20260628/result.json
```

Batch fixtures use `summary.json` instead of `result.json`.

## Signal Sampling

Run signal sampling from a JSON spec:

```sh
MARKET_DATA_ROOT=tests/fixtures/market_data \
cargo run -q -p algo-mm-signal-sampling --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/samples.csv
```

If `--spec` is omitted, `signal_sampling` reads the spec JSON from stdin. If
`--output-path` is omitted, the spec must contain `output_path` or a `name`
that can be resolved under `SIGNAL_SAMPLING_ROOT`.

Build a trace JSON for Signal Viewer:

```sh
MARKET_DATA_ROOT=tests/fixtures/market_data \
cargo run -q -p algo-mm-signal-sampling --bin signal_sampling -- \
  --trace-json \
  --viewer-instrument KURU.MONUSDC \
  --book-depth 50 \
  --spec /path/to/spec.json \
  --output-path target/signal-viewer-traces/trace.json
```

Use more than one displayed book by repeating `--viewer-instrument`. Override
depth for one book with `--viewer-instrument-depth INSTRUMENT=DEPTH`.

Run signal sampling with profiling:

```sh
ALGO_MM_PROFILE=1 cargo run -q \
  -p algo-mm-signal-sampling \
  --features profiling \
  --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/profiled.csv
```

The profile summary prints to stderr; the CSV output is unchanged.

## Strategy Simulation

Run one simulation config:

```sh
cargo run -q -p algo-mm-runtime --bin strategy_simulation -- \
  --config target/simulation/simulation.json
```

Run it with profiling:

```sh
cargo run -q \
  -p algo-mm-runtime \
  --features profiling \
  --bin strategy_simulation -- \
  --config target/simulation/simulation.json \
  --profile
```

Simulation configs write:

- `actions.csv`: strategy submit, cancel, modify, and IOC decisions.
- `responses.csv`: order acceptances, rejections, cancel responses,
  expirations, and fills.
- `states.csv`: strategy mode, PnL, drawdown, and fair-value validity
  snapshots.
- stdout JSON: single-case runs have top-level `pnl`, `closed_usd`, and
  `instr_stats`; batch runs have a top-level `strategies` map keyed by case
  name.

Python `StrategySimulation` and `StrategySimulationBatch` helpers are usually
better for constructing configs programmatically. See
[Build A Strategy](../core-workflow/build-a-strategy.md).

## Signal Viewer

Open a checked-in simulation fixture or an output directory:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru_monusdc_20260628 \
  --port 8765
```

List actions or fills before opening a focused trace:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru_monusdc_20260628 \
  --list-actions \
  --list-limit 20

PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru_monusdc_20260628 \
  --list-fills \
  --list-limit 20
```

Focus around a fill:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py \
  kuru_monusdc_20260628 \
  --around-fill 55 \
  --before 1s \
  --after 250ms \
  --port 8765
```

Useful flags:

- `--refresh-cache`: rebuild the trace after changing market data, strategy
  JSON, or viewer options.
- `--source-from-cloud`: fetch required partitions before building the trace.
- `--actions-csv` and `--fills-csv`: override simulation CSV paths.
- `--print-config`: show inferred inputs without starting the server.

See [Signal Viewer](../core-workflow/signal-viewer.md).

## Feed Replay

Print feed-owned books after matching updates:

```sh
cargo run -q -p algo-mm-market-data --bin feed_replay -- \
  --instrument KURU.MONUSDC \
  --date 2026-05-26 \
  --start-time 00:00:00 \
  --stop-time 00:01:00 \
  --type bbo \
  --market-data-root tests/fixtures/market_data
```

`--type` can be repeated or comma-separated. Valid values include `trade`,
`trades`, `bbo`, `bbo_quantity`, `bbo_price`, and `all`. If omitted,
`feed_replay` prints all matching updates.

## Market Data Maintenance

Plan a bounded Databento, Kuru, Perpl, or Drake backfill:

```sh
PYTHONPATH=src python3 scripts/market_data/backfill.py plan \
  --exchange kuru \
  --start 2026-06-20T00:00:00Z \
  --end 2026-06-20T01:00:00Z \
  --market-data-root /data/market_data \
  --staging-root /data/market_data-staging \
  --seed-checkpoint /data/market_data/kuru/checkpoints/seed.checkpoint.json
```

Run the backfill by changing `plan` to `run`. Use `--skip-upload` and
`--skip-catalog` for local-only work.

Databento backfills use timestamps only and do not accept block, checkpoint, or
RPC options:

```sh
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange databento \
  --start 2026-09-18T14:30:00Z \
  --end 2026-09-18T14:31:00Z \
  --market-data-root /data/market_data \
  --config crates/market_data/config/databento-market-data.json \
  --segment-seconds 900
```

Run the Drake recorder directly. `MARKET_DATA_ROOT` and
`MARKET_DATA_SEGMENT_SPOOL` are required; `none` records without announcing
segments:

```sh
DRAKE_MARKET_DATA_CONFIG=crates/market_data/config/drake-market-data.json \
MARKET_DATA_ROOT=/data/market_data \
MARKET_DATA_SEGMENT_SPOOL=none \
cargo run -q -p algo-mm-market-data-recorder --bin drake_recorder
```

Build local catalog manifests:

```sh
PYTHONPATH=src python3 scripts/market_data/catalog.py build \
  --market-data-root /data/market_data \
  --catalog-root /data/market_data-catalog \
  --closed-only
```

On a deployed host, ingest finalized segment events immediately with:

```sh
sudo systemctl start algo-mm-spool-ingest.service
```

`algo-mm-spool-ingest.timer` runs this service independently of uploads, one minute
after each completed run. The installed script supplies the environment and locks
the spool. Use this service when the timer is enabled.

For standalone use, ingest finalized segment events into Postgres with the CLI
below. Do not run it concurrently with the ingestion service; the direct CLI does
not acquire the service script's spool lock.

```sh
PYTHONPATH=src python3 scripts/market_data/metadata_db.py ingest-spool \
  --market-data-root /data/market_data \
  --spool-root /data/algo-mm-segment-spool \
  --data-prefix market-data/v1 \
  --table-name market_data_segments
```

Upload pending segments from Postgres:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py upload-db \
  --remote hetzner:team-market-data \
  --data-prefix market-data/v1 \
  --table-name market_data_segments \
  --execute
```

Export uploaded rows for an explicit UTC date:

```sh
PYTHONPATH=src python3 scripts/market_data/metadata_db.py export-manifests \
  --market-data-root /data/market_data \
  --catalog-root /data/market_data-catalog \
  --date 2026-06-20 \
  --data-prefix market-data/v1 \
  --table-name market_data_segments

PYTHONPATH=src python3 scripts/market_data/sync.py upload-manifests \
  --catalog-root /data/market_data-catalog \
  --remote hetzner:team-market-data \
  --execute
```

Legacy manifest-driven upload:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py upload \
  --market-data-root /data/market_data \
  --catalog-root /data/market_data-catalog \
  --remote hetzner:team-market-data \
  --execute
```

Fetch one catalog partition:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py fetch-partition \
  --market-data-root /data/market_data \
  --catalog-root /data/market_data-catalog \
  --remote hetzner:team-market-data \
  --partition kuru/MONUSDC/default/2026-06-20 \
  --execute
```

Create an on-chain fixture window with replay warmup:

```sh
PYTHONPATH=src python3 scripts/market_data/fixture.py plan \
  --exchange kuru \
  --start 2026-06-20T00:00:00Z \
  --end 2026-06-20T00:15:00Z \
  --market-data-root tests/fixtures/market_data \
  --staging-root target/fixture-staging \
  --seed-checkpoint /path/to/seed.checkpoint.json \
  --skip-upload
```

Change `plan` to `run` to execute the fixture backfill.

## Market Stats

Compute hourly market stats:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --instrument KURU.MONUSDC \
  --date 2026-06-20 \
  --market-data-root /data/market_data \
  --output target/market-stats/kuru_monusdc_2026-06-20.csv \
  --format csv
```

Specialized volume-only and spread-only jobs use the same shape:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_volume.py --help
PYTHONPATH=src python3 scripts/market_data/hourly_spread.py --help
```

Upsert one hourly stats CSV into Postgres:

```sh
MARKET_STATS_DATABASE_URL="$DATABASE_URL" \
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats_db.py upsert \
  --csv target/market-stats/kuru_monusdc_2026-06-20.csv
```

## Deployment

Inspect deployment helpers:

```sh
PYTHONPATH=src python3 scripts/deployment/hosts.py --help
PYTHONPATH=src python3 scripts/deployment/services.py --help
```

Check that a runtime config and strategy assemble into a strategy process,
without connecting to a venue (`--validate-only` only parses the config):

```sh
cargo run -q -p algo-mm-runtime --bin algo_mm_bot -- \
  --config /path/to/runtime-config.json \
  --strategy /path/to/strategy.json \
  --dry-run
```

## Related Docs

- [Config Schema](config-schema.md)
- [SignalSampling](../core-workflow/signal-sampling.md)
- [Signal Viewer](../core-workflow/signal-viewer.md)
- [Build A Strategy](../core-workflow/build-a-strategy.md)
- [Market Stats](../core-workflow/market-stats.md)
- [Data Backfill](../operations/data-backfill.md)
