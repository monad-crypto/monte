# CLI Commands

A lookup of common repo commands, grouped by task. Run from the repo root
unless noted; each command's `--help` is the source of truth for less common
flags.

## Contents

- [Environment](#environment)
- [Fixture Checks](#fixture-checks)
- [Signal Sampling](#signal-sampling)
- [Strategy Simulation](#strategy-simulation)
- [Signal Viewer](#signal-viewer)
- [Feed Replay](#feed-replay)
- [Market Data Maintenance](#market-data-maintenance)
- [Market Stats](#market-stats)
- [Deployment](#deployment)

## Environment

| Variable | Used by | Meaning |
| --- | --- | --- |
| `PYTHONPATH=src` | Python scripts/tests | Makes the local `algo_trading` package importable without installing it. |
| `MARKET_DATA_ROOT` | replay, signal sampling, viewer, stats | Local root containing normalized historical market-data files. |
| `SIGNAL_SAMPLING_ROOT` | `SignalSamplingSpec(name=...)` | Root for named sampling runs when `output_path` is omitted. |
| `ALGO_MM_PROFILE=1` | profiling builds | Enables runtime profile output when the binary was built with the `profiling` feature. |
| `RUST_LOG` | Rust binaries using logging | Optional log filtering. |
| `ALGO_DEPLOY_DIR` | research/deployment helpers | Override deploy config discovery. |

Cargo is fine while developing. For repeated work, build release binaries once
and call `target/release/<binary>` directly:

```sh
cargo build --release -p algo-mm-signal-sampling --bin signal_sampling
cargo build --release -p algo-mm-runtime --bin strategy_simulation
```

## Fixture Checks

All simulation fixture tests:

```sh
PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation
```

All signal sampling tests (every `tests/test_*signal_sampling*.py`):

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'
```

One simulation test:

```sh
PYTHONPATH=src python3 -m unittest \
  tests.test_strategy_simulation.StrategySimulationTests.test_kuru_monusdc_20260628_simulation_matches_fixtures
```

One signal sampling test:

```sh
PYTHONPATH=src python3 -m unittest \
  tests.test_signal_sampling.SignalSamplingSpecTests.test_kuru_monusdc_bbo_csv_signal_sampling_uses_rust_engine
```

Regenerate a simulation fixture on purpose. This writes to the output paths in
the fixture's `simulation.json`; review the `actions.csv`, `responses.csv`,
`states.csv`, and summary JSON diffs. Single-case fixtures store stdout in
`result.json`; batch fixtures use `summary.json`.

```sh
cargo run -q -p algo-mm-runtime --bin strategy_simulation -- \
  --config tests/fixtures/simulations/kuru_monusdc_20260628/simulation.json \
  > tests/fixtures/simulations/kuru_monusdc_20260628/result.json
```

## Signal Sampling

Run from a JSON spec:

```sh
MARKET_DATA_ROOT=tests/fixtures/market_data \
cargo run -q -p algo-mm-signal-sampling --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/samples.csv
```

- Without `--spec`, the spec JSON is read from stdin.
- Without `--output-path`, the spec must contain `output_path` or a `name`
  resolvable under `SIGNAL_SAMPLING_ROOT`.

Build a trace JSON for Signal Viewer:

```sh
MARKET_DATA_ROOT=tests/fixtures/market_data \
cargo run -q -p algo-mm-signal-sampling --bin signal_sampling -- \
  --trace-json \
  --viewer-instrument KURU2.MONUSDC \
  --book-depth 50 \
  --spec /path/to/spec.json \
  --output-path target/signal-viewer-traces/trace.json
```

- Repeat `--viewer-instrument` to display more books.
- Override one book's depth with `--viewer-instrument-depth INSTRUMENT=DEPTH`.

With profiling (summary on stderr; CSV unchanged; see
[Profiling](../core-workflow/profiling.md)):

```sh
ALGO_MM_PROFILE=1 cargo run -q \
  -p algo-mm-signal-sampling \
  --features profiling \
  --bin signal_sampling -- \
  --spec /path/to/spec.json \
  --output-path target/samples/profiled.csv
```

## Strategy Simulation

Run one simulation config:

```sh
cargo run -q -p algo-mm-runtime --bin strategy_simulation -- \
  --config target/simulation/simulation.json
```

With profiling:

```sh
cargo run -q \
  -p algo-mm-runtime \
  --features profiling \
  --bin strategy_simulation -- \
  --config target/simulation/simulation.json \
  --profile
```

Outputs:

- `actions.csv`: strategy submit, cancel, modify, and IOC decisions.
- `responses.csv`: order acceptances, rejections, cancel responses,
  expirations, and fills.
- `states.csv`: strategy mode, PnL, drawdown, and fair-value validity
  snapshots.
- stdout JSON: single-case runs have top-level `pnl`, `closed_usd`, and
  `instr_stats`; batch runs have a top-level `strategies` map keyed by case
  name.

The Python `StrategySimulation` and `StrategySimulationBatch` helpers are
usually better for building configs; see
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
- `--actions-csv`, `--fills-csv`: override simulation CSV paths.
- `--print-config`: show inferred inputs without starting the server.

See [Signal Viewer](../core-workflow/signal-viewer.md).

## Feed Replay

Print feed-owned books after matching updates:

```sh
cargo run -q -p algo-mm-market-data --bin feed_replay -- \
  --instrument KURU2.MONUSDC \
  --date 2026-10-19 \
  --start-time 14:45:00 \
  --stop-time 14:46:00 \
  --type bbo \
  --market-data-root tests/fixtures/market_data
```

`--type` can be repeated or comma-separated: `trade`, `trades`, `bbo`,
`bbo_quantity`, `bbo_price`, `all`, and others. Omitted, it prints all matching
updates.

## Market Data Maintenance

See also [Data Backfill](../operations/data-backfill/README.md).

### Backfill and recorders

Plan a bounded Databento, Kuru, Perpl, or Drake backfill (change `plan` to
`run` to execute; add `--skip-upload` and `--skip-catalog` for local-only
work). Kuru is retired and nothing records it now; the example below is kept
because it reproduces the checked-in Kuru fixtures:

```sh
PYTHONPATH=src python3 scripts/market_data/backfill.py plan \
  --exchange kuru \
  --start 2026-06-20T00:00:00Z \
  --end 2026-06-20T01:00:00Z \
  --market-data-root /data/market_data \
  --staging-root /data/market_data-staging \
  --seed-checkpoint /data/market_data/kuru/checkpoints/seed.checkpoint.json
```

Databento backfill (timestamps only; no block, checkpoint, or RPC options):

```sh
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange databento \
  --start 2026-09-18T14:30:00Z \
  --end 2026-09-18T14:31:00Z \
  --market-data-root /data/market_data \
  --segment-seconds 900
```

Run the Drake recorder directly. `MARKET_DATA_ROOT`,
`MARKET_DATA_SEGMENT_SPOOL`, and `MARKET_DATA_RECORDED_INSTRUMENTS` are
required; a spool of `none` records without announcing segments, and the
recorded instruments file lists the market IDs to record:

```sh
echo '{"instruments": [{"market_id": 4}]}' > /tmp/drake-instruments.json
MARKET_DATA_ROOT=/data/market_data \
MARKET_DATA_SEGMENT_SPOOL=none \
MARKET_DATA_RECORDED_INSTRUMENTS=/tmp/drake-instruments.json \
cargo run -q -p algo-mm-market-data-recorder --bin drake_recorder
```

Create an on-chain fixture window with replay warmup (change `plan` to `run` to
execute):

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

### Segment index and catalog

Ingest finalized segment events now, on a deployed host:

```sh
sudo systemctl start algo-mm-spool-ingest.service
```

- `algo-mm-spool-ingest.timer` runs this service independently of uploads, one
  minute after each completed run.
- The installed script supplies the environment and locks the spool. Use the
  service whenever the timer is enabled.

Standalone ingest into Postgres. Do not run it concurrently with the ingestion
service: the direct CLI does not take the service script's spool lock.

```sh
PYTHONPATH=src python3 scripts/market_data/metadata_db.py ingest-spool \
  --market-data-root /data/market_data \
  --spool-root /data/algo-mm-segment-spool \
  --data-prefix market-data/v1 \
  --table-name market_data_segments
```

Build local catalog manifests:

```sh
PYTHONPATH=src python3 scripts/market_data/catalog.py build \
  --market-data-root /data/market_data \
  --catalog-root /data/market_data-catalog \
  --closed-only
```

### Upload and fetch

Upload pending segments listed in Postgres:

```sh
PYTHONPATH=src python3 scripts/market_data/sync.py upload-db \
  --remote hetzner:team-market-data \
  --data-prefix market-data/v1 \
  --table-name market_data_segments \
  --execute
```

Export uploaded rows for one UTC date as manifests, then upload them:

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

`--replace-date` first removes every manifest the catalog holds for the date,
so it lists exactly the exported partitions. Use it only on a catalog this
export alone writes, such as the hourly stats job's.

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

## Market Stats

Compute hourly market stats:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --instrument KURU2.MONUSDC \
  --date 2026-11-10 \
  --market-data-root /data/market_data \
  --output target/market-stats/kuru2_monusdc_2026-11-10.csv \
  --format csv
```

Volume-only and spread-only jobs take the same shape:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_volume.py --help
PYTHONPATH=src python3 scripts/market_data/hourly_spread.py --help
```

Upsert one hourly stats CSV into Postgres:

```sh
MARKET_STATS_DATABASE_URL="$DATABASE_URL" \
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats_db.py upsert \
  --csv target/market-stats/kuru2_monusdc_2026-11-10.csv
```

See [Market Stats](../operations/market-stats.md).

## Deployment

Deployment helpers:

```sh
PYTHONPATH=src python3 scripts/deployment/hosts.py --help
PYTHONPATH=src python3 scripts/deployment/services.py --help
```

Pull and rebuild the release binaries on a host, as the service user (see
[Pull and rebuild](../operations/deployment.md#pull-and-rebuild)):

```sh
sudo -u algo -H /srv/algo-mm/scripts/deployment/build-release.sh --pull
```

Check that a runtime config and strategy assemble into a strategy process
without connecting to a venue (`--validate-only` only parses the config):

```sh
cargo run -q -p algo-mm-runtime --bin algo_mm_bot -- \
  --config /path/to/runtime-config.json \
  --strategy /path/to/strategy.json \
  --dry-run
```

Onboard a KURU2 strategy's trading key for Kuru Relay (owner grant plus
EIP-7702 delegation, in one Relay request). The env file holds `RPC_URL`,
`KURU2_OWNER_PRIVATE_KEY`, and `STRATEGY_PRIVATE_KEY`; run it where the owner
key lives, not on the trading host. Without `--submit` it only checks and
prints the plan. See
[Kuru2 Live](../operations/live-venues/kuru2.md):

```sh
cargo run -q -p algo-mm-runtime --bin kuru2_onboard -- \
  --secrets-env /path/to/onboard.env --submit
```

## Related Docs

- [Config Schema](config-schema.md)
- [SignalSampling](../core-workflow/signal-sampling.md)
- [Signal Viewer](../core-workflow/signal-viewer.md)
- [Build A Strategy](../core-workflow/build-a-strategy.md)
- [Market Stats](../operations/market-stats.md)
- [Data Backfill](../operations/data-backfill/README.md)
