# Deployment

- **Two git-ignored configs drive a host:** `deploy/production-services.json`
  and `deploy/production-host.json`. `scripts/deployment/hosts.py` prints the
  plan, and `--execute` runs it.
- **The minimum to record is the env file, the recorders, and spool
  ingestion.** NATS is needed only for trading and LiveViewer.
- **Every recorder lists exactly what it records,** as the venue's native IDs;
  there is no "all". Changing a list takes a regenerate, plus a restart of
  that unit except on recorders that pick up the file's changes.
- **The upload and manifest-export timers are always enabled** and fail
  without a real `rclone_remote`. Disable them on a host without object
  storage.
- **Re-running the helper is safe:** it installs the env file only if
  missing, and never restarts a running NATS server or overwrites an edited
  NATS config.
- **A research host sets `install_services: false`:** the same checkout at
  `/srv/algo-mm` and the same release build, with no NATS, services config,
  timers, or units. See [Research Host](#research-host).
- **Every host's services config names its colo** (`fal` or `tok`). The
  host records into `/data/market_data/{colo}` and uploads under
  `{colo}/market-data/v1/`. See [Colos](../architecture/segment-index.md#colos)
  and [Moving a host into its colo](#moving-a-host-into-its-colo).
- **Only a restart changes the commit a service runs.** Each logs
  `git_commit=` at startup.

How the pieces fit together:
[Live Deployment Design](../architecture/live-deployment-design.md).
Accounts, file modes, and strategy units:
[Users And Permissions](users-and-permissions.md).

## Contents

- [Minimal Deployment](#minimal-deployment)
  - [Research Host](#research-host)
- [Generate Services](#generate-services)
  - [Recorded instruments](#recorded-instruments)
- [Shadow Live](#shadow-live)
- [Generated Bundle](#generated-bundle)
  - [LiveViewer](#liveviewer)
  - [CPU weights](#cpu-weights)
  - [Segment ingestion and uploads](#segment-ingestion-and-uploads)
  - [Segment compaction](#segment-compaction)
  - [Recorder diagnostics](#recorder-diagnostics)
  - [Missing segment files](#missing-segment-files)
  - [Unresolved markets](#unresolved-markets)
- [Moving a host into its colo](#moving-a-host-into-its-colo)
- [Host Deployment](#host-deployment)
  - [What root installs](#what-root-installs)
  - [Pull and rebuild](#pull-and-rebuild)
  - [Build on another host](#build-on-another-host)
  - [Running commit](#running-commit)

## Minimal Deployment

What a single prod host needs to record, fit, and trade. Everything is driven
by two git-ignored configs under `deploy/`:

- `production-services.json`, copied from `production-services.json.example`:
  the host's colo, paths, the recorders and the instruments each one records,
  and which optional jobs to generate. See [Generate Services](#generate-services).
- `production-host.json`, copied from `production-host.json.example`: how to
  reach the host (SSH target, repo URL, Rust toolchain).

`scripts/deployment/hosts.py` prints the plan for a host; `--execute` runs it.
It installs build packages, Rust, and NATS, checks out and builds the repo,
generates the services bundle on the machine running it, installs the env file
only if it does not exist yet, and enables the timers and recorder units. See
[What root installs](#what-root-installs) for how files reach the host:

```sh
PYTHONPATH=src python3 scripts/deployment/hosts.py \
  --host-config deploy/production-host.json \
  --services-config deploy/production-services.json
```

| Piece | Needed for | Installed by the helper |
| --- | --- | --- |
| `/etc/algo-mm/algo-mm.env` | Everything | A template, if missing; fill in its values |
| Recorders (`algo-mm-recorder-<name>.service`) | Recording | Yes, one per entry under `recorders` |
| `algo-mm-spool-ingest.timer` | Coverage in the segment index and on the Data Dashboard | Yes; set `MARKET_DATA_SEGMENTS_DATABASE_URL`, or each run skips |
| NATS server on `127.0.0.1:4222` | The live stream: strategy processes and LiveViewer | Yes, Ubuntu's `nats-server` package |
| Strategy process (`algo_mm_bot`) | Trading | No; see [Running Live Strategies](live-strategies.md) |
| `algo-mm-catalog-upload.timer`, `algo-mm-manifest-export.timer` | Object-storage copies and historical fetch | Always enabled; they fail without a real `rclone_remote` |
| `algo-mm-hourly-market-stats.timer` | Hourly statistics on the Data Dashboard | When `market_stats_job.enabled`, and the host config's `market_stats_job` is unset or true; see [Market Stats](market-stats.md#deployment) |
| `algo-mm-live-viewer.service` | LiveViewer | When `viewer_service.enabled` |

- The minimum to record is the env file, the recorders, and spool ingestion.
  The Data Dashboard shows locally finalized segments, so coverage does not
  wait for uploads.
- Recording does not need NATS: recorders publish the live stream best-effort,
  logging failed connects, and keep writing segments without it. Trading and
  LiveViewer do.
- The helper writes `/etc/nats-server.conf` (`127.0.0.1:4222`, an 8 MB
  `max_payload` instead of the 1 MB default, and a monitoring endpoint on
  `127.0.0.1:8222`) only while the file is still the package's stock config,
  and a `GOMAXPROCS=2` drop-in only where there is none. A re-run never
  restarts a running NATS server, and a config you have edited is left
  alone. Why each setting is there: [NATS Server](nats-server.md).
- Without object storage, research replays on this host. Disable the upload
  and manifest-export timers rather than leave them failing:
  `systemctl disable --now algo-mm-catalog-upload.timer algo-mm-manifest-export.timer`.

### Research Host

A host that only runs historical research jobs (signal sampling and
simulations sent by `RemoteHistoricalResearchClient`) uses the same layout as
a prod host, so jobs need no per-host paths: the checkout at `/srv/algo-mm`,
owned by `algo`, with binaries in `target/release`, market data under
`/data/market_data`, and the rclone config at `/etc/algo-mm/rclone.conf`.

Copy `deploy/research-host.json.example` to the git-ignored
`deploy/research-host.json` and set `host`, `repo_url`, and
`local_rclone_config_path` (your real `rclone.conf`, relative to `deploy/`).
The helper refuses a host config that still has an example's documentation
address, `your-org` repo URL, or `.example` rclone config. The example sets
`install_services: false`, so the plan bootstraps packages, directories, the
`algo` user and Rust, checks out the repo, installs the rclone config, and
builds, and stops there. It installs no NATS server, services config, env
file, timers, or recorder units, so the host never uploads to or exports from
the shared bucket. The helper still reads `--services-config` for the user,
group, and data paths.

```sh
PYTHONPATH=src python3 scripts/deployment/hosts.py \
  --host-config deploy/research-host.json \
  --services-config deploy/production-services.json
```

Rebuild it like a prod host, with `build-release.sh --pull` as `algo`.

- A research host can also run the hourly market stats job, fetching each day
  from object storage, with `"market_stats_job": true` in its host config.
  The helper then also installs the services config and that job's script,
  unit, timer, and env file, and nothing else. See
  [Market Stats](market-stats.md#deployment).

## Generate Services

Service scaffolding is generated from a JSON config. Copy
`deploy/production-services.json.example` to the git-ignored
`deploy/production-services.json`, edit it, then validate and generate:

```sh
PYTHONPATH=src python3 scripts/deployment/services.py validate \
  --config deploy/production-services.json \
  --repo-root .

PYTHONPATH=src python3 scripts/deployment/services.py generate \
  --config deploy/production-services.json \
  --output-dir "$(mktemp -d)"
```

### Recorded instruments

Each recorder entry lists the instruments that unit records under
`instruments`:

```json
{
  "name": "kraken",
  "binary": "kraken_recorder",
  "instruments": [{"pair": "BTC/USD"}, {"pair": "ETH/USD"}]
}
```

- `deploy/production-services.json` is git-ignored, so choosing different
  instruments never shows up as a repo diff.
- Every recorder lists the venue's native IDs, in the entry shape
  `NATIVE_ID_RECORDERS` in `src/algo_trading/deployment/recorded_instruments.py`
  gives its binary; an instrument ID is refused, as is a recorder with no
  shape there. The key is required and there is no "all": every unit lists
  exactly what it records. Each recorder resolves its markets on the venue
  and names them by the checked-in rule; see
  [Market definitions](../architecture/market-definitions.md).
- Kuru, KURU2, and Crystal list `{"market_address": "0x..."}`, and Perpl and
  Drake `{"market_id": 10}`; see
  [On-chain venues](recorder-setup/onchain.md).
  A new Drake market still needs a commit, since the chain does not name its
  asset. Since these IDs say nothing to a reader, give each entry a
  `"comment"` naming its market, as the example config does; recorders ignore
  it.
- Recorder entries take no `config_env` or `config_path`: no recorder reads a
  market config, and the generator refuses them. Hyperliquid, for example,
  lists coins; the recorder looks each one up on the venue and names it by
  the checked-in rule, so a new listing needs no commit:

  ```json
  {
    "name": "hyperliquid",
    "binary": "hyperliquid_recorder",
    "instruments": [{"coin": "MON"}, {"coin": "xyz:ANT"}]
  }
  ```

  `validate` checks only the shape of these entries; the recorder refuses to
  start on a coin the venue does not list. See
  [Hyperliquid](recorder-setup/hyperliquid.md).
- Binance, Bybit, and OKX list their own IDs the same way: Binance
  `{"category": "spot" | "perp", "symbol": "BTCUSDT"}`, Bybit
  `{"category": "spot" | "linear", "symbol": "BTCUSDT"}`, and OKX
  `{"inst_id": "BTC-USDT-SWAP"}`. See
  [Recorder Setup](recorder-setup/binance.md).
- Coinbase, Kraken, Lighter, Databento, and HelloTrade do the same with their
  own native IDs: `{"product_id": "MON-USD"}`, `{"pair": "BTC/USD"}`,
  `{"market_index": 91}`, `{"raw_symbol": "SPY"}` (Databento, within
  `DATABENTO_DATASET`), and `{"native_id": "BTC"}` (HelloTrade, the name its
  strategy venue block uses). See each
  venue's section in
  [Recorder Setup](recorder-setup/README.md#venues).
- A one-category unit (`BINANCE_CATEGORY`, `BYBIT_CATEGORY`, `OKX_CATEGORY`)
  lists only instruments of its category; `validate` rejects an entry of the
  other one, and so does the recorder.
- `validate` rejects malformed and duplicate entries; whether an ID exists
  is the recorder's check at startup. `generate` writes each
  list to `etc/recorded-instruments/<name>.json` in the bundle, installed to
  `recorded_instruments_dir` (default `/etc/algo-mm/recorded-instruments`),
  and the unit sets `MARKET_DATA_RECORDED_INSTRUMENTS` to that file's path.
  The recorder checks the list again at startup. The variable is never written to the
  shared environment file, which would override every unit's.
- Changing the list takes a regenerate and, except for the recorders that
  pick up their file's changes (Hyperliquid, Binance, Bybit, OKX, Coinbase,
  Kraken, Lighter, and Drake), a restart of that unit.

The generated bundle can include:

- recorders.
- an independent spool ingestion timer (one minute after each completed run).
- the catalog/upload timer.
- the daily manifest export timer.
- the hourly market stats timer; see
  [Market Stats](market-stats.md#deployment).
- the LiveViewer service.
- an environment-file template.
- install instructions.

## Shadow Live

Before enabling real execution, run strategy configs in shadow mode on the
same host as NATS and the recorders. See
[Running Live Strategies](live-strategies.md#shadow-mode).

## Generated Bundle

### LiveViewer

Set `viewer_service.enabled` to generate `algo-mm-live-viewer.service`.

- The viewer is not read-only. Anyone who can reach its HTTP port can send
  strategy controls (mode, drawdown limits, high-water mark reset) to the
  running strategy processes, so keep it on loopback or behind an authenticating proxy.
- Behind a proxy, forward the browser's original `Host` header or list the
  proxy's origin in `viewer_service.allowed_origins`; otherwise the viewer
  answers 403 to requests that carry an `Origin`, including strategy
  controls.
- It can be restarted on its own without affecting recording or a running
  strategy:

  ```sh
  systemctl restart algo-mm-live-viewer
  curl -s http://127.0.0.1:8787/healthz
  ```

- The unit caps the viewer at `MemoryMax=2G`. It shares the host with the
  recorders, so if it exceeds that, systemd kills and restarts the viewer
  alone instead of the host running out of memory.
- Config keys `subjects`, `bind`, `book_depth`, and `allowed_origins` map to
  the matching `LIVE_VIEWER_*` variables, and `nats_url` to `NATS_URL`.
- Leave `strategy_subjects` unset unless you mean to override the binary's
  defaults. It replaces them outright, so a list that omits `strategy.*.log`
  silently disables the per-strategy log; validation rejects that case.
- Rename: the unit was `algo-mm-market-data-viewer.service`. The host install
  step stops and removes the old unit and starts the new one. The binary
  refuses to start while any old `MARKET_DATA_VIEWER_*` variable is set;
  rename those in hand-written env files to `LIVE_VIEWER_*`.

For flags and usage, see [LiveViewer](../core-workflow/live-viewer/README.md).

### CPU weights

Strategies share the host with the recorders. When something wants every core
at once, such as every recorder closing its 15-minute segment together, or a
release build, whatever waits for a core delays the market data a strategy
acts on: tens of milliseconds at segment boundaries, and more during a build.
`CPUWeight` decides who runs first then, and costs nothing while CPUs are
free. There are two tiers: the market-data path, then everything else.

| Who | `CPUWeight` | Set by |
|---|---|---|
| Strategies (`algo-mm-strategy-*`) | 1000 | drop-in `algo-mm-strategy-.service.d/cpu-weight.conf` |
| `nats-server` | 1000 | drop-in `nats-server.service.d/cpu-weight.conf` |
| Recorders | 1000 | the recorder units |
| Segment compactor, viewer, spool ingestion, uploads, manifests, market stats | 20 | their units |
| `user.slice` (SSH sessions, so builds) | 20 | drop-in `user.slice.d/cpu-weight.conf` |

- **Recorders, NATS, and strategies are equal** because data reaches a
  strategy from a recorder through NATS: a strategy ahead of the recorder it
  reads would only wait for its data sooner.
- **Recorders' compression stays out of the way without a lower weight.**
  Inside each recorder, its compression threads run at nice 10, below the
  thread that reads and publishes. With
  [segment compaction](#segment-compaction) on, recorders write at a fast
  level and the archive level is the compactor's, at weight 20. Without it,
  recorders compressing at a high level when every segment closes compete
  with strategies on equal terms for those seconds.
- **`user.slice` needs its own weight.** Weights compare siblings only, and an
  SSH session's processes are in `user.slice`, beside `system.slice`: without
  it a build gets half the host whatever the units are weighted.
- **Strategy units are written by hand**, so theirs comes from a prefix
  drop-in, which applies to every unit whose name starts `algo-mm-strategy-`
  (systemd 246 or later).
- The host install step writes the drop-ins with the units and reloads
  systemd. Check a running unit's weight in its cgroup:

  ```sh
  cat /sys/fs/cgroup/system.slice/algo-mm-strategy-<id>.service/cpu.weight
  cat /sys/fs/cgroup/user.slice/cpu.weight
  ```

### Segment ingestion and uploads

- `algo-mm-spool-ingest.timer` registers finalized segments in the segment
  index (PostgreSQL) independently of `algo-mm-catalog-upload.timer`, so
  upload backlogs do not delay new metadata.
- The ingestion script locks the spool to prevent overlapping runs.
- Without a segment database URL, ingestion skips its run and the upload job
  keeps the existing filesystem catalog workflow.
- Upgrading an existing deployment: the upload script no longer ingests spool
  entries, so install and enable the ingestion timer. Let any old combined job
  finish its ingestion phase before starting the new timer; an upload already
  in progress can continue while the new ingestion service runs.

Check the jobs on the host:

```sh
systemctl list-timers algo-mm-spool-ingest.timer algo-mm-catalog-upload.timer
systemctl status algo-mm-spool-ingest.service algo-mm-catalog-upload.service
journalctl -u algo-mm-spool-ingest.service -n 50 --no-pager
```

An inactive ingestion service between timer runs is normal; check its last
result and next run. To ingest immediately, start the installed service so
its environment and spool lock apply:

```sh
sudo systemctl start algo-mm-spool-ingest.service
```

- The upload service may stay active meanwhile. Its current batch does not
  include newly ingested rows; later upload runs pick them up.
- The daily object-store manifest export is separate and normally exports
  only yesterday, so new PostgreSQL rows do not immediately update manifests.

### Segment compaction

Recorders compressing at a high zstd level all do it at once, when every
segment closes on the same boundary, and that burst competes with the live
stream for CPU. Compaction moves the archive level out of the recorders:

```json
"segment_compaction": {"enabled": true}
```

- **Recorders write at `recording_zstd_level`** (default 3) and announce
  finalized segments to `spool_root` (default `/data/algo-mm-compaction-spool`).
  The generator sets both on every recorder unit, so a recorder's `extra_env`
  may not set `AVRO_ZSTD_LEVEL` or `MARKET_DATA_SEGMENT_SPOOL`.
- **`algo-mm-segment-compactor.service`** recompresses each segment to
  `archive_zstd_level` (default 9), `workers` at a time (default 2), then
  forwards its event, unchanged, to `segment_spool_root` for ingestion. It
  runs at `Nice=19`, `CPUWeight=20`, and idle I/O priority.
- **Rows are untouched:** each Avro block is decompressed and compressed
  again, and the header keeps its schema and metadata, plus
  `archive_zstd_level`. A segment already at that level is forwarded
  without being rewritten.
- **A segment that will not read** stays in the compaction spool and is
  retried every pass, with an error in the journal; the rest go on.
- **Level 9 keeps up with room to spare; 19 is tighter.** On the busiest
  15-minute window measured (118 segments, 402 MB at level 3), two workers
  took 57 seconds and 99 CPU seconds to reach level 9 (370 MB), and 405
  seconds and 702 CPU seconds to reach 19 (325 MB). Ingestion and upload
  wait for it, so a window's segments are registered that much later.
- **The install step starts the compactor before it restarts recorders**
  into its spool.
- **Turning it off** points recorders back at the segment spool. Let the
  compactor empty its spool first (`ls /data/algo-mm-compaction-spool`), or
  forward what is left by hand: events there are never ingested.

Check it on the host:

```sh
systemctl status algo-mm-segment-compactor.service
journalctl -u algo-mm-segment-compactor.service -n 50 --no-pager
ls /data/algo-mm-compaction-spool | wc -l
```

### Recorder diagnostics

Recorders with diagnostic-spool support report skipped unconfigured-market
events and keep recording configured markets. Other errors can still stop a
recorder.

- `MARKET_DATA_DIAGNOSTIC_SPOOL` selects the diagnostic spool.
- The spool exists so a database outage never stalls recording: events
  accumulate as files and the ingest job drains them on its next run.
- Diagnostic ingestion runs after segment ingestion in
  `algo-mm-spool-ingest.service` and cannot fail it, since segments are
  already committed by then. An unparseable event stays in the spool.
- Summaries go to `market_data_diagnostics`, keyed by
  `(exchange, kind, detail_key, first_block, first_log_index)`, so
  re-ingesting a summary updates it instead of duplicating it.

```sql
SELECT exchange, kind, detail_key, event_count, first_block, last_block, observed_at
FROM market_data_diagnostics
WHERE kind = 'unconfigured_market'
ORDER BY observed_at DESC;
```

A market listed here had its events skipped and has no data: add it to the
recorder's `instruments` and backfill the range it covers.

### Missing segment files

- Spool ingestion moves an entry whose segment file is missing into
  `<segment_spool_root>/retry/`, preserving the original event. A JSON report
  under `retry/errors/` records the missing path, error, and last check time.
- The job reports `missing_event_count` and `missing_events`, then continues
  with valid entries. Database, permission, and other storage errors still
  fail the job.
- Every ingest run retries both the main queue and the retry queue. Restore
  the segment at its recorded path to retry it automatically.
- Only events imported into PostgreSQL are removed, along with their retry
  reports. Do not delete a retry event until its missing data has been
  investigated.

### Unresolved markets

- A segment's market comes from the `market_definition` its header carries,
  else from its market directory's sidecar (`legacy-market.json`), written
  for segments recorded before their venue wrote definitions; see
  [Older segments: sidecars](../architecture/market-definitions.md#older-segments-sidecars).
  No checked-in config is read.
- The importer never falls back to raw addresses, numeric IDs, or directory
  names as symbols, for any venue.
- Spool ingestion logs the unresolved market directory and event path,
  leaves the event queued, and continues. Write the market directory's
  sidecar to retry on the next run. Entries with an unrecognized segment path
  also stay queued.
- The daily catalog build (`catalog.py build`) logs each unresolved market
  directory once and skips its segments. Local scans (`upsert-local`) and
  manifest imports reject unresolved markets.

## Moving a host into its colo

Before colos, a host kept its data directly under `/data/market_data` and
`/data/algo-mm-catalog`, and uploaded to `market-data/v1/` and `catalog/v1/`
at the bucket root. `scripts/market_data/colo_migration.py` moves it into its
colo's trees. Every step is a dry run until given `--apply`; read its output
first. Commands run as `algo` from `/srv/algo-mm` with `PYTHONPATH=src`, the
env file loaded (`MARKET_DATA_SEGMENTS_DATABASE_URL`, `RCLONE_CONFIG`).

Ahead of the cutover, with everything still running on the old code:

1. `colo_migration.py add-column --apply`: the index gains `colo`,
   defaulting to `fal`, so the old code keeps inserting rows.
2. `colo_migration.py copy-objects --remote hetzner:algo-trading --colo fal --apply`:
   the bulk server-side copy. Try it on one small venue first by hand
   (`rclone copy hetzner:algo-trading/market-data/v1/crystal hetzner:algo-trading/fal/market-data/v1/crystal`)
   to confirm the copy stays server side.

The cutover, which stops recording for a few minutes:

1. Stop the recorders and the segment compactor. Let spool ingestion run
   once more so every event is registered, then stop the timers:
   `algo-mm-spool-ingest`, `algo-mm-catalog-upload`,
   `algo-mm-manifest-export`, and the stats job.
2. Run `copy-objects` again for the objects uploaded since the bulk copy.
3. `colo_migration.py rewrite-index --colo fal --apply`.
4. `colo_migration.py move-local --colo fal --root /data/market_data --spool /data/algo-mm-segment-spool --spool /data/algo-mm-compaction-spool --apply`,
   then the same with `--root /data/algo-mm-catalog`.
5. In `/etc/algo-mm/algo-mm.env`, set `MARKET_DATA_ROOT=/data/market_data/fal`
   and `ALGO_MM_CATALOG_ROOT=/data/algo-mm-catalog/fal`. Units load that
   file with `EnvironmentFile=`, which overrides their own roots, and the
   helper never rewrites it; install refuses until it matches.
6. Add `"colo": "fal"` to `production-services.json`, remove
   `data_prefix` and `catalog_prefix`, regenerate and install, and start
   everything again. Live-only venues show a gap for the stopped minutes;
   on-chain recorders re-fetch it.

After every host runs the new code: `colo_migration.py drop-default --apply`,
then, once the Data Dashboard and a research fetch read from `fal/`,
`colo_migration.py delete-old-objects --remote hetzner:algo-trading --colo fal --apply`.

A host recording a new colo (Tokyo) starts with `"colo": "tok"`; move its
existing local tree with `move-local --colo tok` before starting it, then
register what it already recorded with `metadata_db.py upsert-local --colo tok`.

## Host Deployment

For host bootstrapping and installation, see the deployment host helpers in
`src/algo_trading/deployment/hosts.py`.

### What root installs

The service user owns the checkout and its processes parse network data, so
root never runs code from the checkout or installs from a path the service
user can write. The helper (`src/algo_trading/deployment/staging.py`):

- Generates the services bundle on the machine running the plan, with that
  checkout's `scripts/deployment/services.py` and the same services config it
  uploads, into `algo-mm-bundle-<random>` under its temporary directory. The
  units it writes must match the binaries the host builds, so right after the
  checkout the plan stops unless the host checkout is at this checkout's
  `HEAD`. `--allow-commit-mismatch` skips that check.
- Creates a staging directory on the host with `mkdir -m 0700` under a random
  name, `/tmp/algo-mm-deploy-<random>`, and uploads the services config, the
  rclone config, and the bundle into it. Each config is removed as soon as it
  is installed, whether or not the install succeeds.
- Before installing the bundle, root takes the directory (`chown -R
  root:root`), installs each unit, script, and recorded instruments file by
  its exact name, never by glob, and then removes the directory. A recorder
  name that is not a plain unit name stops the plan before anything runs.
- `ship-release.py` uploads its release bundle the same way, and the service
  user reads it on stdin, since it cannot open the directory.

A run that fails partway still removes both staging directories, best
effort, after the step that failed. Only a run that is killed outright, or
loses its SSH connection, can leave one behind.

### Pull and rebuild

The service user (`user` in the services config, `algo` in production) owns
the checkout and its `target/`, and does every pull and build. Whoever SSHes
in, root included, runs them through `sudo -u algo -H`:

```sh
sudo -u algo -H /srv/algo-mm/scripts/deployment/build-release.sh --pull
```

- `--pull` fast-forwards the checkout first; without it the script only
  builds. Services run straight from `target/release`, and the build replaces
  each binary under a new inode, so a running service keeps its old binary
  until it is restarted.
- The script refuses to run as root. A pull or build as root leaves files the
  service user cannot replace, such as fingerprint directories under
  `target/release/.fingerprint`, and every later build as that user fails on
  them.
- The service user needs only its own home: the Rust toolchain in
  `~/.cargo` and `~/.rustup`, and the deploy key in
  `~/.ssh/algo-trading-deploy` (the `git_ssh_command` in the host config
  resolves `~` there), with `github.com` in `~/.ssh/known_hosts`. So an
  operator account needs no root to rebuild, only `sudo -u algo`.
- The helper's bootstrap creates that home if it is missing, installs the
  toolchain there, and hands the checkout back to the service user with
  `chown -R`. That also repairs a checkout an earlier root build left mixed.
  The deploy key and `known_hosts` entry are installed by hand.

### Build on another host

A release build takes every core and several GB of memory for minutes, and
the recorders and strategies on the host feel that as latency. Where there is
another host with the same layout, usually a [research host](#research-host),
build there and install the binaries without building on the hosts that run
services. With a single host, keep rebuilding in place as above.

```sh
PYTHONPATH=src python3 scripts/deployment/ship-release.py \
  --build-host-config deploy/research-host.json \
  --host-config deploy/production-host.json \
  --services-config deploy/production-services.json
```

It prints the plan; add `--execute` to run it. Repeat `--host-config` to
install on several hosts from one build.

- The build host runs `build-release.sh --pull --stage`, which builds as
  usual, then copies the binaries it built and their commit into a bundle.
  It refuses a checkout with uncommitted changes, including untracked files
  under `crates/`, which cargo can build. Research jobs running there
  meanwhile slow down.
- The bundle goes through the machine running the plan, so the hosts need no
  SSH access to each other.
- Each target host checks with `ldd` that every binary links against its
  libraries, since a binary built against a newer glibc fails only when its
  service next starts. Then it fast-forwards its checkout to the bundle's
  commit, so scripts and configs match the binaries, and renames each binary
  into `target/release`. The commit must already be on the target's
  configured `branch` at origin, and its checkout on that branch, so a build
  host left on another branch cannot move it. A check that fails, or a
  checkout ahead of or diverged from that commit, leaves the host unchanged.
- Nothing is restarted. As after a rebuild in place, a running service keeps
  its old binary until it restarts, and then logs the bundle's commit.
- Set `"build_release": false` in a target's host config so the deployment
  helper does not build there either. A later in-place build on that host
  still works; cargo rebuilds what it has no record of building.

### Running commit

The recorders, `algo_mm_bot`, and LiveViewer are stamped at build time with
their commit. At startup each logs
`<binary> git_commit=<12-char hash> exe=<path>`, where `exe` is the
executable it started from.

- The hash has a `-dirty` suffix when `crates/` or the workspace manifests
  had uncommitted changes, and is `unknown` outside a git checkout.
- `algo_mm_bot` also posts the line to the strategy log, so the viewer shows
  it.
- Rebuilding does not change what a running service reports; only a restart
  does.

```sh
journalctl -u algo-mm-recorder-kuru2 -o cat --no-pager | grep git_commit= | tail -1
```
