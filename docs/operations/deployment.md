# Deployment

This page covers provisioning, configuring, and updating production and research
hosts from a control host (your laptop or sandbox).

Related docs:
- [Host Roles](host-roles.md) — prod vs. research vs. control hosts, colos, and
  research routing.
- [Host Tuning](host-tuning.md) — CPU weights, CPU isolation / busy polling, and
  segment compaction.
- [Segment Pipeline & Troubleshooting](segment-pipeline.md) — spool ingestion,
  uploads, diagnostics, missing segments, and unresolved markets.
- [Users And Permissions](users-and-permissions.md) — accounts and file modes.
- [Live Deployment Design](../architecture/live-deployment-design.md) —
  underlying architecture.

## Contents

- [How Deployment Works](#how-deployment-works)
- [Set Up a Host](#set-up-a-host)
  - [Phase 1: Prepare your control repo and server](#phase-1-prepare-your-control-repo-and-server)
  - [Phase 2: Configure and run the installer](#phase-2-configure-and-run-the-installer)
  - [Phase 3: Finish setup on the server](#phase-3-finish-setup-on-the-server)
- [Research Host](#research-host)
- [Update a Host](#update-a-host)
  - [Pull and rebuild](#pull-and-rebuild)
  - [Build on another host](#build-on-another-host)
  - [Running commit](#running-commit)
- [Reference](#reference)
  - [Services config](#services-config)
  - [Recorded instruments](#recorded-instruments)
  - [What the helper installs](#what-the-helper-installs)
  - [LiveViewer](#liveviewer)
  - [What root installs](#what-root-installs)
  - [Automatic restarts](#automatic-restarts)

## How Deployment Works

Deployment is driven from your **control host** using two repositories: this
repo (`algo-trading`) for code and deployment scripts, and a separate private
**control repo** (`$ALGO_CONTROL_REPO`) that holds your host and service
configs.

```mermaid
flowchart LR
    subgraph Control["Control host (laptop / sandbox)"]
        Repo["algo-trading (scripts)"]
        Ctrl["$ALGO_CONTROL_REPO (configs)"]
    end
    subgraph Target["Target host (prod / research)"]
        Code["/srv/algo-mm (owned by algo)"]
        Units["/etc/algo-mm + systemd units"]
        Data["/data/market_data/{colo}"]
    end
    Repo -->|hosts.py / ship-release.py over SSH| Target
    Ctrl -->|committed configs| Repo
```

### Pieces at a glance

| Piece | Lives in | Purpose |
| --- | --- | --- |
| `deploy/colos.csv` | Control repo | Lists valid colo names (e.g. `fal`, `tok`) so typos never create rogue data trees. |
| `deploy/hosts/<alias>/production-host.json` | Control repo | **How to reach & bootstrap a host:** SSH settings, git repo/branch, `rclone.conf` path, and install flags. (`research-host.json` for a research host.) |
| `deploy/hosts/<alias>/production-services.json` | Control repo | **What runs on a host:** its `colo`, recorder units and their `instruments`, upload remote, and optional jobs/tuning. |
| `scripts/deployment/services.py` | `algo-trading` | Validates a services config and previews the systemd bundle locally (control host). |
| `scripts/deployment/hosts.py` | `algo-trading` | Provisions packages, Rust, `algo` user, NATS, checkout, build, and systemd units over SSH (control host). |
| `scripts/deployment/ship-release.py` | `algo-trading` | Builds release binaries on one host (usually a research host) and ships them to target hosts (control host). |
| `scripts/deployment/build-release.sh` | `algo-trading` | Pulls and builds release binaries in place on a host (target host, as `algo`). |

### Key rules

- **Dry-run by default:** `hosts.py` and `ship-release.py` only print their plan
  until you pass `--execute`.
- **Committed configs only:** `--execute` refuses uncommitted changes in
  `$ALGO_CONTROL_REPO`, so every deploy corresponds to a commit.
- **Never build as `root`:** the `algo` user owns `/srv/algo-mm` and builds all
  binaries; `root` only installs systemd units and OS-level config.
- **Rebuilds never auto-restart services:** pull and build safely while
  recorders and strategies run, then restart units explicitly. Live strategies
  and recorders are also excluded from `needrestart` so unattended OS upgrades
  do not kill them.

## Set Up a Host

Each step below notes whether it runs on your **control host** (inside your
`algo-trading` checkout, configured as in
[Control Hosts](host-roles.md#control-hosts)) or on the **target host** over
SSH.

### Phase 1: Prepare your control repo and server

1. **Create your control repo** *(control host)*. Copy
   [`control-repo-example/`](../../control-repo-example/README.md) into a new
   private repo beside this checkout and point `ALGO_CONTROL_REPO` at it:

   ```sh
   cp -R control-repo-example ~/git/algo-control
   git -C ~/git/algo-control init -b main
   export ALGO_CONTROL_REPO=~/git/algo-control
   ```

   Its `AGENTS.md` documents the rules for editing it. All `deploy/...` paths
   below live inside `$ALGO_CONTROL_REPO`.

2. **Provision the server** *(cloud provider)*. The helper targets Debian or
   Ubuntu. Size CPU, memory, and disk for the instruments you will record, and
   mount the data volume at `/data` so `/data/market_data` sits on the intended
   disk. Ensure you can SSH in as `root`, or as a `sudo` user (with `become` set
   in the host config).

3. **Register your colos** *(control host)*. A colo is a server location (data
   center or cloud region). Each colo keeps its own copy of recorded data, so
   pick one short lowercase name per location — ideally three letters (`fal`,
   `tok`), at most 16 alphanumeric characters — and add it to
   `deploy/colos.csv`:

   ```csv
   colo_abbrev,description
   fal,"Falkenstein, Germany (Hetzner fsn1)"
   tok,"Tokyo, Japan (AWS ap-northeast-1)"
   ```

   Both `services.py validate` and `hosts.py` refuse unlisted colos. See
   [Colos](../architecture/segment-index.md#colos).

### Phase 2: Configure and run the installer

All commands in this phase run on your **control host** from your `algo-trading`
checkout.

4. **Write the host config.** Create `deploy/hosts/<alias>/` (for example
   `fal0`), copy `deploy/hosts/fal0/production-host.json` from the example, and
   set:
   - `host`, `ssh_user`, `ssh_port`: how to reach the server.
   - `repo_url` and `branch`: what the host checks out. For a public repo, use
     the HTTPS URL and remove `git_ssh_command`. For a private repo, keep
     `git_ssh_command` (deploy key setup is covered in step 6).
   - `local_rclone_config_path`: path to your real `rclone.conf` relative to the
     host's folder (e.g. `../../rclone.conf`) if uploading to object storage;
     otherwise remove the key. `rclone.conf` is git-ignored in the control repo.
   - Leave `bootstrap`, `build_release`, and `enable_recorders` at `true` for a
     first install.

   The helper refuses configs that still contain example placeholders
   (documentation IPs, `your-org` URLs, or `.example` rclone paths).

5. **Write and validate the services config.** Copy
   `deploy/hosts/fal0/production-services.json` into your host's folder and set:
   - `colo`: a colo from `deploy/colos.csv`. The host writes to
     `/data/market_data/{colo}` and uploads under `{colo}/market-data/v1/`.
   - `recorders`: one entry per recorder unit listing the exact native venue IDs
     it records; see [Recorded instruments](#recorded-instruments). Record every
     instrument a strategy trades or reads in signals.
   - `rclone_remote`: your bucket as `REMOTE:BUCKET_OR_PATH` if uploading.
   - Optional jobs and tuning: `viewer_service` ([LiveViewer](#liveviewer)),
     `market_stats_job` ([Market Stats](market-stats.md#deployment)),
     `segment_compaction` ([Segment compaction](host-tuning.md#segment-compaction)),
     and `cpu_isolation` ([CPU isolation](host-tuning.md#cpu-isolation)).

   Every host has its own services config (keep shared settings like user,
   paths, and bucket in sync across hosts). Validate it before deploying:

   ```sh
   PYTHONPATH=src python3 scripts/deployment/services.py validate \
     --config "$ALGO_CONTROL_REPO/deploy/hosts/<host>/production-services.json" \
     --repo-root .
   ```

6. **Preview the plan, commit, and execute.** First run a dry-run to inspect the
   plan and see which control-repo files are uncommitted:

   ```sh
   PYTHONPATH=src python3 scripts/deployment/hosts.py \
     --host-config "$ALGO_CONTROL_REPO/deploy/hosts/<host>/production-host.json" \
     --services-config "$ALGO_CONTROL_REPO/deploy/hosts/<host>/production-services.json"
   ```

   Commit the configs in `$ALGO_CONTROL_REPO`, then re-run the same command with
   `--execute`. The helper installs build packages, Rust, and NATS; creates the
   `algo` user; clones and builds the repo as `algo`; generates and installs the
   systemd bundle; and enables timers and recorders (see
   [What the helper installs](#what-the-helper-installs)).

   - **Commit match check:** the helper stops before generating units if the
     host's checkout is not at your local checkout's `HEAD` (pass
     `--allow-commit-mismatch` to bypass).
   - **Private repositories:** require a deploy key at
     `~algo/.ssh/algo-trading-deploy` and `github.com` in
     `~algo/.ssh/known_hosts`. On a brand-new host, the first `--execute` run
     creates `~algo` and then fails at `git clone`; install the key by hand on
     the server and re-run `--execute`.
   - **Re-running is safe:** it installs `/etc/algo-mm/algo-mm.env` only if
     missing, never restarts a running NATS server, and never overwrites an
     edited NATS config.

### Phase 3: Finish setup on the server

SSH into the **target host** for the remaining steps.

7. **Fill in `/etc/algo-mm/algo-mm.env` and restart recorders.** The first run
   installs a template readable by the `algo` group and never overwrites it.
   Set:
   - `MARKET_DATA_SEGMENTS_DATABASE_URL`: Postgres segment index URL. Without
     it, spool ingestion skips every run and nothing appears on the Data
     Dashboard.
   - `RPC_URL` and `RPC_WEBSOCKET_URL` *(optional)*: your Monad RPC (on-chain
     recorders default to `https://rpc.monad.xyz` and `wss://rpc.monad.xyz`; set
     your own for higher rate limits).
   - `MARKET_STATS_DATABASE_URL` (if `market_stats_job.database_upload` is
     enabled) and `DATABENTO_API_KEY` (for Databento recorders).
   - Any venue API credentials required by your recorders.

   Restart the recorders so they pick up the env file:

   ```sh
   sudo systemctl restart 'algo-mm-recorder-*'
   ```

8. **Disable upload timers if you do not use object storage.** Upload and
   manifest timers are enabled by default and will fail without a configured
   `rclone_remote`:

   ```sh
   sudo systemctl disable --now algo-mm-catalog-upload.timer algo-mm-manifest-export.timer
   ```

9. **Verify recording and spool ingestion.** Each recorder logs its commit at
   startup and writes segments under `/data/market_data/{colo}`. Spool ingestion
   registers each finalized segment within a few minutes of its 15-minute window
   closing:

   ```sh
   systemctl list-units 'algo-mm-recorder-*'
   journalctl -u algo-mm-recorder-<name> -o cat --no-pager | grep git_commit= | tail -1
   journalctl -u algo-mm-spool-ingest.service -n 50 --no-pager
   ```

10. **Run strategies in shadow mode first**, on this host alongside NATS and the
    recorders; see [Running Live Strategies](live-strategies.md#shadow-mode).
    (Recording itself does not require NATS — recorders publish the live stream
    best-effort — but strategies and LiveViewer do.)

## Research Host

A research host runs historical signal sampling and simulations dispatched by
`RemoteHistoricalResearchClient`. It uses the same directory layout as a prod
host (`/srv/algo-mm` owned by `algo`, `target/release` binaries,
`/data/market_data`, `/etc/algo-mm/rclone.conf`) so research jobs need no
per-host path overrides.

On your **control host**:

1. Create `deploy/hosts/<alias>/research-host.json` from the example's
   `deploy/hosts/fal1/research-host.json` and set `host`, `repo_url`, and
   `local_rclone_config_path`.
2. Notice the example sets `"install_services": false`. That tells `hosts.py` to
   bootstrap packages, directories, `algo`, Rust, checkout, rclone config, and
   release build, and stop there — installing no NATS, env file, timers, or
   recorders, so the research host never uploads to the shared bucket.
3. Run `hosts.py` (passing any prod host's services config so the helper knows
   the shared user, group, and data paths):

   ```sh
   PYTHONPATH=src python3 scripts/deployment/hosts.py \
     --host-config "$ALGO_CONTROL_REPO/deploy/hosts/fal1/research-host.json" \
     --services-config "$ALGO_CONTROL_REPO/deploy/hosts/fal0/production-services.json"
   ```

   Commit the config and re-run with `--execute`. Rebuild later using
   [Pull and rebuild](#pull-and-rebuild).

- **Optional hourly market stats:** add `"market_stats_job": true` to the
  research host config to also install the services config, env file, and the
  hourly market stats unit/timer (and nothing else); see
  [Market Stats](market-stats.md#deployment).

## Update a Host

What you run — and where — depends on what changed:

| What changed | Command (and where to run it) | Restart needed? |
| --- | --- | --- |
| Code (single host) | `build-release.sh --pull` *(target host)* | Yes — restart each service manually |
| Code (multi-host, or avoid build CPU on prod) | `ship-release.py --execute` *(control host)* | Yes — restart each service manually |
| Recorder `instruments` list | Commit + `hosts.py --execute` *(control host)* | Only for recorders that do not hot-reload\* |
| Services config (new recorder, jobs, tuning) | Commit + `hosts.py --execute` *(control host)* | Helper restarts affected recorders; restart strategies manually |

\*Recorders that pick up `instruments` file changes automatically without a
restart: **Hyperliquid, Binance, Bybit, OKX, Coinbase, Kraken, and Lighter**.

### Pull and rebuild

*Run on the **target host** over SSH.*

The service user (`algo` in production) owns `/srv/algo-mm` and `target/`.
Anyone SSHed in — including `root` — must run pulls and builds as `algo`:

```sh
sudo -u algo -H /srv/algo-mm/scripts/deployment/build-release.sh --pull
```

- `--pull` fast-forwards the checkout before building; omit it to build the
  current checkout. Cargo replaces binaries under new inodes, so running
  services keep their old binaries until restarted.
- The script refuses to run as `root` (a root build leaves root-owned files
  under `target/release/.fingerprint` that break future `algo` builds).
- The `algo` user needs only its own home (`~/.cargo`, `~/.rustup`,
  `~/.ssh/algo-trading-deploy`, `~/.ssh/known_hosts`), so operators only need
  `sudo -u algo`, not full root.
- Re-running `hosts.py` bootstrap creates `~algo` if missing, installs Rust, and
  `chown -R`s the checkout back to `algo` (repairing any mixed ownership).

### Build on another host

*Run on your **control host**.*

A release build uses every core and several GB of RAM for minutes, adding
latency to co-located recorders and strategies. If you have a
[research host](#research-host) with a compatible OS/glibc, build there once and
ship the binaries to one or more target hosts:

```sh
PYTHONPATH=src python3 scripts/deployment/ship-release.py \
  --build-host-config "$ALGO_CONTROL_REPO/deploy/hosts/fal1/research-host.json" \
  --host-config "$ALGO_CONTROL_REPO/deploy/hosts/fal0/production-host.json" \
  --host-config "$ALGO_CONTROL_REPO/deploy/hosts/tok0/production-host.json" \
  --services-config "$ALGO_CONTROL_REPO/deploy/hosts/fal0/production-services.json"
```

Preview the plan, then add `--execute` (with committed configs in
`$ALGO_CONTROL_REPO`). Repeat `--host-config` for multiple targets. Any host's
services config works here since `ship-release.py` reads only the shared user
and repo path.

- The build host runs `build-release.sh --pull --stage`, refusing uncommitted
  changes or untracked files under `crates/`, and packages the binaries and
  commit hash. (Research jobs running on the build host slow down during the
  build.)
- The bundle transfers through your control host, so target hosts need no SSH
  access to each other.
- Each target checks every binary with `ldd`, fast-forwards its checkout to the
  bundle's commit (requiring that commit on the target's configured `branch` at
  `origin`), and renames the binaries into `target/release`. Any failed check or
  diverged checkout leaves the target unchanged.
- Nothing is restarted automatically; restart services when ready.
- Set `"build_release": false` in target host configs so `hosts.py` does not
  build on them either.

### Running commit

*Run on the **target host** over SSH.*

Recorders, `algo_mm_bot`, and LiveViewer stamp their git commit at build time
and log `<binary> git_commit=<12-char hash> exe=<path>` at startup (`-dirty` if
`crates/` or workspace manifests had uncommitted changes; `unknown` outside a
git checkout). `algo_mm_bot` also posts this line to the strategy log shown in
LiveViewer.

```sh
journalctl -u algo-mm-recorder-kuru2 -o cat --no-pager | grep git_commit= | tail -1
```

## Reference

### Services config

`scripts/deployment/services.py` validates `production-services.json` and
generates the systemd bundle installed by `hosts.py`. Preview a bundle locally
without touching any host:

```sh
PYTHONPATH=src python3 scripts/deployment/services.py generate \
  --config "$ALGO_CONTROL_REPO/deploy/hosts/<host>/production-services.json" \
  --output-dir "$(mktemp -d)"
```

A generated bundle can include:
- Recorder units (`algo-mm-recorder-<name>.service`) and their recorded
  instrument files
- Independent spool ingestion timer (runs one minute after each completed run)
- Catalog/upload timer and daily manifest export timer
- Optional hourly market stats timer ([Market Stats](market-stats.md#deployment))
- Optional LiveViewer service ([LiveViewer](#liveviewer))
- Optional segment compactor ([Segment compaction](host-tuning.md#segment-compaction))
- [CPU weight](host-tuning.md#cpu-weights) and
  [CPU isolation](host-tuning.md#cpu-isolation) drop-ins
- `/etc/algo-mm/algo-mm.env` template and install instructions

### Recorded instruments

To add or remove instruments on a host:

1. **Edit the host's services config in your control repo:**
   `$ALGO_CONTROL_REPO/deploy/hosts/<host>/production-services.json`
2. **Find the venue's entry under `"recorders"`** (for example `"kraken"` or
   `"binance-perp"`) and append the venue's **native ID** object to its
   `"instruments"` array. There is no `"all"` option, and canonical instrument
   IDs like `KRAKEN.BTCUSD` are rejected — each recorder resolves native IDs on
   the venue at startup and names them automatically (see
   [Market definitions](../architecture/market-definitions.md)):

   ```json
   {
     "recorders": [
       {
         "name": "kraken",
         "binary": "kraken_recorder",
         "instruments": [
           {"pair": "BTC/USD"},
           {"pair": "ETH/USD"},
           {"pair": "SOL/USD"}
         ]
       }
     ]
   }
   ```

3. **Validate, commit, and deploy** *(control host)*:

   ```sh
   PYTHONPATH=src python3 scripts/deployment/services.py validate \
     --config "$ALGO_CONTROL_REPO/deploy/hosts/<host>/production-services.json" \
     --repo-root .
   git -C "$ALGO_CONTROL_REPO" commit -am "Add SOL/USD to kraken recorder"
   PYTHONPATH=src python3 scripts/deployment/hosts.py \
     --host-config "$ALGO_CONTROL_REPO/deploy/hosts/<host>/production-host.json" \
     --services-config "$ALGO_CONTROL_REPO/deploy/hosts/<host>/production-services.json" \
     --execute
   ```

4. **Restart the recorder if needed** *(target host)*. The 7 venues marked
   *Hot-reloads* below pick up changes automatically without a restart. For
   other venues, restart the unit:

   ```sh
   sudo systemctl restart algo-mm-recorder-<name>
   ```

#### Exact entry shape by venue

Defined by `NATIVE_ID_RECORDERS` in
`src/algo_trading/deployment/recorded_instruments.py`:

| Venue(s) | Recorder binary | Entry to add to `"instruments"` | Notes |
| --- | --- | --- | --- |
| Hyperliquid | `hyperliquid_recorder` | `{"coin": "MON"}` or `{"coin": "xyz:ANT"}` | Hot-reloads |
| Binance | `binance_recorder` | `{"category": "spot" \| "perp", "symbol": "BTCUSDT"}` | Must match unit's `BINANCE_CATEGORY`; hot-reloads |
| Bybit | `bybit_recorder` | `{"category": "spot" \| "linear", "symbol": "BTCUSDT"}` | Must match unit's `BYBIT_CATEGORY`; hot-reloads |
| Gate | `gate_recorder` | `{"category": "spot" \| "perp", "symbol": "BTC_USDT"}` | Must match unit's `GATE_CATEGORY`; hot-reloads |
| OKX | `okx_recorder` | `{"inst_id": "BTC-USDT-SWAP"}` | Must match unit's `OKX_CATEGORY`; hot-reloads |
| Coinbase | `coinbase_recorder` | `{"product_id": "MON-USD"}` | Hot-reloads |
| Kraken | `kraken_recorder` | `{"pair": "BTC/USD"}` | Hot-reloads |
| Upbit | `upbit_recorder` | `{"market": "KRW-BTC"}` | Hot-reloads |
| Lighter | `lighter_recorder` | `{"market_index": 91}` | Hot-reloads |
| Databento | `databento_recorder` | `{"raw_symbol": "SPY"}` | Within `DATABENTO_DATASET` |
| HelloTrade | `hellotrade_recorder` | `{"native_id": "BTC"}` | Same name used in strategy venue config |
| Kuru, KURU2, Crystal | `kuru_recorder`, `kuru2_recorder`, `crystal_recorder` | `{"market_address": "0x...", "comment": "KURU2.MONUSDC"}` | `"comment"` is optional and ignored |
| Perpl | `perpl_recorder` | `{"market_id": 10, "comment": "PERPL.BTCP"}` | `"comment"` is optional and ignored |
| UNIV3 | `univ3_recorder` | `{"chain_id": 143, "pool_address": "0x...", "comment": "..."}` | `"comment"` is optional and ignored |
| UNIV4 | `univ4_recorder` | `{"chain_id": 143, "pool_id": "0x...", "currency0": "0x...", "currency1": "0x...", "fee": 500, "tick_spacing": 10, "hooks": "0x...", "comment": "..."}` | Pool ID plus hash key |

- **No checked-in market configs:** recorder entries reject `config_env` and
  `config_path`. For opaque addresses/IDs, add a `"comment"` field naming the
  market (see [On-chain venues](recorder-setup/onchain.md) and
  [Recorder Setup](recorder-setup/README.md#venues)).
- **How it reaches the recorder:** `services.py validate` checks entry shape,
  duplicates, and single-category matches (`BINANCE_CATEGORY`, `BYBIT_CATEGORY`,
  `OKX_CATEGORY`); whether an ID exists on the venue is checked by the recorder
  at startup. `generate` writes each unit's list to
  `/etc/algo-mm/recorded-instruments/<name>.json` and sets
  `MARKET_DATA_RECORDED_INSTRUMENTS` on that unit only (never in the shared env
  file).

### What the helper installs

| Piece | Needed for | Installed by `hosts.py` |
| --- | --- | --- |
| `/etc/algo-mm/algo-mm.env` | Everything | Template if missing; fill in values by hand |
| `algo-mm-recorder-<name>.service` | Recording | Yes, one per entry under `recorders` |
| `algo-mm-spool-ingest.timer` | Segment index and Data Dashboard coverage | Yes; skips runs until `MARKET_DATA_SEGMENTS_DATABASE_URL` is set |
| `nats-server` (`127.0.0.1:4222`) | Live stream for strategies and LiveViewer | Yes (Ubuntu `nats-server` package) |
| Strategy process (`algo_mm_bot`) | Live trading | No; see [Running Live Strategies](live-strategies.md) |
| `algo-mm-catalog-upload.timer`, `algo-mm-manifest-export.timer` | Object-storage backup and historical fetch | Always enabled; disable if not using `rclone_remote` |
| `algo-mm-hourly-market-stats.timer` | Hourly stats on Data Dashboard | When `market_stats_job.enabled` and host `market_stats_job` is unset/true |
| `algo-mm-live-viewer.service` | LiveViewer | When `viewer_service.enabled` |
| `/etc/needrestart/conf.d/algo-mm.conf` | Prevent OS upgrades from restarting `algo-mm-*` | Yes, where `needrestart` is installed |

- The minimum needed to record is the env file, recorders, and spool ingestion.
  The Data Dashboard reads locally finalized segments from Postgres without
  waiting for uploads.
- For NATS, the helper writes `/etc/nats-server.conf` (`127.0.0.1:4222`, 8 MB
  `max_payload`, monitoring on `127.0.0.1:8222`) only if the stock package
  config is untouched, plus a `GOMAXPROCS=2` drop-in if none exists. Re-runs
  never restart NATS or overwrite edited configs; see
  [NATS Server](nats-server.md).

### LiveViewer

Set `viewer_service.enabled: true` in `production-services.json` to generate
`algo-mm-live-viewer.service`.

- **Not read-only:** anyone reaching its HTTP port can send strategy controls
  (mode, drawdown limits, high-water mark reset). Keep it bound to loopback or
  behind an authenticating proxy.
- **Behind a proxy:** forward the browser's original `Host` header or list the
  proxy origin in `viewer_service.allowed_origins`; otherwise requests carrying
  an `Origin` header receive `403`.
- **Independent restarts:** restarting LiveViewer does not affect recorders or
  strategies:

  ```sh
  systemctl restart algo-mm-live-viewer
  curl -s http://127.0.0.1:8787/healthz
  ```

- **Memory cap:** the unit sets `MemoryMax=2G` so a runaway viewer is restarted
  by systemd without starving co-located recorders.
- **Config mapping:** `subjects`, `bind`, `book_depth`, and `allowed_origins`
  map to `LIVE_VIEWER_*` env vars, and `nats_url` maps to `NATS_URL`. Leave
  `strategy_subjects` unset unless overriding defaults (validation rejects a
  list that omits `strategy.*.log`). The binary refuses to start if legacy
  `MARKET_DATA_VIEWER_*` variables are set.

For flags and UI usage, see [LiveViewer](../core-workflow/live-viewer/README.md).

### What root installs

Because `algo` owns `/srv/algo-mm` and parses untrusted network data, `root`
never executes code from the checkout or installs from `algo`-writable paths
(`src/algo_trading/deployment/staging.py`):

- The services bundle is generated locally on the control host into a temporary
  `algo-mm-bundle-<random>` directory, after verifying the host checkout matches
  local `HEAD` (`--allow-commit-mismatch` skips this check).
- Files are uploaded into a fresh `0700` staging directory
  (`/tmp/algo-mm-deploy-<random>`) on the target host. Uploaded configs are
  deleted immediately after install whether or not the step succeeds.
- Before installing, `root` takes ownership (`chown -R root:root`), installs
  each unit, script, and recorded-instruments file by exact name (never by
  glob), and deletes the staging directory. Non-plain recorder unit names fail
  before anything runs.
- `ship-release.py` stages release bundles the same way and feeds them to `algo`
  over stdin.

Failed runs clean up both staging directories best-effort; only a hard kill or
dropped SSH connection can leave one behind.

### Automatic restarts

Ubuntu unattended upgrades run `needrestart`, which restarts services whose
binary or libraries changed. Because rebuilding replaces binaries in place,
without an exclusion the 06:00–07:00 UTC upgrade window would restart every
`algo-mm-*` service still running an older binary (returning strategies to
`Stopped` and splitting recorder segments mid-window).

`hosts.py` writes `/etc/needrestart/conf.d/algo-mm.conf`:

```perl
$nrconf{override_rc}->{qr(^algo-mm-)} = 0;
```

- `needrestart` then reports `algo-mm-*` units under "Service restarts being
  deferred" (inspect with `sudo needrestart -r l`).
- Restart services yourself when convenient: recorders at a 15-minute window
  boundary, strategies when an operator can re-enable their mode.
