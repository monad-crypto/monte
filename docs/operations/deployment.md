# Deployment

How to generate, install, and operate the production services (recorders,
spool ingestion, upload, stats, LiveViewer). For how the pieces fit together,
see [Live Deployment Design](../architecture/live-deployment-design.md).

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
  --output-dir /tmp/algo-mm-production-services
```

The bundle can include recorders, the spool ingestion, catalog/upload, daily
manifest export, and hourly
[market stats](../core-workflow/market-stats.md#deployment) timers, the
LiveViewer service, an environment-file template, and install instructions.

## Shadow Live

Before enabling real execution, run strategy configs in shadow mode on the
same host as NATS and the recorders. See
[Running Live Strategies](live-strategies.md#shadow-mode).

## Generated Bundle

### LiveViewer

Set `viewer_service.enabled` to generate `algo-mm-live-viewer.service`.

- The viewer can be restarted on its own without affecting recording or a
  running strategy:

  ```sh
  systemctl restart algo-mm-live-viewer
  curl -s http://127.0.0.1:8787/healthz
  ```

- The unit caps the viewer at `MemoryMax=2G` so that, on a host shared with
  recorders, systemd restarts the viewer alone rather than the host running
  out of memory.
- Config keys `subjects`, `bind`, `book_depth`, and `allowed_origins` map to
  the matching `LIVE_VIEWER_*` variables, and `nats_url` to `NATS_URL`.
- Leave `strategy_subjects` unset unless you mean to override the binary's
  defaults; it replaces them outright, and validation rejects a list that
  omits `strategy.*.log`.
- The binary refuses to start while any `MARKET_DATA_VIEWER_*` variable is
  set; rename those to `LIVE_VIEWER_*`.

For flags and usage, see [LiveViewer](../core-workflow/live-viewer.md).

### Segment ingestion and uploads

- `algo-mm-spool-ingest.timer` registers finalized segments in the segment
  index (PostgreSQL) independently of `algo-mm-catalog-upload.timer`, so
  upload backlogs do not delay new metadata. It locks the spool against
  overlapping runs.
- Without a segment database URL, ingestion skips its run and the upload job
  uses the filesystem catalog.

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

A running upload batch does not include newly ingested rows; later runs pick
them up. The daily manifest export covers only yesterday, so new rows do not
immediately update manifests.

### Recorder diagnostics

Recorders with diagnostic-spool support (`MARKET_DATA_DIAGNOSTIC_SPOOL`)
report skipped unconfigured-market events as files and keep recording
configured markets.

- `algo-mm-spool-ingest.service` ingests them after segments, without
  failing the run, into `market_data_diagnostics` (upserted, not
  duplicated). An unparseable event stays in the spool.

```sql
SELECT exchange, kind, detail_key, event_count, first_block, last_block, observed_at
FROM market_data_diagnostics
WHERE kind = 'unconfigured_market'
ORDER BY observed_at DESC;
```

A market listed here had its events skipped and has no data: add it to the
venue's `*-market-data.json` and backfill the range it covers.

### Missing segment files

- Spool ingestion moves an entry whose segment file is missing into
  `<segment_spool_root>/retry/`, with a JSON report under `retry/errors/`,
  reports `missing_event_count` and `missing_events`, and continues. Database,
  permission, and other storage errors still fail the job.
- Every run retries the retry queue; restore the segment at its recorded path
  to retry it. Do not delete a retry event until its missing data has been
  investigated.

### Unresolved markets

- Imports need a symbol mapping in
  `crates/market_data/config/*-market-data.json` or an explicit market
  config, except for Binance and Bybit, whose paths carry the symbol. The
  importer never falls back to raw addresses or IDs as symbols.
- Spool ingestion logs an unresolved market (or unrecognized path), leaves
  the event queued, and continues; restore the mapping to retry on the next
  run. Local catalog scans and manifest imports reject unresolved markets.

## Host Deployment

For host bootstrapping and installation, see the deployment host helpers in
`src/algo_trading/deployment/hosts.py`.

### Running commit

The recorders, `algo_mm_bot`, and LiveViewer are stamped at build time with
their commit. At startup each logs
`<binary> git_commit=<12-char hash> exe=<path>`, where `exe` is the
executable it started from.

- The hash has a `-dirty` suffix when `crates/` or the workspace manifests
  had uncommitted changes, and is `unknown` outside a git checkout.
- `algo_mm_bot` also posts the line to the strategy log.
- Only a restart, not a rebuild, changes what a running service reports.

```sh
journalctl -u algo-mm-recorder-kuru -o cat --no-pager | grep git_commit= | tail -1
```
