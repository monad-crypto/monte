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

The generated bundle can include:

- recorders.
- an independent spool ingestion timer (one minute after each completed run).
- the catalog/upload timer.
- the daily manifest export timer.
- the hourly market stats timer; see
  [Market Stats](../core-workflow/market-stats.md#deployment).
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

- The viewer only reads NATS and serves HTTP, so it can be restarted on its
  own without affecting recording or a running strategy:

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

For flags and usage, see [LiveViewer](../core-workflow/live-viewer.md).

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
venue's `*-market-data.json` and backfill the range it covers.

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

- Config-based imports need a symbol mapping in
  `crates/market_data/config/*-market-data.json` or an explicitly supplied
  market config. This applies to Kuru, KURU2, Perpl, Drake, Hyperliquid,
  Coinbase, Kraken, OKX, Lighter, Databento, HelloTrade, and Crystal.
- The importer never falls back to raw addresses, numeric IDs, or unmapped
  names as symbols. Binance and Bybit put explicit symbols in their paths and
  need no lookup.
- Spool ingestion logs the unresolved market, config paths, and event path,
  leaves the event queued, and continues. Restore the mapping to retry on the
  next run. Entries with an unrecognized segment path also stay queued.
- Local catalog scans and manifest imports reject unresolved markets.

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
- `algo_mm_bot` also posts the line to the strategy log, so the viewer shows
  it.
- Rebuilding does not change what a running service reports; only a restart
  does.

```sh
journalctl -u algo-mm-recorder-kuru2 -o cat --no-pager | grep git_commit= | tail -1
```
