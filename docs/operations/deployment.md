# Deployment

## Contents

- [Generate Services](#generate-services)
- [Validate Config](#validate-config)
- [Shadow Live](#shadow-live)
- [Generated Bundle](#generated-bundle)
  - [LiveViewer](#liveviewer)
  - [Segment ingestion and uploads](#segment-ingestion-and-uploads)
  - [Recorder diagnostics](#recorder-diagnostics)
  - [Missing segment files](#missing-segment-files)
  - [Unresolved markets](#unresolved-markets)
- [Host Deployment](#host-deployment)
  - [Running commit](#running-commit)
- [Architecture Reference](#architecture-reference)

## Generate Services

Production service scaffolding is generated from a JSON config. Copy
`deploy/production-services.json.example` to the git-ignored
`deploy/production-services.json` and edit it:

```sh
PYTHONPATH=src python3 scripts/deployment/services.py generate \
  --config deploy/production-services.json \
  --output-dir /tmp/algo-mm-production-services
```

## Validate Config

Validate before deploying:

```sh
PYTHONPATH=src python3 scripts/deployment/services.py validate \
  --config deploy/production-services.json \
  --repo-root .
```

## Shadow Live

Before enabling real execution, run strategy configs in shadow mode on the same
host as NATS and the feed publishers. See
[Running Live Strategies](live-strategies.md#shadow-mode).

## Generated Bundle

The generated bundle can include:

- recorders.
- independent spool ingestion timer (one minute after each completed run).
- catalog/upload timer.
- daily manifest export timer.
- hourly market stats timer.
- LiveViewer service.
- environment-file template.
- install instructions.

### LiveViewer

Set `viewer_service.enabled` to generate `algo-mm-live-viewer.service`.
The viewer only reads NATS and serves HTTP, so it can be restarted on its own
without affecting recording or a running strategy:

```sh
systemctl restart algo-mm-live-viewer
curl -s http://127.0.0.1:8787/healthz
```

The unit caps the viewer at `MemoryMax=2G`. It shares the host with the
recorders, so if it ever exceeds that, systemd kills and restarts the viewer
alone instead of the host running out of memory.

The unit was `algo-mm-market-data-viewer.service` before the rename. The host
install step stops and removes the old unit and starts the new one in its place.
The binary refuses to start while any old `MARKET_DATA_VIEWER_*` variable is
set. Rename those variables in hand-written env files to `LIVE_VIEWER_*`.

`subjects`, `bind`, `book_depth`, and `allowed_origins` map to the matching
`LIVE_VIEWER_*` variables, and `nats_url` to `NATS_URL`. Leave
`strategy_subjects` unset unless you mean to override the binary's defaults: the variable replaces them
outright, so a list that omits `strategy.*.log` silently disables the
per-strategy log. Validation rejects that case.

### Segment ingestion and uploads

`algo-mm-spool-ingest.timer` registers finalized files in PostgreSQL independently
of `algo-mm-catalog-upload.timer`. Upload backlogs therefore do not delay new
metadata. The ingestion script locks the spool to prevent overlapping ingestion
runs. Without a segment database URL, ingestion skips its run and the upload job
keeps the existing filesystem catalog workflow.

Install and enable the ingestion timer when updating an existing deployment.
The upload script no longer ingests spool entries. When upgrading, let any old
combined job finish its ingestion phase before starting the new timer. An upload
already in progress can continue while the new ingestion service runs.

Check the independent jobs on the host:

```sh
systemctl list-timers algo-mm-spool-ingest.timer algo-mm-catalog-upload.timer
systemctl status algo-mm-spool-ingest.service algo-mm-catalog-upload.service
journalctl -u algo-mm-spool-ingest.service -n 50 --no-pager
```

An inactive ingestion service between timer runs is normal. Check its last result
and the next timer run. To ingest immediately, use the installed service so its
environment and spool lock apply:

```sh
sudo systemctl start algo-mm-spool-ingest.service
```

The upload service may remain active while this command completes. Its current
batch does not include newly ingested rows; subsequent upload runs pick them up.
The daily object-store manifest export remains separate and normally exports only
yesterday. New PostgreSQL records do not immediately update those manifests.

### Recorder diagnostics

Recorders with diagnostic-spool support report skipped unconfigured-market events.
They continue recording for configured markets.
Other errors can still stop a recorder.
`MARKET_DATA_DIAGNOSTIC_SPOOL` selects the diagnostic spool.
Ingestion writes its summaries to `market_data_diagnostics` in Postgres:

```sql
SELECT exchange, kind, detail_key, event_count, first_block, last_block, observed_at
FROM market_data_diagnostics
WHERE kind = 'unconfigured_market'
ORDER BY observed_at DESC;
```

The spool exists so a database outage can never stall recording: events accumulate
as files and the ingest job drains them on its next run. Diagnostic ingestion
runs after segment ingestion in `algo-mm-spool-ingest.service` and cannot fail
it, since segments are already committed by then. An event that cannot be parsed
is left in the spool rather than dropped.

Rows are keyed by `(exchange, kind, detail_key, first_block, first_log_index)`,
so re-ingesting the same summary updates it instead of duplicating. A market
appearing here means its events were skipped and no data exists for it: add it
to the exchange's `*-market-data.json` and backfill the range it covers.

### Missing segment files

Spool ingestion moves entries whose segment file is missing into
`<segment_spool_root>/retry/`. The original event is preserved. A JSON report
under `retry/errors/` records the missing path, error, and last check time.
The job reports `missing_event_count` and `missing_events`, then continues with
valid entries. Database, permission, and other storage errors still fail the job.

Every ingest run retries both the main queue and the retry queue. Restore the
segment at its recorded path to retry it automatically. Only events successfully
imported into PostgreSQL are removed; their retry reports are removed as well.
Do not delete a retry event until its missing data has been investigated.

### Unresolved markets

Config-based imports require a symbol mapping in the repo's
`crates/market_data/config/*-market-data.json` files or explicitly supplied market
configs. This applies to Kuru, KURU2, Perpl, Drake, Hyperliquid, Coinbase, OKX,
Lighter, Databento, HelloTrade, and Crystal. The importer does not use raw
addresses, numeric IDs, or unmapped names as fallback symbols. Binance and Bybit use explicit symbols in
their paths and do not require this lookup.

Spool ingestion logs the unresolved market, config paths, and event path, leaves
the event queued, and continues with valid events. Restore the mapping to retry
on the next ingest run. Entries with an unrecognized segment path also stay
queued. Local catalog scans and manifest imports reject unresolved markets.

## Host Deployment

For host bootstrapping and installation, see the deployment host helpers in
`src/algo_trading/deployment/hosts.py`.

### Running commit

The recorders, `algo_mm_bot`, and LiveViewer are stamped at build
time with the commit they were built from. At startup each logs
`<binary> git_commit=<12-char hash> exe=<path>`, where `exe` is the executable
it was started from. The hash has a `-dirty` suffix when `crates/` or the
workspace manifests had uncommitted changes, and is `unknown` for a build
outside a git checkout. `algo_mm_bot` also posts the line to the strategy log,
so the viewer shows it. Rebuilding does not change what a running service
reports; only a restart does. To see which commit a service is running:

```sh
journalctl -u algo-mm-recorder-kuru -o cat --no-pager | grep git_commit= | tail -1
```

## Architecture Reference

For deeper production architecture, see
[Live Deployment Design](../architecture/live-deployment-design.md).
