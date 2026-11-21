# Segment Index

- **The segment index (`market_data_segments` in Postgres) tracks every
  segment** from finalization through upload and manifest export.
- **Recording never touches the database.** A recorder only writes a spool
  event, so a database outage cannot stop recording.
- **Ingestion and upload run on separate timers,** so an upload backlog does
  not keep new local coverage out of the index.
- **A local row does not prove an object-store copy exists.** Remote consumers
  must use `uploaded` or `verified` rows.
- **The daily manifest export covers yesterday in UTC;** a repaired older date
  needs an explicit export.
- **Reconciliation is manual.** A replaced segment file must be fixed across
  the index and object storage by hand, and nothing alerts on drift yet.

Operation and repair: [Deployment](../operations/deployment.md).

## Contents

- [Path](#path)
- [Components](#components)
- [Coverage Rules](#coverage-rules)
- [Operational Cost](#operational-cost)
- [Design Choices](#design-choices)

## Path

Recorders write segments to local disk; research hosts fetch them from object
storage. The segment index (the Postgres table `market_data_segments`) tracks
every segment through that path:

```text
recorder finalizes segment
  -> segment spool (local directory)
  -> spool ingest registers it in the segment index
  -> upload copies it to object storage, updating its row after each file
  -> manifest export writes catalog manifests for historical tools
```

- Recording never touches the database: a recorder only writes a spool event
  (`MARKET_DATA_SEGMENT_SPOOL`).
- Ingestion and upload run on separate timers
  (`algo-mm-spool-ingest.timer`, `algo-mm-catalog-upload.timer`), so an
  upload backlog does not keep new local coverage out of the index.
- The Data Dashboard reads the segment index directly through
  `DATABASE_URL`, without waiting for manifest export.
- The normal path does not scan the archive. Catalog scans remain for import
  and repair.

## Components

- `scripts/market_data/metadata_db.py` creates the tables, ingests spool
  events, and exports manifests (`export-manifests`).
- `scripts/market_data/sync.py upload-db` uploads pending segments and
  updates each row as its file completes.
- A spool event whose segment file is missing moves to the spool's `retry/`
  directory with an error report under `retry/errors/`, and is retried on
  each ingest run.
- A spool event whose market cannot be named stays queued until repaired.

Each row stores the segment's paths, object key, instrument identity, time
bounds, file size, hash, codec, status, and timestamps. Status moves from
`closed_local` through `upload_pending` to `uploaded` and `verified`, and
never moves back from the last two. The exact schema and transitions are in
[metadata_db.py](../../src/algo_trading/market_data/metadata_db.py).

## Coverage Rules

- A local row does not prove an object-store copy exists. Remote consumers
  must use `uploaded` or `verified` rows; the manifest exporter includes only
  those by default.
- Index freshness and manifest freshness are separate. The daily export
  covers yesterday in UTC; a repaired older date needs an explicit export.

## Operational Cost

- Operators must watch four things: the spool, the ingest timer, the upload
  timer, and the database.
- A replaced segment file must be reconciled across the index and object
  storage by hand.
- Automated reconciliation and alerting are not built yet.

## Design Choices

| Alternative | Why not |
| --- | --- |
| Manifests as the live index (the earlier dashboard) | Large uploads delayed manifest updates, so coverage went stale. |
| Export manifests once per day | Recording health needs intraday coverage. |
| Each recorder writes to Postgres | A database outage would stop recording. |
| List object storage per query | Listings miss local-only segments and upload progress. |
| Scan the filesystem | Too slow as the archive grew. |
