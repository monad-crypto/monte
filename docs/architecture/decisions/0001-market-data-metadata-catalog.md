# ADR 0001: Market data metadata catalog

Status: implemented for segment ingestion, upload, dashboard queries, and
manifest export.

Decision date: 2026-09-12.

## Problem

- Recorders store Avro segments on local disk; research hosts fetch them from
  object storage.
- Operators need to distinguish local coverage from uploaded coverage.
- Object-store manifests lag behind large segment uploads, and filesystem
  scans grow expensive with the archive.

## Decision

- Use Postgres as the live segment index.
- Put a local segment spool between recorders and Postgres.
- Keep recording independent of database availability.

```text
recorder finalizes segment
  -> local segment spool
  -> Postgres ingestion
  -> upload pending segments
  -> record progress after each file
  -> export manifests
```

- The dashboard reads Postgres directly.
- Manifest export supports historical tools and object-store fetch.
- The normal metadata path does not scan every archive file. Catalog scans
  remain available for import and repair.

## Implemented behavior

- `scripts/market_data/metadata_db.py` creates tables and ingests segment
  events.
- `scripts/market_data/sync.py upload-db` uploads pending files and updates
  metadata after each file.
- `export-manifests` includes uploaded and verified rows by default.
- Separate systemd timers run ingestion and upload.
- Missing files move to a retry queue with error reports.
- Unresolved market mappings remain queued for repair.

The segment table stores paths, object keys, instrument identity, time bounds,
file size, hash, codec, status, and timestamps. See
[metadata_db.py](../../../src/algo_trading/market_data/metadata_db.py) for the
exact schema and status transitions.

## Storage contract

- A local segment row does not prove its object-store copy exists. Remote
  consumers must use uploaded or verified coverage; the normal manifest
  exporter follows this rule.
- Database freshness and manifest freshness are separate; export repaired
  older dates explicitly.

## Consequences

- The dashboard can show new local coverage during an upload backlog.
- Upload progress survives completion of each file.
- Recorders do not need a working database connection.
- Operators must monitor the spool, ingestion timer, upload timer, and
  database, and reconcile replacement files with metadata and object storage.
- Complete automated reconciliation and alerting remain future work.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Use manifests as the live index | Upload delays can make coverage stale. |
| Export only once per day | Intraday recording health needs fresher metadata. |
| Write to Postgres from each recorder | Database failure would affect recording. |
| List object storage for each query | Listings do not describe local-only files or upload progress. |

See [Deployment](../../operations/deployment.md) for operation and repair.
