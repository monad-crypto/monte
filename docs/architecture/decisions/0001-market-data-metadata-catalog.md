# ADR 0001: Market data metadata catalog

Status: implemented for segment ingestion, upload, dashboard queries, and manifest export.

Decision date: 2026-09-12.

## Problem

Capture writers store Avro segments on local disk.
Research hosts fetch these files from object storage.
Operators need to distinguish local coverage from uploaded coverage.

The earlier dashboard read object-store manifests.
Large segment uploads could delay those manifest updates.
A filesystem scan also became expensive as the archive grew.

## Decision

Use Postgres as the live segment index.
Use a local spool between capture writers and Postgres.
Keep archive capture independent of database availability.

```text
writer finalizes segment
  -> local segment spool
  -> Postgres ingestion
  -> upload pending segments
  -> record progress after each file
  -> export manifests
```

The dashboard reads Postgres directly.
Manifest export supports historical tools and object-store fetch.
The normal metadata path does not scan every archive file.
Catalog scans remain available for import and repair.

## Implemented behavior

- `scripts/market_data/metadata_db.py` creates tables and ingests segment events.
- `scripts/market_data/sync.py upload-db` uploads pending files.
- The uploader updates metadata after each file.
- `export-manifests` includes uploaded and verified rows by default.
- Dashboard APIs use `DATABASE_URL` to read Postgres.
- Separate systemd timers run ingestion and upload.
- Missing files move to a retry queue with error reports.
- Unresolved market mappings remain queued for repair.

The segment table stores paths, object keys, instrument identity, time bounds,
file size, hash, codec, status, and timestamps.
Use [metadata_db.py](../../../src/algo_trading/market_data/metadata_db.py)
for the exact schema and status transitions.
The earlier proposed active-segment table is not part of this implementation.

## Storage contract

A local segment row does not prove that its object-store copy exists.
Remote consumers must use uploaded or verified coverage.
The normal manifest exporter follows this rule.

Database freshness and manifest freshness are separate.
The daily exporter normally covers yesterday in UTC.
Export repaired older dates explicitly.

## Consequences

The dashboard can show new local coverage during an upload backlog.
Upload progress survives completion of each file.
Writers do not need a working database connection.

Operators must monitor the spool, ingestion timer, upload timer, and database.
They must reconcile replacement files with metadata and object storage.
A complete automated reconciliation and alerting service remains future work.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Use manifests as the live index | Upload delays can make coverage stale. |
| Export only once per day | Intraday capture health needs fresher metadata. |
| Write to Postgres from each writer | Database failure would affect capture. |
| List object storage for each query | Listings do not describe local-only files or upload progress. |

See [Deployment](../../operations/deployment.md) for operation and repair.
