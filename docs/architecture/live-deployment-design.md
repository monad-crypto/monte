# Live deployment design

This page separates the implemented deployment from proposed extensions.
Use [Deployment](../operations/deployment.md) for service commands.
Use [Live recording setup](../../crates/market_data/RECORDER_SETUP.md) for recorder settings.

## Implemented services

| Service | Current behavior |
| --- | --- |
| Recorder | Reads an exchange feed and writes Avro files. Can also publish live NATS messages. |
| Live strategy | Reads NATS messages and runs signals and actors. Live mode sends real orders; shadow mode does not. |
| Market data viewer | Reads NATS market data and strategy status. Sends operator controls. |
| Spool ingestion | Registers finalized local segments in Postgres. |
| Upload | Copies pending segments to object storage. Records progress per file. |
| Manifest export | Exports uploaded or verified segment rows for historical fetch. |
| Hourly statistics | Replays archives and loads aggregate statistics into Postgres. |
| Historical research | Fetches archive partitions and runs signal sampling or simulation jobs. |

The recorder currently owns recording and live publication.
A separate archiver that consumes a durable stream is not implemented.

```mermaid
flowchart LR
    Exchange[Exchange feed] --> Recorder[Recorder]
    Recorder --> Avro[Local Avro files]
    Recorder --> NATS[Best-effort Core NATS]
    NATS --> Strategy[Live strategy]
    NATS --> Viewer[Market data viewer]
    Avro --> Spool[Segment spool]
    Spool --> DB[Postgres index]
    Avro --> Upload[Upload job]
    DB --> Upload
    Upload --> Store[Object storage]
    Store --> Research[Historical research]
    DB --> Dashboard[Availability dashboard]
```

## Live transport

Set `MARKET_DATA_NATS_URL` in the recorder environment to enable publication.
`NATS_URL` and `NATS_ADDR` are fallback variables.

```sh
export MARKET_DATA_NATS_URL=nats://127.0.0.1:4222
```

Subjects use lowercase tokens:

```text
md.kuru.monusdc.default
md.coinbase.monusd.default
md.hyperliquid.monusdcp.default
```

The channel is a stream namespace.
It does not distinguish books from trades.
Both update types normally use `default`.
Each strategy must receive every message for its required subjects.
Do not use queue groups to distribute one feed across strategies.

The publisher uses a bounded queue.
Its default capacity is 8192 messages.
`MARKET_DATA_NATS_QUEUE_CAPACITY` overrides that capacity.
A slow or unavailable NATS server can lose the live copy.
Recording continues.

Recorders can queue Avro appends on background threads before publication.
A successful live publish does not confirm a durable disk write.
Rotation and clean shutdown wait for pending archive work.

The built-in NATS transport uses TCP.
Do not assume that it provides TLS or authenticated NATS connections.
Keep the bus and its monitoring endpoints on a protected network.

## Envelope

The implemented JSON envelope has these fields:

- `schema_version`: currently `1`.
- `feed_id`: canonical instrument plus channel.
- `exchange`, `instrument`, `market_type`, and `channel`.
- `publisher_sequence` and `publisher_session_id`.
- `packet_type`: the publisher writes `Data`.
- `event_ts_ns`, `received_ts_ns`, `normalized_ts_ns`, and `published_ts_ns`.
- `source`: optional source sequence metadata.
- `updates`: ordered update objects, each with a `type`.

A recorder that builds `MarketDataUpdate`s (every on-chain venue, and
HelloTrade) sends each one whole as a `MarketDataUpdate` update: its serde
form, so the consumer rebuilds exactly the update replay builds, with no
per-venue code on either side. The level venues (Binance, Bybit, Coinbase,
Databento, Hyperliquid, Lighter, OKX) send hand-written `BookSnapshot`,
`BookDelta`, `Trade`, and `Status` updates.
See [live_publish.rs](../../crates/market_data/src/live_publish.rs) for serialization.
See [live_consume.rs](../../crates/market_data/src/live_consume.rs) for decoding.
The consumer also reads the typed venue updates and `OrderBookDelta`s that
recorders sent before, until every recorder has been redeployed.
A `Status` update is telemetry and does not become an engine update.

Envelopes retain decoded venue quantities.
Consumers apply [instrument metadata](../reference/instrument-metadata.md) before engine processing.

Sequence fields do not establish lossless delivery.
A live strategy detects a skipped `publisher_sequence` and holds that feed invalid.
See [Gapped](feed-validity.md#gapped).
The current consumer does not implement a snapshot request protocol or automatic gap repair.
A newly started consumer depends on subsequent snapshots and updates.

## Strategy lifecycle

A strategy process can start independently of recorders.
The bot derives subjects from `strategy.feeds` unless the operator supplies subjects.
Live modes start stopped by default.
The process still receives data and publishes status while stopped.

The strategy owns its positions, orders, PnL, and control state.
The viewer displays that state and forwards controls.
A viewer failure does not stop the strategy loop.

See [Production strategy architecture](prod-strategy-architecture.md) for execution and controls.
See [Running live strategies](../operations/live-strategies.md) for commands.

## Archive and metadata lifecycle

1. The recorder finalizes a segment.
2. The recorder writes a segment event to the local spool.
3. The ingestion service registers the segment in Postgres.
4. The upload service copies the file to object storage.
5. The upload service updates the row after that file completes.
6. The manifest exporter writes the uploaded segment metadata.

The ingestion and upload timers are independent.
An upload backlog does not prevent new local coverage from reaching Postgres.
The dashboard reads Postgres without waiting for manifest export.

The normal exporter includes `uploaded` and `verified` rows.
The default daily export covers yesterday in UTC.
A repaired older date needs an explicit export.

See [Metadata catalog decision](decisions/0001-market-data-metadata-catalog.md).
See [CLI commands](../reference/cli-commands.md#market-data-maintenance) for upload and fetch examples.

## Historical jobs

Object storage supplies archive partitions to historical hosts.
Local catalogs and caches support repeated replay.
`scripts/signal_sampling/historical_research.py` fetches partitions and runs signal sampling.
`scripts/signal_sampling/historical_dispatch.py` builds SSH plans for day-based jobs.
The dispatcher launches jobs only with `--execute`.

Start with [deploy/historical-dispatch.json.example](../../deploy/historical-dispatch.json.example).
Use an explicit warmup interval for stateful signals.
Separate day shards do not share signal state.

Backfills use isolated staging and checkpoint paths.
Finalize and inspect their files before promotion.
See [Data backfill](../operations/data-backfill.md).

## Host layout

A single host can run recording, strategies, and research.
Those workloads then compete for CPU, memory, disk, and network capacity.
Separate historical hosts when research disrupts recording or execution.

The host installer targets Debian/Ubuntu systems.
The service generator writes systemd units and helper scripts.
The checked-in deployment files are templates.
They do not prove which services currently run on a host.

See [Deployment](../operations/deployment.md) for configuration and installation.

## Proposed extensions

These items remain design goals:

- A durable stream between recording and a separate archiver.
- A publisher snapshot request API with a sequence boundary.
- Consumer buffering during snapshot bootstrap.
- Automatic resynchronization after a sequence gap.
- Broader reconciliation and alerting for local files, object storage, and Postgres.

Do not rely on these behaviors until their implementation and tests exist.
