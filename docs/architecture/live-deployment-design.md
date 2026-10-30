# Live deployment design

How the production system is built: its services, the live stream transport
and envelope, the segment lifecycle, and host layout. For commands, see
[Deployment](../operations/deployment.md); for recorder settings, see
[Live recording setup](../../crates/market_data/RECORDER_SETUP.md).

## Contents

- [Implemented services](#implemented-services)
- [Live transport](#live-transport)
- [Envelope](#envelope)
- [Strategy lifecycle](#strategy-lifecycle)
- [Archive and metadata lifecycle](#archive-and-metadata-lifecycle)
- [Historical jobs](#historical-jobs)
- [Host layout](#host-layout)
- [Proposed extensions](#proposed-extensions)

## Implemented services

| Service | Current behavior |
| --- | --- |
| Recorder | Reads a venue and writes segments. Can also publish the live stream on NATS. |
| Live strategy | Reads the live stream and runs signals and actors. Live mode sends real orders; shadow mode does not. |
| LiveViewer | Reads the live stream and strategy status. Sends operator controls. |
| Spool ingestion | Registers finalized local segments in the segment index (Postgres). |
| Upload | Copies pending segments to object storage. Records progress per file. |
| Manifest export | Exports uploaded or verified segment rows for historical fetch. |
| Hourly statistics | Replays segments and loads aggregate statistics into Postgres. |
| Historical research | Fetches archive partitions and runs signal sampling or simulation jobs. |

The recorder owns both recording and live stream publication.

```mermaid
flowchart LR
    Venue[Venue] --> Recorder[Recorder]
    Recorder --> Avro[Local segments]
    Recorder --> NATS[Best-effort Core NATS]
    NATS --> Strategy[Live strategy]
    NATS --> Viewer[LiveViewer]
    Avro --> Spool[Segment spool]
    Spool --> DB[Segment index]
    Avro --> Upload[Upload job]
    DB --> Upload
    Upload --> Store[Object storage]
    Store --> Research[Historical research]
    DB --> Dashboard[Availability dashboard]
```

## Live transport

- Publication is enabled by `MARKET_DATA_NATS_URL` in the recorder
  environment, with `NATS_URL` and `NATS_ADDR` as fallbacks:

  ```sh
  export MARKET_DATA_NATS_URL=nats://127.0.0.1:4222
  ```

- Subjects are lowercase `md.<venue>.<symbol>.<channel>`:

  for example `md.kuru.monusdc.default`.

- The channel is a stream namespace, not a books-vs-trades split; both update
  types normally use `default`.
- Each strategy must receive every message for its subjects. Do not use queue
  groups to distribute one feed across strategies.
- The publisher uses a bounded, best-effort queue (default 8192 messages,
  `MARKET_DATA_NATS_QUEUE_CAPACITY`). A slow or unavailable NATS server can
  lose the live copy; recording continues.
- A successful live publish does not confirm a durable disk write; Avro
  appends may still be queued. Rotation and clean shutdown wait for them.
- The NATS transport is plain TCP with no TLS or authentication; keep the bus
  and its monitoring endpoints on a protected network.

## Envelope

Each live stream message is a JSON envelope. Serialization is in
[live_publish.rs](../../crates/market_data/src/live_publish.rs); decoding is in
[live_consume.rs](../../crates/market_data/src/live_consume.rs).

```json
{
  "schema_version": 1,
  "feed_id": "KURU.MONUSDC.default",
  "exchange": "KURU",
  "instrument": "MONUSDC",
  "channel": "default",
  "publisher_sequence": 42,
  "publisher_session_id": "session-id",
  "packet_type": "Data",
  "event_ts_ns": 1780000000000000000,
  "received_ts_ns": 1780000000000000100,
  "updates": [
    {
      "type": "BookSnapshot",
      "bids": [{ "price": 1.01, "quantity": 10.0 }],
      "asks": [{ "price": 1.02, "quantity": 11.0 }]
    }
  ]
}
```

Envelopes may also carry `market_type`, `normalized_ts_ns`,
`published_ts_ns`, and optional `source` sequence metadata. Update types:

- `MarketDataUpdate`: a whole normalized update in its serde form, sent by
  every on-chain venue and HelloTrade, so the consumer rebuilds exactly the
  update replay builds.
- `BookSnapshot`, `BookDelta`, `Trade`, and `Status`: hand-written updates
  sent by the level venues (Binance, Bybit, Coinbase, Databento, Hyperliquid,
  Lighter, OKX). `Status` is telemetry and does not become an Engine update.
- The consumer still accepts the older typed Kuru, KURU2, Perpl, and Drake
  updates and `OrderBookDelta`s from recorders not yet redeployed.

Consumer behavior:

- Envelopes carry decoded venue quantities; consumers apply
  [instrument metadata](../reference/instrument-metadata.md) before the
  Engine.
- Delivery is not lossless. A live strategy holds a feed invalid after a
  skipped `publisher_sequence` (see [Gapped](feed-validity.md#gapped)); with
  no gap repair or snapshot request, a consumer waits for the next book
  snapshot.

## Strategy lifecycle

- A strategy process starts independently of recorders and derives subjects
  from `strategy.feeds` unless the operator supplies them.
- It starts in `Stopped` mode by default, still receiving data and
  publishing status.
- The strategy owns its positions, orders, PnL, and control state; the viewer
  only displays it and forwards controls.

See [Production strategy architecture](prod-strategy-architecture.md) for
execution and controls, and
[Running live strategies](../operations/live-strategies.md) for commands.

## Archive and metadata lifecycle

1. The recorder finalizes a segment.
2. The recorder writes a segment event to the local segment spool.
3. The ingestion service registers the segment in the segment index.
4. The upload service copies the file to object storage and updates its row.
5. The manifest exporter writes the uploaded segment metadata.

- Ingestion and upload run on independent timers, so an upload backlog does
  not keep new local coverage out of Postgres or the dashboard.
- The exporter includes `uploaded` and `verified` rows; the daily run covers
  yesterday (UTC), so export a repaired older date explicitly.

See the [metadata catalog decision](decisions/0001-market-data-metadata-catalog.md)
for why, and [CLI commands](../reference/cli-commands.md#market-data-maintenance)
for upload and fetch examples.

## Historical jobs

- `scripts/signal_sampling/historical_research.py` fetches partitions and runs
  signal sampling.
- `scripts/signal_sampling/historical_dispatch.py` builds SSH plans for
  day-based jobs and launches them only with `--execute`. Start from
  [deploy/historical-dispatch.json.example](../../deploy/historical-dispatch.json.example).
- Day shards do not share signal state; give stateful signals an explicit
  warmup interval.
- Backfills use isolated staging and checkpoint paths; finalize and inspect
  their files before promotion. See
  [Data backfill](../operations/data-backfill.md).

## Host layout

- One host can run recording, strategies, and research; move research to
  separate historical hosts when it disrupts recording or execution.
- The host installer targets Debian/Ubuntu; the service generator writes
  systemd units and helper scripts. Checked-in deployment files are
  templates, not a record of what runs on a host.

## Proposed extensions

Not implemented; do not rely on them: a durable stream feeding a separate
archiver, a publisher snapshot request API, automatic resynchronization after
a sequence gap, and reconciliation and alerting across local files, object
storage, and Postgres.
