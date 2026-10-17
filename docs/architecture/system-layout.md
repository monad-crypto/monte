# System layout

Rust runs market-data processing, signals, strategies, and simulation.
Python builds JSON configurations, starts jobs, and fits models.

## Processes

| Process | Input | Output |
| --- | --- | --- |
| Capture writer | Exchange WebSocket, RPC, or feed API | Avro files and optional live NATS messages |
| Backfill writer | Historical API or chain logs | Avro files for replay |
| `signal_dump` | Historical files and a capture specification | Sampled signal CSV or a viewer trace |
| `strategy_simulation_replay` | Historical files, strategy JSON, and simulation JSON | Actions, responses, states, and summary JSON |
| `algo_mm_bot` | Live NATS messages, runtime JSON, and strategy JSON | Order requests, post-trade records, and strategy status |
| `market_data_viewer` | Live market data and strategy status from NATS | Browser order books and strategy controls |
| Metadata ingester | Finalized-segment spool | Postgres segment index |
| Upload job | Local segments and catalog state | Object-store segments |
| Availability dashboard | Postgres segment and hourly-stat tables | Coverage and statistics pages |

Capture and live publication currently run in the same writer process.
A separate durable-stream archiver is proposed work.
See [Live deployment design](live-deployment-design.md).

## Shared processing

Historical readers decode venue-specific Avro records into `MarketDataPacket`s.
Live consumers decode NATS envelopes into the same packet types.
Both consumers convert decoded venue quantities to underlying units.
See [Instrument metadata](../reference/instrument-metadata.md).

```mermaid
flowchart TD
    Files[Avro files] --> Reader[Historical reader]
    NATS[Core NATS] --> Consumer[Live consumer]
    Reader --> Loop[VenueEventLoop]
    Consumer --> Loop
    Loop --> Engine[MarketDataEngine]
    Engine --> Feed[Feed state]
    Engine --> Signals[Signal graph]
    Signals --> Capture[SignalDump]
    Signals --> Strategy[Strategy engine]
    Strategy --> Simulator[Exchange simulator]
    Strategy --> Venue[Live execution adapter]
```

`VenueEventLoop` orders packets and scheduled clocks.
`MarketDataEngine` updates feeds and signals.
SignalDump samples the signal graph without running actors.
The strategy engine runs actors and applies risk limits.
The runner sends accepted requests to an execution venue or simulator.

See [Packet lifecycle](packet-lifecycle.md) for callback order.
See [Rust architecture](rust-architecture.md) for code ownership.

## Historical data

`HistoricalMarketDataReader` loads one instrument stream.
`HistoricalReplayRun` merges feed streams by their next packet timestamps.
Configured feed order resolves equal timestamps.
The merge preserves the packet order within each input stream.

CSV SignalDump loads input in one-minute windows.
Window boundaries can affect replay order when an archive has timestamp regressions.
See [Capture input memory](../core-workflow/profiling.md#capture-input-memory).

Live capture and backfill use the same venue archive schemas.
Replay does not select strategy behavior from the capture source.
Book initialization still depends on the snapshots and history available.

## Live data

Writers can publish to `md.<exchange>.<instrument>.<channel>`.
The default channel is `default`.
`algo_mm_bot` derives subscriptions from the strategy feeds unless subjects are supplied.

Live publication uses a bounded, best-effort queue.
A missing or slow NATS server does not stop archive capture.
Publication does not prove that an Avro record has reached durable storage.
A consumer must not treat Core NATS as an archive or replay service.

The current bot supports Kuru live execution and Kuru shadow execution.
The Crystal execution adapter is available as a library.
The bot's venue JSON does not select Crystal.
See [Running live strategies](../operations/live-strategies.md) and
[Crystal order entry](crystal-order-entry.md).

## Research and storage

Finalize segments before upload.
The spool ingestion job registers local segments in Postgres.
The upload job records upload progress separately.
The dashboard reads Postgres directly.
Manifest exports support object-store fetch and historical research.

Use [Deployment](../operations/deployment.md) for service setup.
Use [Data backfill](../operations/data-backfill.md) for historical repair.
Use [Build a strategy](../core-workflow/build-a-strategy.md) for simulation.
