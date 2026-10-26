# System layout

Rust runs market-data processing, signals, strategies, and simulation.
Python builds JSON configurations, starts jobs, and fits models.

## Processes

| Process | Input | Output |
| --- | --- | --- |
| Recorder | Venue WebSocket, RPC, or market-data API | Segments (Avro) and the live stream on NATS |
| Backfill | Historical API or chain logs | Segments for replay |
| `signal_sampling` | Segments and a signal sampling spec | Sample table (`samples.csv`) or a Signal Viewer trace |
| `strategy_simulation` | Segments, strategy JSON, and simulation JSON | Actions, responses, states, and summary JSON |
| `algo_mm_bot` | Live stream, runtime JSON, and strategy JSON | Order requests, post-trade records, and strategy status |
| `market_data_viewer` | Live market data and strategy status from NATS | Browser order books and strategy controls |
| Spool ingest (`algo-mm-spool-ingest`) | Segment spool | Segment index (Postgres) |
| Upload job | Local segments and catalog state | Object-store segments |
| Data Dashboard | Segment index and hourly market stats tables | Coverage and statistics pages |

Recording and the live stream currently run in the same recorder process.
A separate durable-stream archiver is proposed work.
See [Live deployment design](live-deployment-design.md).

## Shared processing

Historical readers decode venue-specific Avro records into `MarketDataPacket`s.
Live consumers decode NATS envelopes into the same packet types.
Both consumers convert decoded venue quantities to underlying units.
See [Instrument metadata](../reference/instrument-metadata.md).

```mermaid
flowchart TD
    Files[Segments] --> Reader[Historical reader]
    NATS[Core NATS] --> Consumer[Live consumer]
    Reader --> Loop[VenueEventLoop]
    Consumer --> Loop
    Loop --> Engine[MarketDataEngine]
    Engine --> Feed[Feed state]
    Engine --> Signals[Signal graph]
    Signals --> SignalSampling[Signal sampling]
    Signals --> Strategy[Strategy engine]
    Strategy --> Simulator[Exchange simulator]
    Strategy --> Venue[Live execution adapter]
```

`VenueEventLoop` orders packets and scheduled clocks.
`MarketDataEngine` updates feeds and signals.
Signal sampling samples the signal graph without running actors.
The strategy engine runs actors and applies risk limits.
The runner sends accepted requests to an execution venue or simulator.

See [Packet lifecycle](packet-lifecycle.md) for callback order.
See [Rust architecture](rust-architecture.md) for code ownership.

## Historical data

`HistoricalMarketDataReader` loads one instrument stream.
`HistoricalReplayRun` merges feed streams by their next packet timestamps.
Configured feed order resolves equal timestamps.
The merge preserves the packet order within each input stream.

CSV signal sampling and strategy simulation load input in the same one-minute windows.
Window boundaries can affect replay order when an archive has timestamp regressions.
Simulations that model fill lookahead (a negative `fill_delta_vs_md_ms`) still load their whole range at once.
See [Signal sampling input memory](../core-workflow/profiling.md#signal-sampling-input-memory).

Live recording and backfill use the same venue archive schemas.
Replay does not select strategy behavior from the recording source.
Book initialization still depends on the snapshots and history available.

## Live data

Recorders publish the live stream to `md.<exchange>.<instrument>.<channel>`.
The default channel is `default`.
`algo_mm_bot` derives subscriptions from the strategy's instruments unless subjects are supplied.

The live stream uses a bounded, best-effort publisher queue.
A missing or slow NATS server does not stop recording.
Publication does not prove that an Avro record has reached durable storage.
A consumer must not treat Core NATS as an archive or replay service.

The bot supports shadow execution and live execution on Kuru, KURU2, Crystal,
Perpl, and HelloTrade.
`--live` trades whichever venue the runtime config names.
See [Running live strategies](../operations/live-strategies.md).

## Research and storage

Finalize segments before upload.
The spool ingestion job registers local segments in Postgres.
The upload job records upload progress separately.
The Data Dashboard reads the segment index directly.
Manifest exports support object-store fetch and historical research.

Use [Deployment](../operations/deployment.md) for service setup.
Use [Data backfill](../operations/data-backfill.md) for historical repair.
Use [Build a strategy](../core-workflow/build-a-strategy.md) for simulation.
