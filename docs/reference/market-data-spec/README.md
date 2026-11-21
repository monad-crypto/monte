# Market Data Storage and Replay Specification

The implementation contract for the `algo-mm-market-data` crate: how segments
are laid out on disk, how replay reads them, and how each venue's rows are
normalized. For contributors changing a recorder, a venue parser, or replay.
Read [Recording](../../architecture/recording.md) first for the recorder model.

| Page | Covers |
| --- | --- |
| This page | Quantity conversion, the replay contract, and which clock replay runs on |
| [Public Websocket Feeds](public-feeds.md) | Hyperliquid, Coinbase, and Kraken segments and their normalization |
| [On-chain Recording Engine](onchain-engine.md) | The shared on-chain loop: blocks, windows, snapshots, resume, live stream |
| [Perpl](perpl.md), [Crystal](crystal.md), [KURU2](kuru2.md) | Each on-chain venue's events, segments, seeding, and settings |
| [Kuru](kuru.md) | The retired Kuru venue's segment format, which still replays |

- **Operating recorders** (environment, supervision, repair) is in
  [Recorder Setup](../../operations/recorder-setup/README.md), which also covers the
  venues with no page here: Binance, Bybit, Lighter, OKX, HelloTrade, and
  Databento.
- **Binance's fields** are listed in [Binance Streams](../binance-streams.md).

## Contents

- [Quantity Conversion](#quantity-conversion)
- [Replay Contract](#replay-contract)
- [Timestamp Basis](#timestamp-basis)
  - [Clock field per venue](#clock-field-per-venue)
  - [What the clock decides](#what-the-clock-decides)
  - [File names and discovery](#file-names-and-discovery)

## Quantity Conversion

- **Configured in**
  [`config/instrument-metadata.json`](../../../crates/market_data/config/instrument-metadata.json),
  keyed by canonical instrument.
- **Archives and live envelopes keep decoded venue quantities.** Replay and
  live consumers convert book and trade quantities into underlying units
  before delivering engine packets.
- **Prices and raw wire fields are preserved.**
- **One multiplier applies to all of history.** See
  [Instrument Metadata](../instrument-metadata.md) for the schema, overrides,
  contract values, and stats backfills.

## Replay Contract

Historical replay has two layers:

- **`HistoricalMarketDataReader`** reads one instrument's Avro files and turns
  venue rows into `MarketDataPacket`s: the `MarketDataUpdate`s that share one
  timestamp. Each parser looks one row ahead to bundle same-timestamp rows into
  one packet, so consumers see them as one atomic unit and run end-of-packet
  logic once.
- **`HistoricalReplayRun`** owns a run's feed list and time window, and merges
  the per-feed packet streams before handing packets to `MarketDataEngine`.

Ordering:

- **Within a feed**, readers keep record order within each loaded window.
  CSV signal sampling loads one-minute windows, which can change order across
  window boundaries; see
  [Signal sampling input memory](../../core-workflow/profiling.md#signal-sampling-input-memory).
- **Across feeds**, `HistoricalReplayRun` does the only merge: it takes the
  lowest-timestamp stream head, breaking ties by the configured feed order.
  Multi-feed runs are deterministic without reordering any feed.

## Timestamp Basis

This is the archive-side detail: which field each venue stores and how files
are segmented and read. For what a strategy sees in replay and live, see
[Timestamps](../../concepts/timestamps.md).

- **Replay runs on receive time**, the time the data was received, and live
  stamps packets the same way. A strategy sees one ordering in production and
  in research.
- **Why not exchange time:** exchange clocks lag, round to the millisecond,
  and occasionally jump. Ordering by them gives an order no live system saw.
- **On-chain venues** (Crystal, Kuru, KURU2, Perpl, Drake): a following
  recorder stamps each block when it receives it, strictly increasing per run,
  and archives that on every row of the block as `receivedTimestampNs`. Live
  publishes the block with the same time. A block arrives about 2 s after its
  whole-second block time, since only finalized blocks are recorded, so
  ordering on block time would put an on-chain packet ahead of CEX packets
  that live trading saw first.
- **Backfilled and catch-up rows** were never received live and keep
  `receivedTimestampNs` null. They replay on block time, except that once a
  feed has replayed a receive time, a row without one is held at or after it,
  so the feed never steps back. Archives from before the field existed replay
  on block time. See `replay/receive_time.rs`.

### Clock field per venue

| Venue | Clock field | Also archived |
| --- | --- | --- |
| Binance, Bybit, Coinbase, Hyperliquid, Kraken, Lighter, OKX | `receivedTimestampNs` | `timestampNs`, the exchange's event time |
| Databento | `tsRecvNs` | `tsEventNs` |
| HelloTrade | `timestampNs` | `sourceTimestampNs` |
| Crystal, Kuru, KURU2, Perpl, Drake | `receivedTimestampNs` where not null, else `timestampNs`, the block time | `timestampNs` |
| On-chain snapshot streams | `snapshotTimestampNs`, the block time | — |

Two things the field names do not say:

- **Databento's receive time** is `ts_recv` as the DBN message carries it,
  which is Databento's gateway, not our host. Every other websocket venue uses
  the recorder's own clock.
- **HelloTrade** is off-chain and stores receive time, but under
  `timestampNs`, the name on-chain venues use for block time. Its files carry a
  `timestamp_basis` metadata key saying which it is.

### What the clock decides

The basis decides three things, which must agree:

- which timestamp a row is filtered and ordered by on replay;
- which one groups rows into a packet, so a packet is one source message
  rather than rows that happen to share a rounded exchange timestamp;
- which one segments archive files, so a file's name describes the interval
  of the clock replay searches by.

**On-chain venues are the exception to the last two.**

- Their files stay segmented, and their rows read and filtered, by block time:
  a restart re-records its open window from the chain, which gives the same
  blocks but not the same receive times.
- Replay restamps a feed's packets onto receive time after reading them. It
  splits a packet whose rows came from blocks received apart (several blocks
  share a whole-second block time) into one per block, as live sends them.
- A block read for one replay window but received after it ends is carried
  into the window it was received in, not dropped.

### File names and discovery

- **Files are named for the interval they cover**, not for their rows:
  `<segment_start_ns>_<segment_end_ns>`, clipped at the run's start for its
  first file and at the recorder's stop for its last. A file never claims
  coverage it lacks, and consecutive files leave no gap.
- **Older archives** are named from their last row, and off-chain ones on a
  clock replay no longer searches by, so a row in range can sit in a file
  whose name falls outside it.
- **So file discovery searches one second either side** of the requested range
  and leaves each reader's row filter to decide. The worst gap seen in
  practice is about 200 ms.
