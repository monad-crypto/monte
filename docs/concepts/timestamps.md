# Timestamps

Which clock a packet runs on, live and in replay, and why.

- **Live**: a strategy runs on the time this strategy process received each
  packet.
- **Replay**: recorders store the time they received each piece of data, and
  replay assumes the strategy would have received the packet at that time.
  On-chain data that was backfilled rather than received live has only block
  time stored, so those packets replay on block time.

## Live

- The strategy process reads its own clock once when a packet comes off NATS
  and uses that one time for everything the packet sets off: `now_ns` (the
  `Now` signal), strategy cycles and action records, the feed gap and feed age
  checks, and the cancels and logs they cause.
- It is held at or after the previous value, so it never steps back.
- `TimeClock` events fire on the wall clock, whether or not packets arrive,
  and run on the time they fired. Packets go first, so a clock event can be
  late while a backlog drains.
- The packet still carries the recorder's timestamp; live, only feed age
  reads it. See [Where Block Time Still Applies](#where-block-time-still-applies).

## Replay

| Venue kind | Time a packet replays at |
|---|---|
| **Off-chain**<br>(Binance, Bybit, Coinbase, Hyperliquid, Lighter, OKX, Databento, HelloTrade) | The recorder's receive time, read straight off each row. Rows group into packets by it, segments are named by it, and the replay-range row filter runs on it. |
| **On-chain**<br>(Crystal, Kuru, KURU2, Perpl, Drake) | The recorder's receive time, `receivedTimestampNs`, or the **block time** for a row recorded without one (backfilled). Rows are read on block time and restamped afterwards; see [On-Chain Replay](#on-chain-replay). |

The archived field holding receive time per venue is in the clock-field table
in [`crates/market_data/SPEC.md`](../../crates/market_data/SPEC.md)
("Timestamp Basis"). Two are not named what you would guess: Databento's
`tsRecvNs` is Databento's gateway rather than our host, and HelloTrade stores
receive time under `timestampNs`.

**Why receive time, not venue time.** It orders feeds roughly the way a live
strategy saw them:

- Venue clocks lag, round to the millisecond, and occasionally jump.
- On-chain block time is a whole second, and the recorder sees the block only
  once finalized, so block time would sort on-chain packets ahead of CEX
  packets live trading saw first.

**What replay cannot reproduce** is the trip from recorder to strategy, so
packets replay slightly early, and feeds recorded on different hosts can
interleave differently than live saw them.

## Recording On-Chain Receive Time

- A recorder following the chain stamps each block as it applies it, straight
  after fetching it. That one time goes onto every archived row of the block
  as `receivedTimestampNs` and onto the live envelope as `received_ts_ns`.
- The time is strictly increasing within a run, which lets replay
  reconstruct live's packet boundaries (below).
- The live consumer moves the block-time `MarketDataUpdate`s onto the
  envelope's receive time (`MarketDataUpdate::set_timestamp`).

## On-Chain Replay

Packets come out on receive time, in two steps:

1. **Read on block time.** Segments are named by block time, and the row
   filter for a replay range runs on it: block time is the only clock a
   backfill and a live recording agree on.
2. **Restamp** (`replay::receive_time::restamp`) onto receive time, which also:
   - **Splits packets per block.** Several blocks often share one
     whole-second block time; live sent each as its own envelope, so replay
     splits them apart on receive time.
   - **Defers across window boundaries.** A block near the end of a replay
     window is received after the window ends; the packet is carried into the
     window its receive time falls in rather than dropped.
   - **Never steps back.** Once a feed has replayed a receive time, a later
     row without one is held at or after it.

## Rows Without A Receive Time

`receivedTimestampNs` is null whenever the data was not received live:

- a bounded backfill,
- the catch-up at the start of a recorder run,
- the open window a recorder re-fetches after a restart,
- any archive written before the field existed.

Those rows replay on block time, subject to the floor above.

## Where Block Time Still Applies

Beyond backfilled rows, two things stay on block time for on-chain venues:

- **Segment naming and row filtering**, as above.
- **Feed age**: the strategy's receive time minus the packet's own time.
  Off-chain that is the recorder's receive time. On-chain it is the block time
  (`event_ts_ns` on the envelope), which catches a recorder that has fallen
  behind the chain. See [Feed Validity](../architecture/feed-validity.md#stale).

## Where This Lives In Code

| Concern | Location |
|---|---|
| Recorder stamping, archive and live | `crates/market_data/src/onchain/engine.rs` |
| Replay restamping | `crates/market_data/src/replay/receive_time.rs` |
| Live envelope parsing and restamping | `crates/market_data/src/live_consume.rs` |
| Live strategy time | `set_live_now_ns` in `crates/engine/src/market_data_engine.rs`, set per packet and clock event in `crates/runtime/src/bin/algo_mm_bot.rs` and `algo_mm_bot/live.rs` |
| Feed age | `update_feed_age` in `crates/runtime/src/bin/algo_mm_bot.rs` |
| Per-venue field table, archive format | `crates/market_data/SPEC.md` |

How packets are ordered against clock events at a given timestamp:
[Replay vs Live](../architecture/overview.md#replay-vs-live).
