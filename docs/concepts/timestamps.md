# Timestamps

Every packet a strategy sees carries one timestamp, and it means the same
thing in all four combinations of venue kind and mode: **the time the recorder
received the data**. A strategy ordering two feeds against each other in
research therefore sees the order live trading had.

The alternative, ordering by the time the venue says an event happened, puts
events in an order no live system ever saw. Venue clocks lag, round to the
millisecond, and occasionally jump; on-chain block time is a whole second
assigned by the chain, and the recorder cannot see the block until it is
finalized, about 2 s later. Replaying a Kuru packet on block time sorts it
about 2 s ahead of CEX packets that live trading had seen before it.

## The Matrix

Each cell is the clock a packet's timestamp is on by the time a strategy sees
it.

|  | **Replay** | **Live trading** |
|---|---|---|
| **Off-chain**<br>(Binance, Bybit, Coinbase, Hyperliquid, Lighter, OKX, Databento, HelloTrade) | **Receive time**, read straight off the row's receive-time field. Rows also group into packets by it, segments are named by it, and the replay-range row filter runs on it. | **Receive time**, the envelope's `received_ts_ns`. Updates are parsed onto it as they are built. |
| **On-chain**<br>(Crystal, Kuru, KURU2, Perpl, Drake) | **Receive time**, from `receivedTimestampNs` — but applied after reading, not during it: rows are read, filtered and grouped on block time, then restamped. **Block time** survives only for a row whose receive time is null. | **Receive time**, the envelope's `received_ts_ns`, which is when the recorder received the block. The updates inside arrive on block time and are moved onto it. |

All four cells run on receive time. The only packets that reach a strategy on
block time are on-chain replay rows recorded without one — see [Rows Without A
Receive Time](#rows-without-a-receive-time).

The two off-chain cells are the simple case: one clock, used for everything.
The two on-chain cells are where the detail is, and the rest of this page is
about them.

For which archived field holds receive time at each venue, see the clock-field
table in [`crates/market_data/SPEC.md`](../../crates/market_data/SPEC.md)
("Timestamp Basis"). It is per venue, and two of them are not named what you
would guess: Databento's `tsRecvNs` is Databento's gateway rather than our
host, and HelloTrade stores receive time under `timestampNs`.

## On-Chain Live

A recorder following the chain stamps each block as it applies it, straight
after fetching it. That one time goes two places: onto every archived row of
the block as `receivedTimestampNs`, and onto the live envelope as
`received_ts_ns`. Replay and live therefore read the same number.

The time is strictly increasing within a run, so two blocks never share one.
That matters because it is what lets replay reconstruct the packet boundaries
live had — see below.

On-chain recorders publish whole `MarketDataUpdate`s, which carry block time
inside them, so the consumer moves them onto the envelope's receive time
(`MarketDataUpdate::set_timestamp`). Selecting the envelope timestamp alone
would not have been enough; the updates would still have held block time.

## On-Chain Replay

Packets come out on receive time, but they get there in two steps rather than
one, and block time is what the first step uses.

Reading is unchanged: segments are still named by block time, and the row
filter for a replay range still runs on it. Only once rows are read does
`replay::receive_time::restamp` move the packets onto receive time. Keeping
the file layout on block time is deliberate — a restart re-records its open
window from the chain, which yields the same blocks but not the same receive
times, so block time is the only clock a backfill and a live recording agree
on.

Restamping does three things beyond changing the number:

- **Splits packets per block.** Several blocks often share one whole-second
  block time, so reading on block time glues them into one packet. Live sent
  each block as its own envelope, so replay splits them back apart on receive
  time. This is why the recorder's receive times must be strictly increasing.
- **Defers across window boundaries.** A block near the end of a replay window
  is received after the window ends. The packet is carried into the window its
  receive time falls in rather than dropped.
- **Never steps back.** Once a feed has replayed a receive time, a later row
  without one is held at or after it.

## Rows Without A Receive Time

`receivedTimestampNs` is null whenever the data was not received live:

- a bounded backfill,
- the catch-up at the start of a recorder run,
- the open window a recorder re-fetches after a restart,
- any archive written before the field existed.

Those rows replay on block time, subject to the floor above. An archive with
no receive times anywhere replays exactly as it did before the field existed.

## Live `now_ns`

The packet timestamp above is not the time a live strategy runs on. The
strategy process reads its own clock once when a packet arrives and uses that
one time for everything the packet sets off: `now_ns` (the `Now` signal), the
strategy cycles and action records, any `TimeClock` events that came due by
then, the feed gap and feed age checks, and the cancels and logs they cause.
It is held at or after the last one, so it never steps back, even though
packets from different recorders arrive out of timestamp order and the wall
clock can be stepped. The packet itself keeps the recorder's timestamp, which
feed age measures against.

Replay has no strategy-side receive time, so all of these stay on the packet
timestamp.

## Two Deliberate Exceptions

Receive time is the ordering clock, but it is not the answer to every
timestamp question.

**Segment naming and row filtering stay on block time** for on-chain venues,
as above. A segment's name describes the interval of the clock the file is
searched by, and for on-chain venues that is block time.

**Feed age is measured on block time** for on-chain venues. A lagging RPC node
hands the recorder old blocks, which it receives — and stamps — late; by
receive time they would look fresh. The staleness check reads the envelope's
block time (`event_ts_ns`) instead, so a recorder that has fallen behind the
chain is caught. See [Feed Validity](../architecture/feed-validity.md).

## Where This Lives In Code

| Concern | Location |
|---|---|
| Recorder stamping, archive and live | `crates/market_data/src/onchain/engine.rs` |
| Replay restamping | `crates/market_data/src/replay/receive_time.rs` |
| Live envelope parsing and restamping | `crates/market_data/src/live_consume.rs` |
| Feed age | `update_feed_age` in `crates/runtime/src/bin/algo_mm_bot.rs` |
| Per-venue field table, archive format | `crates/market_data/SPEC.md` |

See [Replay vs Live](replay-vs-live.md) for how the two modes share the event
loop, which is a separate question from which clock they run on: that page
covers the ordering of packets against clock events at a given timestamp, this
one covers where the timestamp comes from.
