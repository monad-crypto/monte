# Timestamps

- **Live**: a strategy runs on the time this strategy process received each
  packet.
- **Replay**: recorders store the time they received each piece of data, and
  replay assumes the strategy would have received the packet at that time.
  For on-chain data that was backfilled rather than received live, the only
  time stored is the block time, so those packets replay on block time.

## Live

The strategy process reads its own clock once when a packet comes off NATS
and uses that one time for everything the packet sets off: `now_ns` (the `Now`
signal), strategy cycles and action records, the feed gap and feed age checks,
and the cancels and logs they cause. It is held at or after the previous value,
so it never steps back, even though packets from different recorders arrive
out of order and the wall clock can be stepped.

`TimeClock` events fire on the wall clock, whether or not packets arrive: the
loop waits for a message only until the next tick is due. Packets always go
first, so a tick fires only once no packet is waiting, which can make it late
while a backlog drains. A tick runs on the time it fired, read the same way,
though the `TimeClock` signal still sees the scheduled time, which is what
lands on its grid.

The packet still carries the recorder's timestamp. Live, only feed age reads
it: a feed is stale when the strategy receives its data long after the
recorder did. See
[Where Block Time Still Applies](#where-block-time-still-applies).

## Replay

| Venue kind | Time a packet replays at |
|---|---|
| **Off-chain**<br>(Binance, Bybit, Coinbase, Hyperliquid, Lighter, OKX, Databento, HelloTrade) | The recorder's receive time, read straight off each row. Rows group into packets by it, segments are named by it, and the replay-range row filter runs on it. |
| **On-chain**<br>(Crystal, Kuru, KURU2, Perpl, Drake) | The recorder's receive time, `receivedTimestampNs`, or the **block time** for a row recorded without one (backfilled). Rows are read on block time and restamped afterwards; see [On-Chain Replay](#on-chain-replay). |

For which archived field holds receive time at each venue, see the clock-field
table in [`crates/market_data/SPEC.md`](../../crates/market_data/SPEC.md)
("Timestamp Basis"). Two of them are not named what you would guess:
Databento's `tsRecvNs` is Databento's gateway rather than our host, and
HelloTrade stores receive time under `timestampNs`.

Replaying on the recorder's receive time, rather than the time the venue says
an event happened, orders feeds roughly the way a live strategy saw them.
Venue clocks lag, round to the millisecond, and occasionally jump; on-chain
block time is a whole second assigned by the chain, and the recorder cannot see
the block until it is finalized, about 2 s later. Replaying a Kuru packet on
block time sorts it about 2 s ahead of CEX packets that live trading had seen
before it.

What replay cannot reproduce is the trip from recorder to strategy: each packet
replays that much earlier than a live strategy would have received it, and
where two feeds' recorders are on different hosts, packets that arrived close
together can come out in a different order than live saw them.

## Recording On-Chain Receive Time

A recorder following the chain stamps each block as it applies it, straight
after fetching it. That one time goes onto every archived row of the block as
`receivedTimestampNs` and onto the live envelope as `received_ts_ns`.

The time is strictly increasing within a run, so two blocks never share one.
That is what lets replay reconstruct the packet boundaries live had — see
below.

On-chain recorders publish whole `MarketDataUpdate`s, which carry block time
inside them, so the live consumer moves them onto the envelope's receive time
(`MarketDataUpdate::set_timestamp`).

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

## Where Block Time Still Applies

Beyond backfilled rows, two things stay on block time for on-chain venues.

**Segment naming and row filtering**, as above. A segment's name describes the
interval of the clock the file is searched by, and for on-chain venues that is
block time.

**Feed age** is the strategy's receive time minus the packet's own time.
Off-chain that is the recorder's receive time. On-chain it is the block time
(`event_ts_ns` on the envelope): a lagging RPC node hands the recorder old
blocks, which it receives, and stamps, late, so by recorder receive time they
would look fresh. Reading block time catches a recorder that has fallen behind
the chain. See [Feed Validity](../architecture/feed-validity.md).

## Where This Lives In Code

| Concern | Location |
|---|---|
| Recorder stamping, archive and live | `crates/market_data/src/onchain/engine.rs` |
| Replay restamping | `crates/market_data/src/replay/receive_time.rs` |
| Live envelope parsing and restamping | `crates/market_data/src/live_consume.rs` |
| Live strategy time | `set_live_now_ns` in `crates/engine/src/market_data_engine.rs`, set per packet and clock tick in `crates/runtime/src/bin/algo_mm_bot.rs` and `algo_mm_bot/live.rs` |
| Feed age | `update_feed_age` in `crates/runtime/src/bin/algo_mm_bot.rs` |
| Per-venue field table, archive format | `crates/market_data/SPEC.md` |

See [Replay vs Live](replay-vs-live.md) for how the two modes share the event
loop, which is a separate question from which clock they run on: that page
covers the ordering of packets against clock events at a given timestamp, this
one covers where the timestamp comes from.
