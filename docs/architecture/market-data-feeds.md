# Market data feeds

How a consumer (replay or live) gets a book, keeps it, and how it goes wrong.
What each venue sends is in [Market Data](../concepts/market-data.md); when a feed may be traded on
is in [Feed Validity](feed-validity.md).

Related: [Market update types](market-update-types.md) (update taxonomy),
[Packet lifecycle](packet-lifecycle.md) (one packet through the Engine),
[Live deployment design](live-deployment-design.md) (subjects, environment
variables, publisher queue).

## Contents

- [Who consumes a feed](#who-consumes-a-feed)
- [Two book models](#two-book-models)
- [Two kinds of snapshot](#two-kinds-of-snapshot)
- [Initializing a feed](#initializing-a-feed)
  - [How each venue seeds](#how-each-venue-seeds)
- [Maintaining a feed](#maintaining-a-feed)
- [When a book goes wrong](#when-a-book-goes-wrong)
- [Not implemented yet](#not-implemented-yet)

## Who consumes a feed

A recorder owns the venue connection, keeps the authoritative book in memory,
and fans out to segments and the live stream (JSON on NATS):

```text
venue / chain
  -> recorder          (authoritative book)
       -> segments (Avro)
       -> NATS  md.<exchange>.<instrument>.<channel>
            -> strategy        MarketDataEngine
            -> viewer          MarketDataEngine
```

- The strategy subscribes to its config's instruments; the viewer subscribes
  to `md.*.*.*` and rebuilds every feed. A browser ladder reads the viewer's
  book over SSE.

## Two book models

| Model | Venues | Maintained by |
| --- | --- | --- |
| Order keyed | Kuru, KURU2, Perpl, Drake, Crystal | `set_order_quantity(price, order_id, qty)` |
| Level | Binance, Bybit, OKX, Lighter, Coinbase, Hyperliquid, Databento, HelloTrade | `set_level_quantity(price, qty)` |

- **Order keyed**: the on-chain venues (`OnchainVenue` in
  `crates/market_data/src/onchain/`). A level holds a list of orders; an
  update names its order; a removal sets that order's quantity to zero. A
  consumer can only remove an order it already knows about.
- **Level**: the venue sends the quantity now resting at a price, and the
  consumer overwrites what it held.

## Two kinds of snapshot

Both arrive as a `BookSnapshot` update. On the live stream a book snapshot carries `"recorder": true` and consumers parse it as a
`RecorderBookSnapshot`.

| | Book snapshot | Venue snapshot |
| --- | --- | --- |
| Produced by | our on-chain recorder, `venue.live_snapshot()` | the venue itself; also the Binance and Bybit recorders' own book images (below) |
| Venues | order-keyed only | level venues |
| Cadence | every round UTC minute, plus when recording starts and when a market joins | per venue; see [What a recorder's listeners receive](../concepts/market-data.md#what-a-recorders-listeners-receive) |
| Purpose | seed and resync a consumer | that venue's normal way of publishing a book |

- The Binance and Bybit recorders' REST snapshots, restart images, and
  minute images all go out as venue snapshots.
- A book snapshot is published **in band**, on the instrument's own subject,
  through the same sink as the block deltas around it
  (`onchain/engine.rs`). NATS keeps per-subject order, so it cannot rewind a
  book. There is no separate snapshot subject on the live path.
- The archive differs: book snapshots go to their own snapshot stream, one
  segment per window, so a replay can seed near any start time.

## Initializing a feed

Incremental updates only describe changes. An order resting before a consumer
connected is never described: its add was missed, and its later cancel is a
no-op.

- An order-keyed feed is only correct once it has applied a book snapshot,
  which carries each level's orders, not just its total.
- `on_book_snapshot` replaces the whole feed rather than merging:

  ```rust
  let mut feed = Feed::from_levels(instrument, snapshot.bids, snapshot.asks);
  self.feeds.insert(feed.instrument().clone(), feed);
  ```

- A consumer that starts mid-minute builds a partial book from deltas until
  the next book snapshot replaces it. Until then the book has only orders
  created since it started: too thin, and usually too wide, because the
  levels nearest the touch are the ones already resting.

### How each venue seeds

| | Venue publishes | Replay | Prod strategy |
| --- | --- | --- | --- |
| **Order-keyed on-chain**<br>Kuru, KURU2, Perpl, Drake, Crystal | Per-order events carrying order ids. Recording derives the book and archives a **snapshot stream, one segment per window, one book snapshot per minute** | Seeds from the **last archived snapshot at or before the replay start**, then applies events after its chain position. Complete from the first packet. Fails open if the snapshot stream is missing for the window: the book starts empty with no signal | A complete book **within 60 seconds**: the first book snapshot seeds the feed and the live runtime ignores the rest |
| **Level, incremental**<br>Coinbase, OKX, Lighter, and Bybit before 2026-10-29 | Absolute level replacements — `(side, price, new_size)`, where `0` removes the level. No order ids and no before-quantity. **One snapshot, sent on subscribe only** | No snapshot to seed from, so the book accumulates by attrition and is valid after `LEVEL_UPDATES_TO_SEED` level updates | Valid after the same count; a quiet market takes longer, and arrives with less depth |
| **Level, diff stream**<br>Binance | Level replacements (`<symbol>@depth@100ms`) sequenced against a REST snapshot. The recorder publishes the snapshot, the diffs, an empty book after a lost diff, and **an image of its whole book every minute** | Seeds from the **newest archived snapshot within 15 minutes before the start**, then applies the events after it. Complete from the first packet | A complete book **within 60 seconds**, or sooner after `LEVEL_UPDATES_TO_SEED` level updates |
| **Level, merged depths**<br>Bybit | `orderbook.1`, `.50`, `.200` and `.1000`, merged by the recorder (see [Bybit's merged book](../concepts/market-data.md#what-a-recorders-listeners-receive)), which publishes the merged book on start, its level changes, and **an image of it every minute** | As Binance. A recording from before 2026-10-29 has no images and builds its book as the incremental row | Valid after `LEVEL_UPDATES_TO_SEED` level updates (as the incremental row, for those older recordings); complete **within 60 seconds** at the next image |
| **Level, snapshot stream**<br>Hyperliquid, Databento, HelloTrade, and Binance's partial stream | A full top-N book on **every** book message — Hyperliquid `l2Book`, HelloTrade `orderbook`, Binance `<symbol>@depth<N>@<interval>`; Databento MBP-1, so top of book only | Every book message replays as a `BookSnapshot`: complete from the first book packet | Complete from the first book message |

**Restarts.** A recorder exits when its WebSocket closes and systemd restarts
it 5 seconds later, so a dropped connection brings a new venue snapshot. On
Coinbase, Lighter, and OKX that is the only time one arrives.

Only the order-keyed and Binance diff-stream rows ever hold a book known to be
complete; the incremental row settles for a proxy (see
[Not yet seeded](feed-validity.md#not-yet-seeded)).

The order-keyed row assumes recording's own book is complete:

- Crystal, Drake, and Perpl can walk the chain for a book when the archive
  has none.
- KURU2 cannot (no per-order view), so a fresh KURU2 archive must start at
  or before the markets' deployment (production `START_BLOCK` 113639000);
  later runs seed from the archive's newest book snapshot. The recorder
  refuses to start empty anywhere later unless `ALLOW_EMPTY_BOOK_START=true`.
- Once per window, on recent blocks, the KURU2 recorder compares its top ten
  levels with the chain's aggregate `getL2Book` and logs any difference,
  which it cannot repair.

## Maintaining a feed

- After seeding, incremental updates maintain the book.
- The feed keeps the book from crossing using whatever evidence the venue
  sends, and the live runtime logs each removal; see
  [Removal of stale orders and levels](market-update-types.md#removal-of-stale-orders-and-levels).
  This limits stale depth but does not recover a missing source event.
- Each envelope carries `publisher_sequence` and `publisher_session_id`. The
  live strategy holds a feed invalid when the sequence skips (see
  [Gapped](feed-validity.md#gapped)); the viewer does not compare them.

## When a book goes wrong

Three things desynchronise a consumer's book from the publisher's:

1. **A dropped message.** Core NATS is at-most-once: a slow consumer, a
   reconnect, or a `nats-server` restart loses messages with no redelivery.
2. **An unparseable envelope.** Counted and skipped (`bad_envelopes` in the
   strategy's status line, a log line in the viewer). The update is lost even
   though it was delivered.
3. **A consumer-side defect.** No transport guarantee helps.

For an order-keyed book, any of these can leave a phantom order resting
forever: the add was applied and the cancel never was.

- **Viewer**: the next book snapshot replaces the feed wholesale, bounding
  the damage to 60 seconds, with no signal that it happened.
- **Live strategy**: ignores book snapshots once a feed is seeded, so nothing
  repairs its book. What it does detect is in
  [Feed Validity](feed-validity.md).

## Not implemented yet

Known gaps, in planned order.

**Level venues never re-seed.** Coinbase, OKX and Lighter publish a venue
snapshot only when their recorder subscribes, so a consumer that joins later
never holds a book it can prove complete. The fix would be a recorder image
on a timer (as Binance and Bybit do) or a snapshot stream; not worth the
overhead yet.

**No resync after a gap.** The live strategy detects a `publisher_sequence`
gap but only holds the feed for 10 seconds; it does not re-seed. A
`publisher_session_id` change (a recorder restart) only restarts the
tracking, so whatever the recorder missed while down is not detected.

**Durable transport: considered, not chosen.** Sequence gaps have measured at zero, the
live path is latency sensitive, and durability would not fix an unparseable
envelope or a consumer defect. Still worthwhile: sizing subscriber socket
buffers and the server's per-connection `max_pending`. Revisit if publisher
and consumer stop sharing a host.
