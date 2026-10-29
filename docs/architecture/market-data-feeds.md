# Market data feeds

How a live consumer gets a book and keeps it correct. This is the layer below
signals, actors, and strategies: everything here happens before a signal sees a
price.

Related pages:

- [Market update types](market-update-types.md) for the update taxonomy and the
  per-venue mapping.
- [Packet lifecycle](packet-lifecycle.md) for how one packet moves through the
  engine once it has arrived.
- [Live deployment design](live-deployment-design.md) for subjects, environment
  variables, and the publisher queue.

## Contents

- [Who consumes a feed](#who-consumes-a-feed)
- [Two book models](#two-book-models)
- [Two kinds of snapshot](#two-kinds-of-snapshot)
- [Initializing a feed](#initializing-a-feed)
- [Maintaining a feed](#maintaining-a-feed)
- [When a book goes wrong](#when-a-book-goes-wrong)
- [Not implemented yet](#not-implemented-yet)
- [Reference measurements](#reference-measurements)

## Who consumes a feed

A recorder owns the venue connection. It maintains the authoritative
book in memory and fans out to two places: segments in the archive, and the
live stream (JSON on NATS).

```text
venue / chain
  -> recorder          (authoritative book)
       -> segments (Avro)
       -> NATS  md.<exchange>.<instrument>.<channel>
            -> strategy        MarketDataEngine
            -> viewer          MarketDataEngine
```

Both live consumers run the same `MarketDataEngine` and rebuild the book
themselves from the same messages. The strategy subscribes to the subjects of the
instruments in its config. The viewer subscribes to `md.*.*.*` and rebuilds every feed.

Nothing downstream of the engine does book maintenance. A browser viewing a
ladder is reading the viewer process's reconstruction over SSE.

## Two book models

The update a venue sends determines how its book is maintained.

| Model | Venues | Maintained by |
| --- | --- | --- |
| Order keyed | Kuru, KURU2, Perpl, Drake, Crystal | `set_order_quantity(price, order_id, qty)` |
| Level | Binance, Bybit, OKX, Lighter, Coinbase, Hyperliquid, Databento, Hellotrade | `set_level_quantity(price, qty)` |

Order-keyed venues are the on-chain ones, built on the shared `OnchainVenue`
engine in `crates/market_data/src/onchain/`. Each resting order is tracked
individually, so a level holds a list of orders rather than one quantity. An
update names the order it changes, and a removal is that order's quantity set
to zero.

Level venues send the quantity now resting at a price. The consumer overwrites
whatever it held for that price. No order identity is involved.

This distinction decides everything below, because an order-keyed consumer can
only remove an order it already knows about.

## Two kinds of snapshot

Both arrive as a `BookSnapshot` update, and they are easy to confuse. They are
not interchangeable. On the live stream a book snapshot carries
`"recorder": true`, and consumers parse it as a `RecorderBookSnapshot`.

| | Book snapshot | Venue snapshot |
| --- | --- | --- |
| Produced by | our on-chain recorder, `venue.live_snapshot()` | the venue itself |
| Venues | order-keyed only | level venues |
| Cadence | every round UTC minute | the venue's own: every book message on Hyperliquid, Databento, and HelloTrade; only on subscribe on Coinbase, OKX, and Lighter. Binance's recorder publishes its REST snapshot on start and after a lost diff, and an image of its book every round UTC minute; Bybit's publishes its merged book whole when it starts and when a depth deeper than 1 restarts, and an image of it every round UTC minute; all as venue snapshots |
| Purpose | seed and resync a consumer | that venue's normal way of publishing a book |

A book snapshot is published **in band**, on the instrument's own subject,
through the same sink as the block deltas around it:

```text
onchain/engine.rs   sink.publish(... book snapshot)
onchain/engine.rs   sink.publish(... block deltas)
```

NATS preserves per-subject ordering, so a book snapshot is correctly
ordered against the deltas either side of it and cannot rewind a book. There is
no separate snapshot subject on the live path. The archive is different: it
writes book snapshots to their own snapshot stream, one segment per window, so
a replay can seed near any start time.

Book snapshots also fire outside the minute boundary, when recording starts
and when a market joins.

## Initializing a feed

Incremental updates only describe *changes*. An order resting before a consumer
connected is never described: its add was missed, and its later cancel is a
no-op against a book that never held it.

So an order-keyed feed is only correct once it has applied a snapshot. A
book snapshot carries each level's orders, not just its total, because a
consumer that rebuilds by `(price, order_id)` cannot maintain a level it only
knows the size of. A venue whose levels are genuinely aggregate publishes them
as before.

`on_book_snapshot` replaces the whole feed rather than merging into it:

```rust
let mut feed = Feed::from_levels(instrument, snapshot.bids, snapshot.asks);
self.feeds.insert(feed.instrument().clone(), feed);
```

A consumer that starts partway through a minute therefore builds up a partial
book from deltas, then has it replaced when the next book snapshot arrives.
During that window the book contains only orders created since the consumer
started: too thin, and usually too wide, because the levels nearest the touch
are the ones that were already resting.

### How each venue seeds

How quickly a feed reaches a complete book, and whether it ever does, depends
on which stream the recorder reads. Each row below is one case.

| | Venue publishes | Replay | Prod strategy |
| --- | --- | --- | --- |
| **Order-keyed on-chain**<br>Kuru, KURU2, Perpl, Drake, Crystal | Per-order events carrying order ids. Recording derives the book and archives a **snapshot stream, one segment per window, one book snapshot per minute** | Seeds from the **last archived snapshot at or before the replay start**, then applies events after that snapshot's chain position. The book is complete from the first packet. Fails open if the snapshot stream is missing for the window: the book then starts empty with no signal that it did | A complete book **within 60 seconds**. Recording publishes a book snapshot at startup, when a market joins, and on every minute boundary; the first one seeds the feed and the live runtime ignores the rest |
| **Level, incremental**<br>Coinbase, OKX, Lighter, and Bybit before 2026-10-29 | Absolute level replacements — `(side, price, new_size)`, where `0` removes the level. No order ids and no before-quantity. **One snapshot, sent on subscribe only** | No snapshot to seed from, so the book accumulates by attrition and is valid after `LEVEL_UPDATES_TO_SEED` level updates. Replay carries neither a `qty_before` nor a level index, as live does | Valid after the same count. On the fixture feeds that is **under a second**; a quiet market takes longer, and arrives with less depth |
| **Level, diff stream**<br>Binance | Absolute level replacements every 100 ms (`<symbol>@depth@100ms`), sequenced by update id against a REST snapshot. The recorder archives and publishes the snapshot, the diffs that continue it, an empty book after a lost diff, and **an image of its whole book every minute** | Seeds from the **newest archived snapshot within 15 minutes before the start**, then applies the events after it. The book is complete from the first packet | A complete book **within 60 seconds**, or sooner after `LEVEL_UPDATES_TO_SEED` level updates |
| **Level, merged depths**<br>Bybit | Each of `orderbook.1`, `.50`, `.200` and `.1000`: a snapshot on subscribe, then absolute level replacements every 10, 20, 100 and 200 ms. The recorder keeps each depth's book and merges them, taking each price from the most recently generated book (by Bybit's `seq`) that reaches it. It archives and publishes the merged book whole when it starts, the level changes each message makes to it, and **an image of it every minute** | Seeds from the **newest archived snapshot within 15 minutes before the start**, then applies the events after it. A recording from before 2026-10-29 seeds only within 15 minutes of a subscribe, and otherwise builds its book as the incremental row | Valid after `LEVEL_UPDATES_TO_SEED` level updates, as the incremental row, since a recording from before 2026-10-29 has no image to wait for. The next image replaces the book, so it is complete **within 60 seconds** |
| **Level, snapshot stream**<br>Hyperliquid, Databento, Hellotrade, and Binance's partial stream | A full top-N book on **every** book message — Hyperliquid `l2Book`, Hellotrade `orderbook`, Binance `<symbol>@depth<N>@<interval>`; Databento MBP-1, so top of book only | Every book message replays as a `BookSnapshot`, so the book is complete from the first book packet. No seeding step is needed | A complete book **within milliseconds**. There is nothing to wait for |

Measured over the 45 minutes covered by the simulation fixtures, which is what
the second and fourth rows look like in practice, on recordings from before
Bybit's recorder merged depths:

| Feed | Book updates | Of which snapshots |
| --- | ---: | ---: |
| `COINBASE.MONUSD` | 5,676 | 0 |
| `BYBIT.MONUSDT` | 36,277 | 0 |
| `BYBIT.MONUSDTP` | 11,158 | 0 |
| `BINANCE.MONUSDTP` | 5,315 | 5,315 |

Only the first and third rows ever hold a book that is known to be complete.
The second settles for a proxy; see [Feed validity](#feed-validity) below.

The first row assumes recording's own book is complete. Crystal, Drake, and
Perpl can walk the chain for one when the archive has nothing. KURU2 cannot: its
contracts have no per-order view, so recording rebuilds the book from events
alone. A fresh KURU2 archive must therefore start at or before the markets'
deployment (production `START_BLOCK` 113639000), where an empty book is the
truth, and every later run seeds from the archive's newest snapshot. The recorder
refuses to start empty anywhere later unless `ALLOW_EMPTY_BOOK_START=true`. Once per
window, on recent blocks, recording compares its top ten levels with the chain's
aggregate `getL2Book` and logs any difference, which it cannot repair.

## Feed validity

A strategy evaluates no Actor and submits no order until every feed in its
config is valid. A feed starts invalid and is seeded by a snapshot, or by
`LEVEL_UPDATES_TO_SEED` level updates for a venue that snapshots only on
subscribe. In live trading it also goes invalid when its data arrives more than
30 seconds old, until data arrives less than 2 seconds old, and for 10 seconds
after its `publisher_sequence` skips. [Feed Validity](feed-validity.md) lists every case, what each
does to open orders, and where validity is reported.

## Maintaining a feed

After seeding, incremental updates maintain the book. The feed also keeps the
book from crossing, from whatever evidence the venue sends: on order-keyed
venues a trade or a resting order removes the orders on the other side that
cross its price, and on level venues a delta removes the levels on the other
side that cross it. The live runtime logs each removal. See
[Removal of stale orders and
levels](market-update-types.md#removal-of-stale-orders-and-levels). That rule
limits stale depth but does not recover a missing source event.

Each envelope carries `publisher_sequence` and `publisher_session_id`. The
live strategy compares each `publisher_sequence` with the furthest one seen for
that instrument and holds the feed invalid when it skips; see
[Gapped](feed-validity.md#gapped). The viewer does not compare them.

## When a book goes wrong

Three things desynchronise a consumer's book from the publisher's:

1. **A dropped message.** Core NATS is at-most-once: a slow consumer, a
   reconnect, or a `nats-server` restart loses messages with no redelivery.
2. **An unparseable envelope.** It is counted and skipped — `bad_envelopes` in
   the strategy's status line, a log line in the viewer. The update is lost
   even though the transport delivered it.
3. **A consumer-side defect.** No transport guarantees help here.

For an order-keyed book, any of these can leave a phantom order resting
forever: the add was applied, and the cancel that would have removed it never
arrived or was never applied.

In the viewer, the next book snapshot replaces the feed wholesale, which bounds
the damage to 60 seconds but produces no signal that it happened. The live
strategy ignores book snapshots once a feed is seeded, so nothing repairs its
book: a dropped message that skips `publisher_sequence` holds the feed invalid
for 10 seconds, and anything else shows only if the book crosses. See
[Feed Validity](feed-validity.md).

## Not implemented yet

These are known gaps, in the order they are planned.

**Level venues never re-seed.** Coinbase, OKX and Lighter publish a
snapshot only when their recorder subscribes, so a consumer that joins
later never holds a book it can prove is complete, only one that has seen
enough level updates to stand in for it. Either the recorder republishes
a snapshot on a timer, as the order-keyed ones do once a minute, or those
venues move to a stream that is itself a snapshot, as Binance's partial-book
depth stream is. Either would let feed validity mean the same thing on every
feed; neither is worth its overhead yet. Bybit's recorder does republish its
book every minute, but its feed still seeds from level updates while its
recordings from before 2026-10-29, which carry no image, are replayed.

**No resync after a gap.** The live strategy detects a `publisher_sequence`
gap but only holds the feed for 10 seconds; it does not re-seed. A
`publisher_session_id` change, when a recorder restarts, only restarts the
tracking, so whatever the recorder missed while down is not detected.

A durable transport was considered and not chosen. Sequence gaps measure at
zero today, the live path is latency sensitive, and a durable transport would
not address an unparseable envelope or a consumer defect. The cheaper transport
work that remains worthwhile is sizing subscriber socket buffers and the
server's per-connection `max_pending`, which address slow-consumer eviction
under burst. That decision should be revisited if the publisher and consumer
stop sharing a host.

## Reference measurements

Taken on the production host, 130 seconds across every `md.>` subject, as a
baseline for the gaps above.

| Measure | Value |
| --- | --- |
| Subjects | 84 |
| Messages | 119,931 (123 MB, ≈0.95 MB/s) |
| Messages carrying `publisher_sequence` | 135,115 |
| Sequence gaps | 0 |
| Session changes | 0 |
| Subjects emitting `BookSnapshot` | 50 |
| Internal snapshots | 22 markets, 2 each (once per minute) |
| Binance snapshots | up to 10/s per market, ~95% of all snapshot messages |

Dominant update types over the window: `BookDelta` 648,275, `Trade` 38,958,
`BookSnapshot` 10,660, `KuruAddOrder` 3,445, `KuruCancelOrder` 3,434.
