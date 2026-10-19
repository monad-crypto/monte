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

A capture service owns the exchange connection. It maintains the authoritative
book in memory and fans out to two places: Avro archive files, and live JSON on
NATS.

```text
exchange / chain
  -> capture service          (authoritative book)
       -> Avro archive files
       -> NATS  md.<exchange>.<instrument>.<channel>
            -> strategy        MarketDataEngine
            -> viewer          MarketDataEngine
```

Both live consumers run the same `MarketDataEngine` and rebuild the book
themselves from the same messages. The strategy subscribes to the subjects its
feeds need. The viewer subscribes to `md.*.*.*` and rebuilds every feed.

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
not interchangeable.

| | Internal snapshot | Exchange snapshot |
| --- | --- | --- |
| Produced by | our capture engine, `venue.live_snapshot()` | the exchange itself |
| Venues | order-keyed only | level venues |
| Cadence | every round UTC minute | the venue's own; Binance partial depth ~10/s, Bybit and OKX on subscribe |
| Purpose | seed and resync a consumer | that venue's normal way of publishing a book |

An internal snapshot is published **in band**, on the market's own subject,
through the same sink as the block deltas around it:

```text
onchain/engine.rs   sink.publish(... internal snapshot)
onchain/engine.rs   sink.publish(... block deltas)
```

NATS preserves per-subject ordering, so an internal snapshot is correctly
ordered against the deltas either side of it and cannot rewind a book. There is
no separate snapshot subject on the live path. The archive is different: it
writes snapshots to their own dataset, one file per window, so a replay can
seed near any start time.

Internal snapshots also fire outside the minute boundary, when capture starts
and when a market joins.

## Initializing a feed

Incremental updates only describe *changes*. An order resting before a consumer
connected is never described: its add was missed, and its later cancel is a
no-op against a book that never held it.

So an order-keyed feed is only correct once it has applied a snapshot. An
internal snapshot carries each level's orders, not just its total, because a
consumer that rebuilds by `(price, order_id)` cannot maintain a level it only
knows the size of. A venue whose levels are genuinely aggregate publishes them
as before.

`on_book_snapshot` replaces the whole feed rather than merging into it:

```rust
let mut feed = Feed::from_levels(instrument, snapshot.bids, snapshot.asks);
self.feeds.insert(feed.instrument().clone(), feed);
```

A consumer that starts partway through a minute therefore builds up a partial
book from deltas, then has it replaced when the next internal snapshot arrives.
During that window the book contains only orders created since the consumer
started: too thin, and usually too wide, because the levels nearest the touch
are the ones that were already resting.

### How each venue seeds

How quickly a feed reaches a complete book, and whether it ever does, depends
on which stream the capture service reads. There are three cases.

| | Exchange publishes | Replay | Prod strategy |
| --- | --- | --- | --- |
| **Order-keyed on-chain**<br>Kuru, KURU2, Perpl, Drake, Crystal | Per-order events carrying order ids. Capture derives the book and archives a **snapshot stream, one file per window, one snapshot per minute** | Seeds from the **last archived snapshot at or before the replay start**, then applies events after that snapshot's chain position. The book is complete from the first packet. Fails open if the snapshot stream is missing for the window: the book then starts empty with no signal that it did | A complete book **within 60 seconds**. Capture publishes an internal snapshot at startup, when a market joins, and on every minute boundary, and each replaces the feed wholesale |
| **Level, incremental**<br>Coinbase, Bybit, OKX, Lighter | Absolute level replacements — `(side, price, new_size)`, where `0` removes the level. No order ids and no before-quantity. **One snapshot, sent on subscribe only** | No snapshot to seed from, so the book accumulates by attrition and is valid after `LEVEL_UPDATES_TO_SEED` level updates. `qty_before` and the level index are synthesized by the replay reader, not sent by the venue | Valid after the same count. On the fixture feeds that is **under a second**; a quiet market takes longer, and arrives with less depth |
| **Level, snapshot stream**<br>Binance, Hyperliquid, Databento | A full top-N book on **every** book message — Binance `<symbol>@depth<N>@<interval>`, Hyperliquid `l2Book`, Databento MBP-10 | Every book message replays as a `BookSnapshot`, so the book is complete from the first book packet. No seeding step is needed | A complete book **within milliseconds**. There is nothing to wait for |

Measured over the 45 minutes covered by the simulation fixtures, which is what
the second and third rows look like in practice:

| Feed | Book updates | Of which snapshots |
| --- | ---: | ---: |
| `COINBASE.MONUSD` | 5,676 | 0 |
| `BYBIT.MONUSDT` | 36,277 | 0 |
| `BYBIT.MONUSDTP` | 11,158 | 0 |
| `BINANCE.MONUSDTP` | 5,315 | 5,315 |

Only the first and third rows ever hold a book that is known to be complete.
The second settles for a proxy; see [Feed validity](#feed-validity) below.

The first row assumes capture's own book is complete. Crystal and Drake can
walk the chain for one when the archive has nothing. KURU2 cannot: its
contracts have no per-order view, so capture rebuilds the book from events
alone. A fresh KURU2 archive must therefore start at or before the markets'
deployment (production `START_BLOCK` 113639000), where an empty book is the
truth, and every later run seeds from the archive's newest snapshot. The writer
refuses to start empty anywhere later unless `ALLOW_EMPTY_BOOK_START=true`. Once per
window, on recent blocks, capture compares its top ten levels with the chain's
aggregate `getL2Book` and logs any difference, which it cannot repair.

## Feed validity

A strategy evaluates no Actor and submits no order until every feed in its
config is valid. A book built from a handful of deltas is missing whatever was
already resting when the consumer connected, which is the depth nearest the
touch, so it is too thin and usually too wide: a quote priced from it sits at a
price that is not the touch, and a fair value read off it is wrong in the same
way. The cycle that releases the hold evaluates every Actor rather than waiting
for a Signal to move, which a quiet reference feed need not do soon.

A feed starts invalid and becomes valid in one of two ways. A snapshot settles
it outright, because it carries the whole book. Failing that,
`LEVEL_UPDATES_TO_SEED` level updates do, which is how a feed from a venue that
snapshots only on subscribe becomes valid at all: a level update names an
absolute quantity at a price, so applying enough of them fills in the book
around the touch, where they land. `Feed::is_valid` reports the result;
`Feed::has_book_data` only says the book is not empty, which a single delta
also achieves.

The count is a measure of activity rather than of completeness. A quiet market
takes longer to reach it and arrives with less depth, and no count proves the
far side of the book is there. It is a proxy, taken over republishing snapshots
from the level capture services, which would mean each of them maintaining a
book it needs for nothing else. An order-keyed feed is not covered by it: its
updates are keyed by order rather than by level, and its venue publishes an
internal snapshot every minute, so it has one to wait for.

Per-feed validity is published in the strategy status payload, as `feeds_valid`
and a `feeds` list, so an operator can see which feed is holding a start. The
live loop names the feeds it is waiting on in its status line and logs the
point the last one seeds. The viewer marks an unseeded ladder rather than
showing it as a thin book, and badges a held strategy `unseeded`.

A historical replay holds a strategy the same way, so a simulation starts
trading where the live one would. A run whose feed never seeds fails rather
than reporting a flat, empty result: either the window is too quiet to reach
the count, or an order-keyed feed's archived snapshot stream does not cover it.

## Maintaining a feed

After seeding, incremental updates maintain the book. For order-keyed venues
the parser also actively prevents the book from crossing: before a trade or an
order creation it removes conflicting resting orders, emitting an explicit
removal for each. See
[Removal of stale Kuru orders](market-update-types.md#removal-of-stale-kuru-orders).
That rule limits stale depth but does not recover a missing source event.

Each envelope carries `publisher_sequence` and `publisher_session_id`. Both are
parsed and stored. Neither is currently compared against the previous value —
see below.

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

Today the only thing that repairs this is the next internal snapshot replacing
the feed wholesale, which bounds the damage to 60 seconds but produces no
signal that it happened.

## Not implemented yet

These are known gaps, in the order they are planned.

**Level venues never re-seed.** Coinbase, Bybit, OKX and Lighter publish a
snapshot only when their capture service subscribes, so a consumer that joins
later never holds a book it can prove is complete, only one that has seen
enough level updates to stand in for it. Either the capture service republishes
a snapshot on a timer, as the order-keyed ones do once a minute, or those
venues move to a stream that is itself a snapshot, as Binance's partial-book
depth stream is. Either would let feed validity mean the same thing on every
feed; neither is worth its overhead yet.

**No gap detection.** Nothing compares `publisher_sequence` to the previous
value, or reacts to a `publisher_session_id` change when a capture service
restarts. A gap or a session change should invalidate the feed, which then
becomes valid again on the next snapshot. This is what makes divergence visible
instead of silent, and it is a prerequisite for a consumer ignoring internal
snapshots after the first one.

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
