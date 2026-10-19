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
| Order keyed | Kuru, Perpl, Drake, Crystal | `set_order_quantity(price, order_id, qty)` |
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

So an order-keyed feed is only correct once it has applied a snapshot.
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

Level feeds seed much faster, because their normal updates are snapshots or are
preceded by one on subscribe.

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

**Internal snapshots lose their order ids.** The live publisher collapses each
level to price and quantity, dropping the per-order list that the order-keyed
consumer needs:

```rust
fn live_book_level_from_feed_level(level: &FeedBookLevel) -> LiveBookLevel {
    LiveBookLevel::new(level.price, level.quantity())   // orders dropped
}
```

The consumer rebuilds the level as one anonymous order, and the first
order-keyed update at that price discards it. Measured against the real
`BuyBook`, a seeded level of `10.0` becomes `2` after one add and `0` after one
cancel. Activity concentrates near the touch, so the seeded depth is lost first
where it matters most. The archive path is unaffected; it keeps order ids all
the way into Avro. Until this is fixed, an internal snapshot only partly seeds
a consumer.

**No feed validity.** `Feed::has_book_data` returns true as soon as either side
has one level, so a partial book is indistinguishable from a seeded one. A feed
should start invalid and become valid when it applies a snapshot. A strategy
should not run until all of its feeds are valid, and per-feed validity should
appear in the strategy status payload so an operator can see which feed is
holding a start. The viewer should render an unseeded ladder as invalid rather
than as a thin book.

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
