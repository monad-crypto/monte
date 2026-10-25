# Market update types

The implemented types live in
[market_data.rs](../../crates/engine/src/market_data.rs).
This page describes the current payload model.

## Packet and update

`MarketDataPacket` contains ordered updates for an instrument and timestamp.
`MarketDataUpdate` contains a common header and a typed payload.
The header carries source provenance when the parser provides it.

The payload hierarchy is:

```text
MarketDataUpdatePayload
  Snapshot
    BookSnapshot
  Level
    BookUpdate
    MultiLevelBookUpdate
  Order
    Add: Kuru, Drake, or generic OrderBookUpdate (Crystal and KURU2 use generic)
    Change: Drake or generic OrderBookUpdate (Crystal and KURU2 use generic)
    Cancel: Kuru, Drake, or generic OrderBookUpdate (Crystal and KURU2 use generic)
  TradeOrder
    Kuru
    Kuru2
    Perpl
    Drake
    Crystal
  PublicTrade
    TradeUpdate
  AccountTrade
    TradeUpdate
  OrderLifecycle
    no variants yet
```

`OrderLifecycle` is an empty enum.
It does not expose every archived venue lifecycle event to the strategy engine.

## Shared book types

| Type | Meaning |
| --- | --- |
| `BookSnapshot` | Replace the book with the supplied levels and orders. |
| `BookUpdate` | Set the aggregate quantity at one side and price. |
| `MultiLevelBookUpdate` | Apply a batch of aggregate level changes. |
| `OrderBookUpdate` | Change one order and the affected aggregate level. |

`OrderBookUpdate` adds an order ID and remaining order quantity.
It can include the previous order location and queue sequence.
A plain `BookUpdate` does not contain order-level fields.

The engine applies all levels in a batch before the batch callback.
A multi-level source update produces one callback.
It does not produce one signal callback for each changed level.

## Trades

Normalized `TradeUpdate.side` means aggressor side.
A buy consumes resting asks.
A sell consumes resting bids.

Coinbase archives preserve the source maker side.
Its replay normalizer converts that side to aggressor side.
The live publisher uses the same convention.
HelloTrade and unknown-side Databento records require direction inference.
See [Live recording setup](../../crates/market_data/RECORDER_SETUP.md).

A `TradeOrderUpdate` carries both a book mutation and a trade.
Kuru, KURU2, Perpl, Drake, and Crystal use typed variants for these combined events.
Consumers can inspect the shared book or trade view without duplicating the event.

## Source fields

The header records the source exchange and event type.
It can also contain receive time, writer sequence, source sequence, and message ID.
Typed venue payloads preserve additional fields where implemented.
These can include raw prices, raw sizes, owner IDs, and chain attributes.

Do not infer a payload field from a proposed class hierarchy.
Use the Rust type and the venue Avro schema as the field references.
See [Storage and replay specification](../../crates/market_data/SPEC.md).

## Venue mapping

| Source | Engine behavior |
| --- | --- |
| Aggregate book snapshot | Replace the supplied book. |
| Aggregate level batch | Apply all changes, then dispatch one batch callback. |
| Hyperliquid BBO | In replay, correct the top of the current aggregate book. The live stream carries it as a status update with no book change. |
| Kuru creation or cancellation | Apply a typed order update. |
| Kuru trade | Apply a combined order and trade update. |
| Perpl placement, change, cancellation, or expiry | Apply an order-level mutation with source metadata. |
| Perpl maker fill | Apply a combined order and trade update. |
| Drake order events | Apply typed order mutations and combined fills. |
| Crystal `OrdersUpdated` entry | Apply an order place, cancel, or decrease. |
| Crystal `Fill` | Apply a combined order and trade update. |
| KURU2 live or non-live book record | Apply an order place or removal. |
| KURU2 active trade record | Apply a combined order and trade update. |
| KURU2 passive trade record | Apply a public trade only. |
| KURU2 `PassiveBandUpdated` | Apply an order place, change, or removal on a synthetic passive order. |

Crystal decodes order-by-order events from `OrdersUpdated` and `Fill` logs
(each carries the maker order id) and seeds replay from per-order snapshots built
by walking the contract's FIFO order queues; the aggregate `Trade` log is dropped
in favor of per-`Fill` trades.
KURU2 decodes the packed `BookUpdatesPacked` and `TradesPacked` records and
`PassiveBandUpdated` logs. An active trade record carries the maker order's
remaining size, so it reduces that order; a zero remainder removes the whole
order, dust included. Its `TradeOrderUpdate::Kuru2` also carries the trade id,
maker and taker account ids, and the maker fee. Passive-band depth is shown as
one synthetic order per band and side, `passive-bid-<lowPrice>` and
`passive-ask-<lowPrice>`, recomputed from each band update, so a passive fill
only prints the trade. `minSizeAfterBlock` stale-size caps are not modelled.
Perpl lifecycle records can provide reconstruction context without becoming public trades.

## Removal of stale orders and levels

No venue publishes a book that crosses, so anything resting through the other
side is something a consumer missed the removal of. Both venue kinds repair
that, from the evidence each one actually sends: an order-by-order venue from
trades and resting orders, a level venue from its own level deltas.

### From orders and trades, on order-by-order venues

On an order-by-order venue (Kuru, KURU2, Perpl, Drake, Crystal), a trade or a
resting order proves that no order crossing its price is still on the book,
since the venue would have matched it. Every consumer's feed removes those
orders as it applies the update (`Feed::remove_stale_orders`, called from
`MarketDataEngine`), so signal sampling, simulation, and live trading remove
the same orders:

| Update at price P | Remove |
| --- | --- |
| Trade | Bids above P and asks below P |
| An ask left resting (placed, moved, resized, or partly filled) | Bids above P |
| A bid left resting | Asks below P |

For a fill that carries its maker's book change, P is the maker's resting
price rather than the print: a Perpl fill can print below the bid it fills, and
judging by the print would remove the maker's own order. A bare trade has only
its print. Comparisons are strict, so orders at P stay and a locked book is left
alone. A
cancel or a full fill leaves nothing resting and removes nothing. A fill's trade
price is applied with the maker's book change, so the book cycle for the fill
already shows the repaired book. A trade without a book change (a KURU2 passive
fill, or a fill on an order the recorder does not know) that removes stale
orders is followed by a synthetic book cycle carrying that removal. A synthetic
book cycle only ever follows a trade that changed the book.

No update is published for a removal; each consumer works it out from the same
updates. The live runtime prints each removal and writes it to the strategy log
as a `WARN` line, which the viewer's log pane shows (and "Errors only" keeps):

```text
feed KURU.MONUSDC removed 1 stale bid (20 at 0.0215) crossed by a trade at 0.0213
```

### From level deltas, on level venues

A level venue (Binance, Bybit, OKX, Coinbase, Lighter, Databento, Hyperliquid,
HelloTrade) sends an absolute quantity per price and never a crossing book, so
a delta that leaves a level resting proves the other side does not rest through
it:

| Delta leaving a level resting at price P | Remove |
| --- | --- |
| An ask | Bid levels above P |
| A bid | Ask levels below P |

Comparisons are strict, so a locked book is left alone, and a delta that leaves
its level empty proves nothing.

A batch of levels is one venue message, and the venue's own book does not
cross, so the levels in it are consistent with each other: a batch that raises
a bid through an ask carries that ask's removal too. The batch is applied in
full and only then judged, so the venue's own removal clears the crossing and
this rule is left for what the batch cannot explain — a level whose removal
never arrived. That also makes the result independent of the order the venue
listed the changes in, and keeps a routine move of the market from being
reported as a missed removal. Whether a level rests is read back from the book
rather than from the delta, since a later delta in the same batch may have
emptied a level an earlier one filled.

Evidence only ever comes from a level the batch itself rests, so a stale level
never removes a fresh one: whichever way the market moved, what goes is the
level the move left behind. The exception is a batch whose own levels cross,
which no venue sends and which says both sides at once. Removing on it would
take the levels the batch just rested: everything on the other side from the
touch up to the crossing price, and the whole side where nothing on it sits
beyond that price. What was left would no longer cross, so the
[crossed-book hold](feed-validity.md#crossed) would not catch it either, and
the book would look healthy with its levels nearest the touch gone — which is
where a strategy prices. Such a batch is applied and then left alone, so the
book stays crossed and that hold does catch it.

`Feed::apply_book_update_uncrossed` and
`Feed::apply_multi_level_book_update_uncrossed` apply the rule, from the same
`CrossingEvidence` the order rule uses, and the removal is logged the same way,
naming levels rather than orders:

```text
feed COINBASE.BTCUSD removed 1 stale bid level (0.026 at 81453.3) crossed by an ask resting at 81440.69
```

This is what repairs a level book that missed a removal. Without it the book
stays crossed until the venue happens to touch that price again, which for a
level it only ever removes is never: Coinbase sends no periodic snapshot, so
the [crossed-book hold](feed-validity.md#crossed) would hold the feed invalid
indefinitely. Whole levels go, not orders, since an aggregate level names none.

A trade on a level venue still proves nothing about which side is stale, and a
book a snapshot seeds crossed is still left to the crossed-book hold.

Every order-by-order recorder applies the same rule to the book it snapshots
and checkpoints, so a book snapshot does not restore an order its consumers
removed. Each recorder's book implements `RecorderBook`
(`crates/market_data/src/stale_orders.rs`), and the recorder removes the orders
an event's own updates prove stale, using `MarketDataUpdate::crossing_evidence`,
the helper the engine uses too. It does this while catching up as well as while
recording, so a book rebuilt on restart matches, and it logs each removal:

```text
KURU2.MONUSDC: removed 1 stale order crossed by a trade at 0.0213
```

Kuru takes its evidence from each decoded event before the event is applied,
and KURU2 and Crystal remove inside the book that replay shares. A KURU2
passive band is not removed: one on-chain band state gives its depth on both
sides and each band update replaces it whole, so a consumer's feed may drop
that depth until the band's next update restores it. A Perpl order removed this
way is remembered like an expired one, so a later change request naming it
still finds its side.

Existing archives and statistics do not change automatically. The rule limits
stale depth but does not recover missing source events.

`tests/test_kuru_stale_orders_signal_sampling.py` covers the known Kuru
regression.

## Consumer callbacks

Use [Packet lifecycle](packet-lifecycle.md) for callback order.
Synthetic book callbacks from leading-trade correction have no source update.
Consumers must check `is_synthetic` before reading the optional source payload.
