# Feed Validity

A strategy prices only against feeds it can trust. Every feed in its config is
either valid or invalid, and while any feed is invalid the strategy evaluates no
Actor and submits no order. This page lists every way a feed can be invalid,
what happens while it is, and what makes it valid again. For how each venue's
book is built in the first place, see
[Market Data Feeds](market-data-feeds.md).

## Contents

- [What invalid means](#what-invalid-means)
- [The cases](#the-cases)
  - [Not yet seeded](#not-yet-seeded)
  - [Stale](#stale)
  - [Crossed](#crossed)
  - [Gapped](#gapped)
- [Where validity shows](#where-validity-shows)
- [What does not make a feed invalid](#what-does-not-make-a-feed-invalid)

## What invalid means

While any feed in a strategy's config is invalid:

- No Actor is evaluated, so no new order is submitted, modified, or cancelled by
  an Actor.
- PnL is still marked, so an operator sees a position carried in.
- The strategy keeps its mode. When every feed is valid again, the first cycle
  evaluates every Actor rather than waiting for a Signal to move, so the
  strategy quotes straight away.

Orders already resting are left alone for an unseeded feed, since a strategy
has none before its feeds first seed. A stale, crossed, or gapped feed cancels
them; see [Stale](#stale), [Crossed](#crossed), and [Gapped](#gapped).

Once every feed has been valid, a feed going invalid also changes what order
events do. An event no longer wakes the order's Actor, so a cancel or fill
cannot prompt a requote; instead the strategy cancels every order it can. That
covers a submit acknowledged after the feed went invalid, which a venue that
cancels by venue order ID could not cancel before.

`MarketDataEngine::feed_is_valid` is the one place that decides: a feed is valid
when it is seeded, not stale, not gapped, and not crossed.

## The cases

| Case | Applies to | Becomes invalid when | Becomes valid when | Open orders |
| --- | --- | --- | --- | --- |
| [Not yet seeded](#not-yet-seeded) | Live and replay | At startup, always | A snapshot arrives, or 30 level updates do | None yet |
| [Stale](#stale) | Live only | Data arrives more than 30 s old | Data arrives less than 2 s old | Cancelled |
| [Crossed](#crossed) | Live and replay | Its best bid is above its best ask | An update uncrosses it | Cancelled |
| [Gapped](#gapped) | Live only | Its publisher sequence skips | 10 s later | Cancelled |

### Not yet seeded

Every feed starts invalid. A book built from a few deltas lacks whatever was
already resting when the consumer connected, which is the depth nearest the
touch, so it is too thin and usually too wide.

A feed becomes valid in one of two ways. It is not a latch: an empty snapshot
unseeds it again, as below.

- **A snapshot.** It replaces the book outright, however deep the
  subscription reaches: Databento's is the best bid and ask alone. This is a
  venue snapshot (Hyperliquid, Databento, and HelloTrade send every book
  update as one; Binance's recorder publishes its REST snapshot, and an image
  of its book every minute; Bybit's publishes its merged book whole when it
  starts, and an image of it every minute), or a
  recorder's book
  snapshot for an order-by-order venue (Kuru, KURU2, Perpl, Drake, Crystal).
  Those recorders publish one at startup, when a market joins, and every
  minute, so a live strategy waits up to about a minute. After seeding, the
  live runtime ignores a recorder's later book snapshots. Venue snapshots are
  always applied.
- **`LEVEL_UPDATES_TO_SEED` (30) level updates**, for venues that send a
  snapshot only on subscribe (Coinbase, OKX, Lighter), and only those, plus
  Bybit: its recorder has sent an image every minute since 2026-10-29, but a
  replay of an older recording would wait for one that never comes.
  A venue that sends whole books of its own has one coming within the minute,
  so its feed waits rather than pricing against the levels that happen to have
  moved since the consumer connected; Binance's diff-depth stream sends level
  updates and book images both, and seeds only from the images
  (`SourceExchange::feed_waits_for_a_snapshot`). A level update
  names an absolute quantity at a price, so enough of them fill in the book
  around the touch. This measures activity, not completeness: a quiet market
  takes longer and arrives with less depth. Order updates from an
  order-by-order venue never count; those feeds wait for a book snapshot.

A snapshot carrying no levels on either side is the exception: it says the
recorder has lost the book rather than that the book is empty, so it leaves
the feed unseeded, and the next snapshot with levels seeds it again. The
Binance diff-depth recorder sends one when a diff goes missing, and sends
nothing further for that market until a REST snapshot bridges the diffs it is
buffering, so the feed stays invalid for exactly as long as the book is
unknown. A one-sided book is still a book, and seeds.

Replay holds a strategy the same way, seeding from the newest archived book
snapshot at or before the start. A run whose feed never seeds fails rather
than reporting a flat result.

### Stale

Live only. A feed goes stale when an update arrives more than 30 seconds old,
measured as wall clock minus the time its data describes: the time the
recorder received the message, which is the update's timestamp, or, for an
on-chain venue, the block time the envelope carries. On-chain updates run on
receive time too, but a block's data is as old as the block: a recorder fed
old blocks by a lagging RPC node receives them late, so only the block time
shows them old. The age covers both a recorder that has fallen behind the
chain and a backlog between the recorder and the strategy. See
[Timestamps](../concepts/timestamps.md) for why ordering and age read
different clocks here.

When a feed goes stale, the live runtime:

1. marks the feed invalid, so no Actor runs;
2. cancels every open order of the strategy, recorded with action trigger
   `stale_feed`, because quotes left resting were priced from data the strategy
   can no longer see;
3. logs `live feed <instrument> stale: data arrived <age>s old ...` and writes
   the same as an error to the strategy log.

The stale update is still applied to the book, so the book keeps catching up.
The feed is valid again only once an update arrives less than 2 seconds old,
not as soon as one is back under 30 seconds: a recorder working through a
backlog crosses 30 seconds on its way down, and quoting then would price
against data still most of 30 seconds behind. Two seconds rather than less
because an on-chain venue's block time is in whole seconds and its recorder
publishes finalized blocks (about 0.65 s after proposal), so its data arrives
up to about 2 seconds old even when caught up. Becoming fresh logs `live feed
<instrument> fresh again: data arrived <age>s old (under 2s)` and writes the
same as info to the strategy log, and the strategy requotes in the mode it was
in.

Only arriving data is measured. A market with no activity sends nothing, so it
never goes stale; see
[What does not make a feed invalid](#what-does-not-make-a-feed-invalid).

The limits are `STALE_FEED_AGE_NS` and `FRESH_FEED_AGE_NS` in `algo_mm_bot`.
Shadow live applies the same rule.

### Crossed

Live and replay. A feed is crossed while its best bid is above its best ask, as
the strategy's own book sees it after a packet. No venue's book can cross, so a
crossed book is missing an update or holds one it should not, and its prices
cannot be quoted against. A locked book, with the best bid equal to the best
ask, is not crossed.

When one of a strategy's feeds becomes crossed, the strategy:

1. treats the feed as invalid, so no Actor runs;
2. cancels every open order, recorded with action trigger `crossed_book`;
3. in live and shadow, logs `live feed <instrument> crossed at
   publisher_sequence <sequence>, publisher_session_id <session>: best bid
   <bid> above best ask <ask>; ...` and writes the same as an error to the
   strategy log. Those name the live envelope whose updates crossed the book,
   as the envelope itself names them, so the message that did it can be found
   on the live stream or in the archive, where the recorder writes the same
   counter as `sequenceNumber`. The sequence counts from zero per publisher
   session and so names an envelope only together with the session; two
   crossings whose sessions differ came from different recorder processes.
   Either is left out when the envelope did not carry it, and both are left out
   in replay, which has no envelopes.

Updates keep being applied. The feed is valid again as soon as an update leaves
it uncrossed, which logs `live feed <instrument> uncrossed at
publisher_sequence <sequence>, publisher_session_id <session>` and writes the
same as info to the strategy log, and the strategy requotes in the mode it was
in. The uncrossed line names its envelope the same way the crossed line does,
so the pair brackets the envelopes to read back: the one that broke the book,
and the one that happened to correct it.

A feed rarely gets here, because both venue kinds uncross themselves as the
update is applied, which logs a `WARN` line (see [Removal of stale orders and
levels](market-update-types.md#removal-of-stale-orders-and-levels)). An
order-by-order feed removes the orders a trade or a resting order crosses; a
level feed removes the levels a delta crosses. Either way the book uncrosses in
the same update that would have crossed it.

What still reaches the hold is a trade on a level venue, which names no level
and so proves nothing; a level batch whose own levels cross, which says both
sides at once and so leaves neither to trust, and is deliberately applied and
left crossed for this hold; and a book a snapshot seeds crossed. Such a book
stays crossed until an update happens to correct it, since the live runtime
does not resync from recorder snapshots after seeding.

### Gapped

Live only. Every recorder numbers the envelopes it publishes for an instrument
from zero, one up per envelope, in `publisher_sequence`. The live stream is
Core NATS, which is best effort and never redelivers, so a sequence that skips
means messages were dropped between the recorder and the strategy. The book is
then missing an update, and nothing resyncs it: the live runtime does not
re-seed from recorder snapshots once a feed is seeded.

When a strategy's feed skips a sequence, the strategy:

1. treats the feed as invalid, so no Actor runs;
2. cancels every open order, recorded with action trigger `feed_gap`;
3. logs `live feed <instrument> lost <n> messages: publisher_sequence went from
   <last> to <seen> on publisher_session_id <session>; ...` and writes the same
   as an error to the strategy log.

Updates keep being applied. The feed is valid again 10 seconds later, which
logs `live feed <instrument> valid again after its 10s hold for lost messages`
and writes the same as info to the strategy log, and the strategy requotes in
the mode it was in, in a cycle of its own (action trigger `feed_hold_released`)
once no packet is waiting, rather than at the next packet. The hold is a wait, not a repair: most gaps are one message
in a busy book, which later updates to the same levels supersede, and a book
still wrong after the hold shows up as [crossed](#crossed) or [stale](#stale).
What a gap leaves behind is a level whose removal was lost, and the next update
that crosses it drops it (see [Removal of stale orders and
levels](market-update-types.md#removal-of-stale-orders-and-levels)); the hold
buys time for that to happen before the strategy prices against it. A gap that
lands while a feed is already held is logged in its own right and pushes the
hold out from when it arrived.

The hold runs on the live loop's own clock rather than on arriving data, so a
feed that goes quiet right after its gap still comes back on time: the loop
wakes when the hold runs out. The limit is
`FEED_GAP_HOLD_NS` in `algo_mm_bot`, and shadow live applies the same rule.

The sequence is counted on the envelope rather than on the packet it produces.
An envelope whose updates normalize to nothing a strategy applies carries no
packet at all — a Hyperliquid `bbo` becomes a status update with no book
change — and still consumed a sequence, so the runtime takes every envelope
and the packet is only what it may apply afterwards.

This holds every recorder to publishing each number it takes. A recorder that
numbers a message and then does not publish it leaves a hole that reads here
as a loss, so a message with nothing to normalize — a HelloTrade instrument
or snapshot boundary, a Databento trade whose side cannot be inferred — is
published as an envelope with no updates rather than skipped.

This is venue-agnostic: every recorder numbers its envelopes the same way, so
one check covers every feed a strategy reads. Two things are deliberately not
gaps. A sequence at or below the furthest one seen is a repeat or a
reordering, which loses nothing. A changed `publisher_session_id` is a recorder
that restarted and began numbering again, which only restarts the tracking;
see [What does not make a feed invalid](#what-does-not-make-a-feed-invalid).

## Where validity shows

- **Strategy status** (`strategy.<id>.status`): `feeds_valid`, and a `feeds`
  list with `valid`, `stale`, `crossed`, and `gapped` per instrument.
- **Viewer**: a held strategy is badged `crossed`, `stale`, `gapped`, or
  `unseeded`, naming the feeds holding it; an unseeded ladder is marked rather
  than shown as a thin book.
- **Strategy log** (the viewer's log pane and the strategy log file): going
  stale or crossed is an `ERROR` line, becoming fresh or uncrossed an `INFO`
  line, and a feed removing stale orders a `WARN` line. "Errors only" hides the
  `INFO` lines.
- **Live loop** (stdout, so journald): the status line names every invalid feed
  in `waiting_for_feeds`; the first full seeding, going stale or crossed, and
  recovering are logged.

## What does not make a feed invalid

These leave a feed valid even though its book may be wrong or old. Each is a
known gap.

- **A recorder that stops publishing.** Recorders send no heartbeat, so silence
  from a dead recorder looks the same as a quiet market. Only data that does
  arrive is checked for age.
- **A missed message the sequence does not show.** Live market data travels
  over Core NATS, which can drop messages. A drop that skips
  `publisher_sequence` is caught; see [Gapped](#gapped). A recorder that
  restarts drops whatever arrived while it was down without skipping a
  sequence, because the new session numbers from zero again, and is not caught.
  Venues that snapshot on subscribe repair themselves there, since the restart
  resubscribes; an order-by-order venue does not, because the live runtime
  ignores recorder book snapshots once a feed is seeded. Nor is a drop between
  the venue and the recorder caught: no recorder checks the venue's own
  sequence.
- **A wrong book that is not crossed.** A recorder that misparses an event, a
  KURU2 recorder whose book differs from the chain's (it logs the difference
  once per window but cannot repair it), or a missed message produces data that
  is fresh and wrong. Past the 10 s hold a gap buys, only a wrong book that
  crosses is caught, and a level or order it crosses is then dropped rather
  than held against.
