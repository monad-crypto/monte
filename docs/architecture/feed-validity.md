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
has none before its feeds first seed. A stale or crossed feed cancels them; see
[Stale](#stale) and [Crossed](#crossed).

Once every feed has been valid, a feed going invalid also changes what order
events do. An event no longer wakes the order's Actor, so a cancel or fill
cannot prompt a requote; instead the strategy cancels every order it can. That
covers a submit acknowledged after the feed went invalid, which a venue that
cancels by venue order ID could not cancel before.

`MarketDataEngine::feed_is_valid` is the one place that decides: a feed is valid
when it is seeded, not stale, and not crossed.

## The cases

| Case | Applies to | Becomes invalid when | Becomes valid when | Open orders |
| --- | --- | --- | --- | --- |
| [Not yet seeded](#not-yet-seeded) | Live and replay | At startup, always | A snapshot arrives, or 30 level updates do | None yet |
| [Stale](#stale) | Live only | Data arrives more than 30 s old | Data arrives less than 2 s old | Cancelled |
| [Crossed](#crossed) | Live and replay | Its best bid is above its best ask | An update uncrosses it | Cancelled |

### Not yet seeded

Every feed starts invalid. A book built from a few deltas lacks whatever was
already resting when the consumer connected, which is the depth nearest the
touch, so it is too thin and usually too wide.

A feed becomes valid, once, in one of two ways:

- **A snapshot.** It carries the whole book. This is a venue snapshot
  (Binance, Hyperliquid, and Databento send every book update as one), or a
  recorder's book
  snapshot for an order-by-order venue (Kuru, KURU2, Perpl, Drake, Crystal).
  Those recorders publish one at startup, when a market joins, and every
  minute, so a live strategy waits up to about a minute. After seeding, the
  live runtime ignores a recorder's later book snapshots. Venue snapshots are
  always applied.
- **`LEVEL_UPDATES_TO_SEED` (30) level updates**, for venues that send a
  snapshot only on subscribe (Coinbase, Bybit, OKX, Lighter). A level update
  names an absolute quantity at a price, so enough of them fill in the book
  around the touch. This measures activity, not completeness: a quiet market
  takes longer and arrives with less depth. Order updates from an
  order-by-order venue never count; those feeds wait for a book snapshot.

Replay holds a strategy the same way, seeding from the newest archived book
snapshot at or before the start. A run whose feed never seeds fails rather
than reporting a flat result.

### Stale

Live only. A feed goes stale when an update arrives more than 30 seconds old,
measured as wall clock minus the update's timestamp. That timestamp is the
block time for an on-chain venue and the time the recorder received the
message for the others, so the age covers both a recorder that has fallen
behind the chain and a backlog between the recorder and the strategy.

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

An order-by-order feed rarely gets here. Each trade or resting order removes
the orders crossing it as the update is applied, which logs a `WARN` line (see
[Removal of stale orders](market-update-types.md#removal-of-stale-orders)), so
its book uncrosses in the same update. What still crosses is a level venue's
book, which cannot say which orders are stale, and a book a snapshot seeds
crossed.

A book that crossed because it missed an update stays crossed until an update
happens to correct it, since the live runtime does not resync from recorder
snapshots after seeding.

## Where validity shows

- **Strategy status** (`strategy.<id>.status`): `feeds_valid`, and a `feeds`
  list with `valid`, `stale`, and `crossed` per instrument.
- **Viewer**: a held strategy is badged `crossed`, `stale`, or `unseeded`,
  naming the feeds holding it; an unseeded ladder is marked rather than shown as
  a thin book.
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
- **A missed message.** Live market data travels over Core NATS, which can drop
  messages. Each message carries `publisher_sequence`, but the live runtime
  does not check it, so a dropped update leaves the book wrong without notice.
  After seeding nothing resyncs it.
- **A wrong book that is not crossed.** A recorder that misparses an event, a
  KURU2 recorder whose book differs from the chain's (it logs the difference
  once per window but cannot repair it), or a missed message produces data that
  is fresh and wrong. Only a wrong book that crosses is caught.
