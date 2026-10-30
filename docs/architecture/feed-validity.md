# Feed Validity

Every way a strategy's feed can be invalid, what happens while it is, and what
makes it valid again. How each venue's book is built:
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

`MarketDataEngine::feed_is_valid` is the one place that decides: a feed is
valid when it is seeded, not stale, not gapped, and not crossed. While any
feed in a strategy's config is invalid:

- No Actor is evaluated, so no Actor submits, modifies, or cancels an order.
- PnL is still marked, so an operator sees a position carried in.
- The strategy keeps its mode. When every feed is valid again, the first cycle
  evaluates every Actor, so the strategy quotes straight away.
- Resting orders: left alone for an unseeded feed (a strategy has none before
  its feeds first seed); cancelled for a stale, crossed, or gapped feed.
- Once every feed has been valid, an order event during an invalid feed no
  longer wakes the order's Actor; the strategy cancels every order it can
  instead, which covers a submit acknowledged after the feed went invalid.

## The cases

| Case | Applies to | Becomes invalid when | Becomes valid when | Open orders |
| --- | --- | --- | --- | --- |
| [Not yet seeded](#not-yet-seeded) | Live and replay | At startup, always | A snapshot arrives, or 30 level updates do | None yet |
| [Stale](#stale) | Live only | Data arrives more than 30 s old | Data arrives less than 2 s old | Cancelled |
| [Crossed](#crossed) | Live and replay | Its best bid is above its best ask | An update uncrosses it | Cancelled |
| [Gapped](#gapped) | Live only | Its publisher sequence skips | 10 s later | Cancelled |

Stale, crossed, and gapped apply the same way in shadow live. In each, updates
keep being applied to the book while the feed is invalid, and on recovery the
strategy requotes in the mode it was in.

### Not yet seeded

Every feed starts invalid: a book built from a few deltas lacks the depth
already resting nearest the touch. Per-venue timing:
[How each venue seeds](market-data-feeds.md#how-each-venue-seeds).

A feed seeds in one of two ways:

- **A snapshot.** It replaces the book outright, however deep the
  subscription reaches. Either a venue snapshot, or a recorder's book
  snapshot for an order-by-order venue, which a live strategy waits up to
  about a minute for. After seeding, the live runtime ignores a recorder's
  later book snapshots; venue snapshots are always applied.
- **`LEVEL_UPDATES_TO_SEED` (30) level updates**, only for venues that send a
  venue snapshot only on subscribe (Coinbase, OKX, Lighter), plus Bybit,
  whose recordings from before 2026-10-29 carry no minute image.
  - Every other venue waits for a whole book
    (`SourceExchange::feed_waits_for_a_snapshot`); Binance's diff-depth feed
    seeds only from its images.
  - This measures activity, not completeness: a quiet market takes longer and
    arrives with less depth.
  - Order updates never count; order-by-order feeds wait for a book snapshot.

Seeding is not a latch:

- A snapshot with no levels on either side means the recorder has lost the
  book, not that the book is empty. It leaves the feed unseeded until the next
  snapshot with levels.
- The Binance diff-depth recorder sends one when a diff goes missing, so the
  feed is invalid until a REST snapshot bridges the gap.
- A one-sided book is still a book, and seeds.

Replay holds a strategy the same way, seeding from the newest archived book
snapshot at or before the start. A run whose feed never seeds fails rather
than reporting a flat result.

### Stale

Live only. A feed goes stale when an update arrives more than 30 seconds old.

- **Age** is wall clock minus the time the data describes: the recorder's
  receive time (the update's timestamp) or, for an on-chain venue, the block
  time the envelope carries.
- Block time on chain, because a lagging RPC node can feed a recorder old
  blocks that look fresh by receive time. See
  [Timestamps](../concepts/timestamps.md).

When a feed goes stale, the live runtime:

1. marks the feed invalid, so no Actor runs;
2. cancels every open order, with action trigger `stale_feed`;
3. logs `live feed <instrument> stale: data arrived <age>s old ...` and writes
   it as an error to the strategy log.

Recovery:

- The stale update is still applied, so the book keeps catching up.
- Valid again only once an update arrives **under 2 seconds** old, so a
  recorder working through a backlog is not quoted against on its way down.
  2 seconds because an on-chain venue's whole-second block time plus
  finality makes caught-up data up to about 2 seconds old.
- Logs `live feed <instrument> fresh again: data arrived <age>s old (under
  2s)`, written as info to the strategy log.

A quiet market never goes stale (see
[What does not make a feed invalid](#what-does-not-make-a-feed-invalid)).
Limits: `STALE_FEED_AGE_NS` and `FRESH_FEED_AGE_NS` in `algo_mm_bot`.

### Crossed

Live and replay. A feed is crossed while its best bid is above its best ask,
as the strategy's own book sees it after a packet: it is missing an update or
holds one it should not. A locked book (bid equals ask) is not crossed.

When a feed becomes crossed, the strategy:

1. treats the feed as invalid, so no Actor runs;
2. cancels every open order, with action trigger `crossed_book`;
3. in live and shadow, logs `live feed <instrument> crossed at
   publisher_sequence <sequence>, publisher_session_id <session>: best bid
   <bid> above best ask <ask>; ...` and writes it as an error to the strategy
   log.

The feed is valid again as soon as an update leaves it uncrossed, which logs
`live feed <instrument> uncrossed at publisher_sequence <sequence>,
publisher_session_id <session>` (info in the strategy log).

The pair brackets the envelopes that broke and corrected the book. The
recorder archives the same counter as `sequenceNumber`; it counts from zero
per publisher session, so it names an envelope only with the session. Replay,
which has no envelopes, leaves both fields out.

A feed rarely gets here, because both venue kinds uncross themselves in the
same update, logging a `WARN` line (see [Removal of stale orders and
levels](market-update-types.md#removal-of-stale-orders-and-levels)). What
still reaches the hold:

- a trade on a level venue, which names no level and proves nothing;
- a level batch whose own levels cross, which says both sides at once and is
  deliberately applied and left crossed for this hold;
- a book a snapshot seeds crossed.

Such a book stays crossed until an update happens to correct it, since the
live runtime does not resync from recorder snapshots after seeding.

### Gapped

Live only. Every recorder numbers the envelopes it publishes for an instrument
from zero, one up per envelope, in `publisher_sequence`. Core NATS has no
redelivery, so a skipped sequence means dropped messages, and nothing resyncs
the book.

When a feed skips a sequence, the strategy:

1. treats the feed as invalid, so no Actor runs;
2. cancels every open order, with action trigger `feed_gap`;
3. logs `live feed <instrument> lost <n> messages: publisher_sequence went from
   <last> to <seen> on publisher_session_id <session>; ...` and writes it as
   an error to the strategy log.

Recovery:

- Valid again 10 seconds later, logging `live feed <instrument> valid again
  after its 10s hold for lost messages` (info). The strategy requotes in a
  cycle of its own (action trigger `feed_hold_released`) once no packet is
  waiting, rather than at the next packet.
- The hold runs on the live loop's own clock, not on arriving data. Limit:
  `FEED_GAP_HOLD_NS` in `algo_mm_bot`.
- A gap that lands while a feed is already held is logged in its own right and
  pushes the hold out from when it arrived.
- The hold is a wait, not a repair: later updates supersede most lost
  messages, and a level whose removal was lost is dropped by the next update
  that crosses it. A book still wrong after the hold shows up as
  [crossed](#crossed) or [stale](#stale).

What counts:

- The sequence is counted per envelope, not per packet: an envelope that
  normalizes to no packet (a Hyperliquid `bbo`) still consumed a sequence.
- So every recorder must publish each number it takes, including a message
  with nothing to normalize (a HelloTrade snapshot boundary, a Databento
  trade with no inferable side), as an envelope with no updates; otherwise
  the hole reads as a loss.
- Not gaps: a sequence at or below the furthest seen (a repeat or reordering,
  which loses nothing), and a changed `publisher_session_id` (a recorder that
  restarted and began numbering again, which only restarts the tracking; see
  [What does not make a feed invalid](#what-does-not-make-a-feed-invalid)).

## Where validity shows

- **Strategy status** (`strategy.<id>.status`): `feeds_valid`, and a `feeds`
  list with `valid`, `stale`, `crossed`, and `gapped` per instrument.
- **Viewer**: a held strategy is badged `crossed`, `stale`, `gapped`, or
  `unseeded`, naming the feeds holding it; an unseeded ladder is marked.
- **Strategy log** (the viewer's log pane and the strategy log file): going
  stale or crossed is an `ERROR` line, becoming fresh or uncrossed an `INFO`
  line, and a feed removing stale orders a `WARN` line. "Errors only" hides the
  `INFO` lines.
- **Live loop** (stdout, so journald): the status line names every invalid feed
  in `waiting_for_feeds`; the first full seeding, going stale or crossed, and
  recovering are logged.

## What does not make a feed invalid

Known gaps: each leaves a feed valid though its book may be wrong or old.

- **A recorder that stops publishing.** Recorders send no heartbeat, so a dead
  recorder looks like a quiet market. Only arriving data is checked for age.
- **A missed message the sequence does not show.**
  - A recorder restart starts a new session numbered from zero, so what it
    missed while down shows no gap. Venues that snapshot on subscribe repair
    themselves; an order-by-order feed does not, since the live runtime
    ignores recorder book snapshots once seeded.
  - A drop between the venue and the recorder: no recorder checks the venue's
    own sequence.
- **A wrong book that is not crossed.** A misparsed event, a KURU2 recorder
  book that differs from the chain's (logged once per window, not repaired),
  or a missed message gives fresh, wrong data. Only a wrong book that crosses
  is caught.
