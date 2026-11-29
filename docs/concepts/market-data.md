# Market Data

- **Every venue's data becomes the same normalized packets.** Instruments are
  named `VENUE.SYMBOL`, the Engine keeps one book (a Feed) per instrument, and
  Signals read it. Replay and live share this path, so signal sampling,
  simulation, and live trading see the same book.
- **Venues come in two kinds.** Centralized venues send aggregate price levels
  on a throttle, with trades on a separate stream that can arrive before the
  book reflects them. On-chain venues send every order change, so the book is
  rebuilt order by order, on block time.
- **The Engine corrects each kind of book.** On most level venues it applies a
  trade to the book as soon as the trade arrives; on order-by-order venues it
  removes orders that later evidence proves stale.
- **Live runs on the strategy's receive time, replay on the recorder's.**
  Replay cannot reproduce the trip from recorder to strategy, so it runs
  slightly ahead of what live saw.
- **Most level books are cut to 200 bps from the midpoint by default,**
  however deep the venue sends them; Databento and HelloTrade are not.
- **While any feed is invalid, the strategy does not trade.** Unseeded,
  stale, crossed, or gapped feeds stop every Actor until all are valid again.

Packets and updates: [Market Update Types](../architecture/market-update-types.md).
Seeding a book: [Market Data Feeds](../architecture/market-data-feeds.md).
Per-venue detail: [Venue Book Messages](../architecture/venue-book-messages.md).
Inspecting a book: [Feed Replay](../core-workflow/feed-replay.md).

## Contents

- [Venue Feed Models](#venue-feed-models)
- [Which Clock A Packet Runs On](#which-clock-a-packet-runs-on)
- [How Much Book The Engine Keeps](#how-much-book-the-engine-keeps)
- [When A Feed Is Invalid](#when-a-feed-is-invalid)
- [Adjusting Books for Trades](#adjusting-books-for-trades)
- [Removing Stale Orders in Order-by-Order Sources](#removing-stale-orders-in-order-by-order-sources)

## Venue Feed Models

The feed model decides how book and trades relate in time, which drives the
corrections below.

| | Coalesced level books | Order-by-order books |
| --- | --- | --- |
| Venues | Binance, Bybit, Coinbase, Databento, HelloTrade, Hyperliquid, Kraken, Lighter, OKX | Crystal, Drake, KURU2, Perpl, and Kuru (retired; archived data only) |
| Book | Aggregate price levels, sent on a cadence | Rebuilt from each order's create, change, cancel, and fill, from finalized blocks |
| Trades | A separate stream, so a trade can arrive before the book update it causes | Carried with the order change they cause |
| Cadence | Fixed throttle, such as 100 ms | Block time |
| Correction | [Adjust books for trades](#adjusting-books-for-trades) | [Remove stale orders](#removing-stale-orders-in-order-by-order-sources) |

- **A level book arrives two ways:** a full image of the top of the book in
  every message, or one image followed by level updates.
- **Hyperliquid is a variant.** Its `l2Book` is a per-block image of the top
  20 levels, not a throttled depth stream.
- **Some venue trades never printed on the book,** such as zero-price
  records. The normalizer drops them, so replay and live agree; see
  [Trades](../architecture/venue-book-messages.md#trades).

## Which Clock A Packet Runs On

- **Live:** the time the strategy process received the packet. It never steps
  back, and the same time drives signals, cycles, action records, and feed age
  checks.
- **Replay:** the time the recorder received the data, assuming the strategy
  would have received it then.
- **Backfilled on-chain data** has no receive time, so it replays on block
  time.
- **Replay cannot reproduce the trip from recorder to strategy,** so packets
  replay slightly earlier than live saw them, and feeds recorded on different
  hosts can interleave differently.

Why receive time rather than venue time, on-chain restamping, and feed age
are in [Timestamps](timestamps.md).

## How Much Book The Engine Keeps

- **Level venues are capped at `max_book_depth_bps`** from the midpoint, 200
  bps by default; see [Feed settings](strategies/config.md#feed-settings).
  Venues often send far deeper books; see
  [How far a book reaches](../architecture/venue-book-messages.md#how-far-a-book-reaches).
- **Databento** is not capped, does not wait for a book image, and applies no
  trade to its book.
- **HelloTrade** is not capped, but waits for a book image and applies leading
  trades.

## When A Feed Is Invalid

While any feed in a strategy's config is invalid, the strategy evaluates no
Actor and sends no new order. It keeps its mode, and requotes as soon as every
feed is valid again.

| Case | Becomes invalid when | Becomes valid when | Open orders |
| --- | --- | --- | --- |
| Not yet seeded | At startup | A snapshot arrives, or 30 level updates do | None yet |
| Stale (live only) | Data arrives more than 30 s old, or nothing arrives for 30 s (90 s on chain) | Data arrives less than 2 s old | Canceled |
| Crossed | Best bid is above best ask | An update uncrosses it | Canceled |
| Gapped (live only) | The publisher sequence skips | 10 s later | Canceled |

Each case's recovery, where validity shows in status and logs, and the gaps
it does not catch: [Feed Validity](../architecture/feed-validity.md).

## Adjusting Books for Trades

**Why.** On a level venue a trade print is effectively real time, but the
book that reflects it comes only with the next throttled update. In between,
signals would see liquidity the trade already took. Applying the trade to the
local book closes that gap.

**Behavior.** `MarketDataEngine` applies the trade to the feed's book before
dispatching the trade callback:

- **A trade reduces its level.** A buy reduces the ask at the trade price, a
  sell the bid, clamped at zero.
- **A trade clears every level it printed through,** whatever its size: with
  the best offer at 100, a buy at 101 removes all offers at 100. This is the
  [order-by-order trade rule](#removing-stale-orders-in-order-by-order-sources)
  applied to levels, so it also removes any bid above or ask below the trade.
  These removals are expected here, so they are not logged.
- **A changed book gets a synthetic book callback** after the trade callback,
  so book subscribers refresh from the cleaned `Feed`. Its `FeedBookUpdate`
  has `is_synthetic = true` and `update = None`; skip synthetic updates
  before reading `update`.
- **Signal sampling counts it as a book update** in the trade's packet. A
  trade that moves the BBO counts as a BBO change. The venue's next book
  message is still the next source-of-truth update.

**Where it applies** (`SourceExchange::trades_lead_the_book`):

| Applies | Venues | Why |
| --- | --- | --- |
| On | Binance, Bybit, HelloTrade, Kraken, Lighter, OKX | Trades reliably lead the matching book reduction |
| Off | Coinbase, Hyperliquid | The leading-trade pattern is less consistent |
| Off | Databento | Resolves to `SourceExchange::Other`, which applies no trade to its book |
| Not needed | Crystal, Drake, KURU2, Perpl, Kuru | Order updates already carry the book change |

The timing evidence is in
[Handling Leading Trades](../analysis/leading-trades.md).

## Removing Stale Orders in Order-by-Order Sources

Order-by-order venues rebuild the book from events. A missed cancel would
leave a phantom order forever, since the venue never resends its book. So
every consumer's feed infers and removes such orders from later evidence:

- **A trade at P** removes all bids above P and all offers below P, whatever
  its side. For a fill of a known maker order, P is the maker's resting price.
- **An order left resting at P** removes the crossed side: an offer at P
  removes bids above P, a bid at P removes offers below P.
- **Example:** a trade or new offer at 100 removes bids at 101 and 102 but
  keeps bids at 100 and below.

Replay, live, the exchange simulator, and recorders' book snapshots all apply
the same rule. Level venues get a parallel rule from their own deltas. The
full rule, its exceptions, and the log lines are in
[Removal of stale orders and levels](../architecture/market-update-types.md#removal-of-stale-orders-and-levels).
