# Market Data

Market data enters the strategy layer as normalized `MarketDataPacket` values.
Exchange-specific parsing happens before this point. Once a packet reaches
`MarketDataEngine`, replay, simulation, signal sampling, and live trading should use
the same feed and signal path.

## Contents

- [Instruments](#instruments)
- [Packets And Updates](#packets-and-updates)
- [Exchange Feed Semantics](#exchange-feed-semantics)
  - [What a recorder's listeners receive](#what-a-recorders-listeners-receive)
  - [How far a book reaches](#how-far-a-book-reaches)
- [Feed State](#feed-state)
- [Adjusting Books for Trades](#adjusting-books-for-trades)
- [Removing Stale Orders in Order-by-Order Sources](#removing-stale-orders-in-order-by-order-sources)
- [Historical Files](#historical-files)

## Instruments

Instrument IDs use `VENUE.SYMBOL` form, for example:

- `KURU.MONUSDC`
- `COINBASE.MONUSD`
- `BINANCE.MONUSDTP`
- `HYPERLIQUID.MONUSDCP`
- `LIGHTER.MONUSDCP`

See [Instruments](../reference/instruments.md).

## Packets And Updates

A packet is the atomic ordering boundary. A single source message or chain
transaction can produce several normalized updates in the same packet.

The main normalized update families are:

- book snapshots.
- level book updates.
- order-by-order book updates.
- public trade updates.
- trade/order combined updates for venues where one source event changes book
  state and prints a trade.

See [Market Update Types](../architecture/market-update-types.md) for
the implemented payload types and exchange-specific source fields.

## Exchange Feed Semantics

This section records the public-feed behavior of each source we ingest. The
feed model determines how the book and trades relate in time, which in turn
drives the corrections described in later sections. It was last reviewed on
2026-09-26.

Sources fall into two feed models:

- **Coalesced level books (centralized exchanges).** The book is published as
  aggregate price levels, throttled or coalesced to a cadence: either a whole
  top-of-book snapshot in every message, or one snapshot followed by level
  updates, which on Binance the recorder follows with an image of its own book
  every minute. [What a recorder's listeners receive](#what-a-recorders-listeners-receive)
  says which venue does which. Public trades arrive on a
  separate stream. Because the two streams are independent, a trade can arrive
  before the next book update that removes or reduces the displayed level. This
  is the timing gap that [Adjusting Books for Trades](#adjusting-books-for-trades)
  compensates for. Binance, Bybit, Coinbase, Lighter, and OKX use this model.
  Hyperliquid is a variant: its `l2Book` feed is snapshot/block oriented rather
  than a throttled depth stream, so it should not be assumed to behave like the
  CEX depth streams.
- **Order-by-order books (on-chain CLOBs).** The book is reconstructed from
  individual order creation, change, cancellation, and trade events sourced from
  finalized chain blocks (Monad `monadNewHeads`). Each event carries its own
  book-state change, so the book and trades stay consistent within a source
  event and no leading-trade correction is needed. Their cadence is block time
  rather than a fixed millisecond interval. Kuru, KURU2, Perpl, Drake, and
  Crystal use this model. Because events can in principle be missed, these feeds get the
  [stale-order safeguard](#removing-stale-orders-in-order-by-order-sources).

### What a recorder's listeners receive

A recorder publishes on `md.<exchange>.<instrument>.<channel>`, one envelope
for each message it takes from a venue, or for each finalized block on chain.
Every book message is one of three kinds:

- **Book snapshot.** A book image: every level the subscription carries,
  which is the venue's whole book on some of them and its top few on others,
  or on Binance every level the recorder holds. A listener replaces whatever
  book it held.
- **Level delta.** One price level's new absolute quantity; `0` removes the
  level. It carries no before-quantity, so it only means something against a
  book the listener already holds.
- **Order update.** One resting order placed, changed, or removed. On-chain
  venues only.

Trades are separate messages, except on chain, where a fill arrives combined
with the order change it causes.

The centralized venues differ mainly in whether a listener that joins after the
recorder started ever gets a book image to start from. An image is only ever as
deep as the subscription, which is the whole book on Coinbase and Lighter but
the top 20 levels on Hyperliquid, so a venue that sends one every message is
not thereby sending a whole book. Binance's minute image is as deep as the
recorder's book: the REST snapshot's 1,000 levels a side, plus every level a
diff has set since. Bybit's is its merged book, which reaches as far as the
1,000-level depth.

| Venue | Venue channels | Book messages | Book image sent | Book msgs/s | Trades/msg |
| --- | --- | --- | --- | --- | --- |
| Binance | `<symbol>@depth@100ms` and `<symbol>@trade`, with a REST depth snapshot (`<symbol>@depth20@100ms` with `book_stream: partial`, and before the diff stream) | Level deltas against the REST snapshot; the recorder adds an image of its whole book every minute (the partial stream: a snapshot of the top 20 levels a side, every time) | On start, after a lost diff, and every minute (partial: every book message) | At most 10; about 9 on ETH perp, 3 on MON perp, measured on the partial stream | One |
| Hyperliquid | `l2Book`, `bbo`, and `trades` | A snapshot of the top 20 levels a side, every time. `bbo` reaches listeners as a status message with no prices | Every book message | About 4 on ETH, 2 on MON | Several |
| Databento | `MBP-1` and `Trades` | A snapshot of the best bid and ask, every time | Every book message | Not measured | One |
| HelloTrade | `orderbook` and `trades` | A snapshot of about 10 levels a side, every time | Every book message | About 0.2 on BTC | One |
| Bybit | `orderbook.<depth>.<symbol>` at depths 1, 50, 200 and 1000, and `publicTrade.<symbol>` | Each depth: one snapshot, then level deltas. The recorder merges the depths into one book and records the level changes to it, plus an image of it every minute. Before 2026-10-29: `orderbook.50` alone | On start, when a depth deeper than 1 restarts, and every minute (before 2026-10-29: on subscribe only) | About 65 merged changes on BTC perp, 50 on ETH perp, 12 on MON perp | Several |
| Coinbase | `level2`, `market_trades`, and `heartbeats` | One snapshot of the whole book, then level deltas. The venue guarantees delivery of book updates | On subscribe only | About 15 on ETH, 4 on MON | Several, batched on a short interval |
| OKX | `books` and `trades` | One snapshot of 400 levels a side, then level deltas. Before 2026-07-04 the recorder used `books5`: a snapshot of 5 levels a side every time | On subscribe only | About 10 on ETH swap, 3 on MON swap | Several |
| Lighter | `order_book/{market_index}` and `trade/{market_index}` | One snapshot of the book, not capped by the subscription, then level deltas | On subscribe only | About 15 on ETH, 1 on MON | Several, with liquidations in the same message |

Three trade details the table has no room for. Coinbase's trade `side` is the
maker side rather than the aggressor's, and replay inverts it
(`coinbase::TRADE_SIDE`). Not every trade a venue sends printed on its order
book: Binance's USD-M trade stream sends about 8 trades a minute per symbol
with trade type `X: NA` and a zero price and size, and Lighter sends
deleveraging records at a zero price. A recorder archives every trade it
receives and the normalizer drops the ones that did not print, so replay and
the live stream agree. Two rules drop them. Any trade without a positive
price and size goes, on every level venue (`level_events::is_print`), since
a signal that took its price for a real one would be wrong. A Binance trade
whose archived `tradeType` is not `MARKET` goes as well
(`level_events::is_book_trade_type`), which catches the `INSURANCE_FUND` and
`ADL` trades that do carry a price; recordings from before 2026-10-26 hold no
trade type, so only the first rule applies to them.
[Binance Streams](../reference/binance-streams.md) lists every field Binance
sends and what the recorder does with it.
A Lighter trade often reaches replay in the same
packet as, or just before, the book update it causes; Binance, Bybit,
HelloTrade, Lighter and OKX are the venues where that happens often enough that the feed applies
the trade to its own book, which
[Adjusting Books for Trades](#adjusting-books-for-trades) covers.

A recorder subscribes when it starts. It exits when its WebSocket closes, and
systemd restarts it 5 seconds later, so a dropped connection also brings a new
snapshot. Between those, Coinbase, OKX, and Lighter send no snapshot: a
listener that starts later never sees one and builds its book from level deltas
alone. Bybit's recorder writes an image of its merged book every minute.
See [How each venue seeds](../architecture/market-data-feeds.md#how-each-venue-seeds).

Bybit sends its book at fixed depths, each on its own cadence: 1 level every
10 ms, 50 every 20 ms, 200 every 100 ms, 1000 every 200 ms. The recorder
subscribes to all four and keeps each depth's book as Bybit sends it, then
takes each price from the most recently generated book, by Bybit's `seq`, that
reaches it (`bybit::merged_book`). The deep levels change five times a second,
and the top of the book every 10 to 20 ms. None of the depths shows Bybit's
Retail Price Improvement (RPI) orders, which only fill against retail orders
from Bybit's own interface, so the recorder leaves out the separate
`orderbook.rpi` stream: they are up to half the size at the best price on
BTC and ETH spot and most of it on MON, but not liquidity an API order can
take.

The on-chain venues send order updates, plus a book snapshot the recorder
builds itself (marked `"recorder": true`, holding each order) when it starts,
when a market joins, and on every UTC minute:

| Venue | Chain events decoded | Book messages |
| --- | --- | --- |
| Crystal | `OrdersUpdated` and `Fill` logs | Order updates for place, cancel, and decrease, and a combined trade and order update for each `Fill`; the aggregate `Trade` log is dropped. With no archived snapshot to resume from, the recorder builds its book by walking the chain's FIFO order lists |
| Drake | Order events | Order updates for add, change, and cancel, plus combined fills |
| Kuru | Order and trade events | An `OrderBookUpdate` per source event: create, flip-create, cancel, and trade, with a trade combined with its order change |
| Perpl | Order lifecycle events | Order updates for placement, change, cancellation, authority cancel, and expiry, plus maker fills as combined trade and order updates. `OrderExpired` comes from the venue, unlike the inferred stale-order removal below |

Rates were measured on 2026-10-24 recordings, as were the depths below
except Binance's and Bybit's; Bybit's rates and depths are from its merged
recorder on 2026-10-29.

### How far a book reaches

The number of levels is set by the venue, but how far they reach from the
midpoint depends on the symbol. Levels a side, and the distance of the
farthest level from the midpoint:

| Venue | BTC | ETH | MON |
| --- | --- | --- | --- |
| Binance perp | 5,900 to 9,900; the 1,000th about 16 bps; bids reach near zero | 4,900 to 8,700; the 1,000th about 47 bps; bids reach near zero | 660 bids and 1,000 asks; bids reach near zero |
| Binance spot | 1,100 to 1,800; the 1,000th about 25 to 130 bps; bids reach about 4,500 bps | 1,100 to 2,000; the 1,000th about 80 to 140 bps; bids reach about 4,500 bps | Not recorded |
| Bybit perp | 1,000, about 25 bps | 1,000, about 60 bps | 572 bids and 1,000 asks; bids reach about 8,800 bps |
| Bybit spot | 1,000, about 75 to 90 bps | 1,000, about 105 to 145 bps | 321 bids and 1,000 asks; bids reach about 9,900 bps |
| Coinbase | about 20,500; bids reach near zero | 6,500 bids and 13,100 asks; bids reach near zero | 450 bids and 800 asks; bids reach about 7,700 bps |
| Hyperliquid perp | 20, about 2 bps | 20, about 8 bps | 20, about 15 to 19 bps |
| Lighter perp | 385 or more, 1,200 bps or more | 290 or more, 500 bps or more | 22 or more, 460 bps or more |
| OKX swap | 400, about 7 bps | 400, about 17 bps | 400, about 2,100 to 2,800 bps |
| OKX spot | 400, about 16 to 21 bps | 400, about 32 to 37 bps | 340 to 400, about 4,500 to 9,500 bps |

Coinbase and OKX figures come from the snapshot sent when the recorder last
subscribed. Lighter sent no snapshot in the measured window, so its figures
count only the levels that changed and are lower bounds.

Binance figures come from the recorder's minute images from 22:00 to 22:30
UTC on 2026-10-28. Past the REST snapshot's 1,000 levels, an image holds only
the levels a diff has set since, so the counts and reach there are lower
bounds too. Recordings from the partial stream, until 2026-10-28, hold 20
levels a side: about 1 bp on BTC and ETH perp and 90 bps on MON perp.

Replay and the strategy keep a level venue's book only within
`max_book_depth_bps` of the midpoint, 200 bps by default; see
[Feed settings](strategies/README.md#feed-settings). That leaves Binance
books, and Coinbase, Lighter, and OKX MON books, much shallower than the venue
sends.

Databento resolves to `SourceExchange::Other`, so its feed is not capped,
does not wait for a book image, and applies no trade to its book. HelloTrade has its
own variant: not capped, but its feed waits for a book image and applies
leading trades.

Relevant public documentation:

- [Binance Spot WebSocket streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)
- [Binance USD-M Futures: managing a local order book](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)
- [Binance USD-M Futures partial book depth streams](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Partial-Book-Depth-Streams)
- [Bybit public orderbook stream](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook)
- [Bybit public trade stream](https://bybit-exchange.github.io/docs/v5/websocket/public/trade)
- [Coinbase WebSocket channels](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels)
- [Hyperliquid WebSocket subscriptions](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)
- [Lighter WebSocket reference](https://apidocs.lighter.xyz/docs/websocket-reference.md)
- [OKX market data WebSocket channels](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel)

## Feed State

`MarketDataEngine` owns one `Feed` per requested instrument. Feeds maintain local
book state and subscriptions. Signals subscribe to book and trade callbacks from
the feed.

This lets signal sampling and strategy replay see the same book state that actors
would see live.

## Adjusting Books for Trades

**Why.** On coalesced level-book feeds, public trades and book updates arrive on
separate streams. A trade print is effectively real time, but the book that
reflects it is only published on the next throttled update. In the gap between
them, signals that read the last published book see stale displayed liquidity at
a level that a trade has already consumed. Applying the trade's impact to the
local book closes that gap so research, replay, signal sampling, and strategy logic
observe a book closer to the tradable state.

**Behavior.** `MarketDataEngine` applies public trade impact directly to the
feed's local book before dispatching the trade callback. A buy trade reduces the
displayed ask quantity at the trade price, and a sell trade reduces the displayed
bid quantity at the trade price, clamping the level to zero when the printed
trade size exhausts it. A trade also clears every level it printed through,
whatever its size: with the best offer at 100, a buy at 101 removes all the
offers at 100, since the venue matched them before reaching 101. This is the
rule order-by-order sources apply to a trade (see
[Removing Stale Orders](#removing-stale-orders-in-order-by-order-sources)), so it
also removes any bid resting above a trade or ask below it; these removals are
not reported, since a trade printing through the touch is the expected gap on
these feeds rather than a missed message. When this correction changes the
book, the engine dispatches the trade callback first, then a synthetic book
callback so signals subscribed to book updates can refresh from the cleaned
`Feed`. The synthetic `FeedBookUpdate` has `is_synthetic = true` and
`update = None`; consumers that need source update fields must skip synthetic
updates before reading `update`.
Signal sampling counts a synthetic callback as a book update in the trade's
own packet: `BookSampler` matching every book update samples it, and the BBO
samplers and lookaheads read the cleaned `Feed`, so a trade that moves the best
bid or offer counts as a BBO change. The next exchange book message remains the
next source-of-truth book update.

**Where it applies.** Enabled for `BINANCE`, `BYBIT`, `HELLOTRADE`, `LIGHTER`,
and `OKX`, where the empirical timing analysis shows trades reliably lead the
next matching book reduction. It is disabled for Coinbase and Hyperliquid, where the observed
relationship is less consistently a clean leading-trade pattern, and it is
unnecessary for the order-by-order sources (Kuru, KURU2, Perpl, Drake, Crystal), whose
normalized updates already carry the book-state changes from the source events.

See
[`crates/market_data/handling-leading-trades.md`](../../crates/market_data/handling-leading-trades.md)
for the empirical timing analysis that motivates local leading-trade handling.

## Removing Stale Orders in Order-by-Order Sources

**Why.** Order-by-order feeds reconstruct the book from an incremental stream of
create, cancel, and trade events. We expect to receive every incremental update,
but it is always possible that one is missed — a dropped event or a gap in the
source. A missed cancellation leaves a stale resting order in the book, and
because the book is never resent as a full snapshot between the pulsed
boundaries, that phantom order would otherwise persist. This safeguard uses
later events to infer and remove such orders.

**Behavior.** As it applies each update, the feed removes the resting orders
that conflict with the update's price:

- A trade at price P removes all bids above P and all offers below P, regardless
  of the trade side. For a fill of a known maker order, P is the maker's resting
  price, which a Perpl fill's print can differ from.
- An offer left resting at P (placed, moved, resized, or partly filled) removes
  all bids above P.
- A bid left resting at P removes all offers below P.

These comparisons are strict. Orders at P remain unless the incoming update
itself changes or removes them. The rule removes every order at each affected
price. A cancellation or a full fill leaves nothing resting and does not trigger
it.

For example, a trade or new offer at 100 removes bids at 101 and 102, but keeps
bids at 100 and below. A trade or new bid at 100 removes offers at 98 and 99,
but keeps offers at 100 and above.

The removal happens in the consumer's feed (`Feed::remove_stale_orders`), which
signal sampling, simulation, and live trading all share, so replay and live
remove the same orders without any correction being published. The live runtime
logs each removal the feed reports as a `WARN` line in the strategy log, which
the viewer shows.
The exchange simulator keeps its own copy of the book for queue positions and
applies the same rule to it, so a stale order cannot reject a simulated
post-only order or take a fill after the feed has dropped it.
Every order-by-order recorder also removes these orders from the state used
for new snapshots and checkpoints, by the same rule, so later snapshots do not
restore them.

**Where it applies.** Every order-by-order source: Kuru, KURU2, Perpl, Drake,
and Crystal. A level-book feed has no orders to remove, but a trade on a venue
that cleans its book for a leading trade (see [Adjusting Books for
Trades](#adjusting-books-for-trades)) applies the same rule to whole levels,
dropping every level the trade printed through. Those removals are not
reported, so they are not logged either. A level-book feed also gets a parallel
rule from its own level deltas, which drops a level left resting through a new
level on the other side (`Feed::apply_book_update_uncrossed`). A book that
stays crossed anyway is held by the
[crossed-book rule](../architecture/feed-validity.md#crossed).

The correction leaves the book slightly wrong in the meantime: it does not
recover the missing event or prove that an archive is complete, and a stale
order can linger until a later trade or resting order crosses its price. In
practice this is not a big deal — the book heals as soon as such an update
arrives, and the missed order is one that could not have traded at the observed
prices anyway. Raw archived events and existing snapshots remain unchanged.
Stored hourly statistics must be regenerated with the updated parser to reflect
the corrections.

See [Removal of stale orders and
levels](../architecture/market-update-types.md#removal-of-stale-orders-and-levels)
for update types and the log line.

## Historical Files

Historical readers turn segments (Avro files) into normalized packets. Avro
parsing is outside `MarketDataEngine`; profiling at the engine boundary measures
signal and feed work, not file parsing.

See [Replay Vs Live](replay-vs-live.md) and [Feed Replay](../core-workflow/feed-replay.md).
