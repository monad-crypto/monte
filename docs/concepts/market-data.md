# Market Data

What each venue sends, how it becomes normalized packets, and the corrections
the Engine applies to a book. Start here before reading signals or adding a
venue.

## Contents

- [Overview](#overview)
- [Venue Feed Models](#venue-feed-models)
  - [What a recorder's listeners receive](#what-a-recorders-listeners-receive)
  - [How far a book reaches](#how-far-a-book-reaches)
  - [Public venue documentation](#public-venue-documentation)
- [Adjusting Books for Trades](#adjusting-books-for-trades)
- [Removing Stale Orders in Order-by-Order Sources](#removing-stale-orders-in-order-by-order-sources)

## Overview

- **Instruments** are named `VENUE.SYMBOL`: `KURU.MONUSDC`,
  `COINBASE.MONUSD`, `BINANCE.MONUSDTP`, `HYPERLIQUID.MONUSDCP`,
  `LIGHTER.MONUSDCP`. See [Instruments](../reference/instruments.md).
- **Venue parsing happens before the Engine.** Recorders write segments and
  the live stream; replay readers turn segments (Avro files) into normalized
  `MarketDataPacket`s, so engine-boundary profiling excludes file parsing.
- **A packet is the atomic ordering boundary.** One source message or chain
  transaction can produce several updates in the same packet. Update families:
  book snapshots, level updates, order-by-order updates, public trades, and
  combined trade/order updates (one source event that changes the book and
  prints a trade). Types and per-venue mapping:
  [Market Update Types](../architecture/market-update-types.md).
- **One Feed per instrument.** `MarketDataEngine` owns a `Feed` per requested
  instrument; signals subscribe to its book and trade callbacks. Replay,
  simulation, signal sampling, and live trading all use this path.
- How a consumer seeds its book, and when it can trust it:
  [Market Data Feeds](../architecture/market-data-feeds.md) and
  [Feed Validity](../architecture/feed-validity.md). Replay vs live:
  [Replay Vs Live](../architecture/overview.md#replay-vs-live). Inspecting a book:
  [Feed Replay](../core-workflow/feed-replay.md).

## Venue Feed Models

- **Coalesced level books (centralized venues).** Binance, Bybit, Coinbase,
  Databento, HelloTrade, Hyperliquid, Lighter, and OKX.
  - The book is aggregate price levels, throttled or coalesced to a cadence:
    either a venue snapshot of the top of the book in every message, or one
    venue snapshot followed by level deltas (table below).
  - Public trades arrive on a separate stream, so a trade can arrive before
    the book update that removes or reduces its level.
    [Adjusting Books for Trades](#adjusting-books-for-trades) closes that gap.
- **Order-by-order books (on-chain CLOBs).** Crystal, Drake, Kuru, KURU2, and
  Perpl.
  - The book is rebuilt from individual order create, change, cancel, and
    trade events from finalized chain blocks (Monad `monadNewHeads`).
  - Each event carries its own book change, so book and trades stay
    consistent and no leading-trade correction is needed.
  - Cadence is block time, not a fixed millisecond interval.
  - Events can in principle be missed, so these feeds get the
    [stale-order safeguard](#removing-stale-orders-in-order-by-order-sources).

### What a recorder's listeners receive

A recorder publishes on `md.<exchange>.<instrument>.<channel>`: one envelope
per message it takes from a venue, or per finalized block on chain. Every book
message is one of:

- **Book image.** Every level the subscription carries (the venue's whole
  book on some venues, its top few on others, and on Binance every level the
  recorder holds). A listener replaces whatever book it held.
- **Level delta.** One price level's new absolute quantity; `0` removes it.
  No before-quantity, so it only means something against a book the listener
  already holds.
- **Order update.** One resting order placed, changed, or removed. On-chain
  venues only.

Trades are separate messages, except on chain, where a fill arrives combined
with the order change it causes.

The centralized venues differ mainly in whether a listener that joins late
ever gets a book image; the table groups them that way. An image is only as
deep as the subscription, so "every message" does not mean "whole book"; see
[How far a book reaches](#how-far-a-book-reaches).

| Venue | Venue channels | Book messages | Book image sent | Trades/msg |
| --- | --- | --- | --- | --- |
| Databento | `MBP-1` and `Trades` | A venue snapshot of the best bid and ask, every time | Every book message | One |
| HelloTrade | `orderbook` and `trades` | A venue snapshot of about 10 levels a side, every time | Every book message | One |
| Hyperliquid | `l2Book`, `bbo`, and `trades` | A venue snapshot of the top 20 levels a side, every time. `bbo` reaches listeners as a status message with no prices | Every book message | Several |
| Binance | `<symbol>@depth@100ms` and `<symbol>@trade`, with a REST depth snapshot (`<symbol>@depth20@100ms` with `book_stream: partial`) | Level deltas against the REST snapshot; the recorder adds an image of its whole book every minute (partial stream: a venue snapshot of the top 20 levels a side, every time) | On start, after a lost diff, and every minute (partial: every book message) | One |
| Bybit | `orderbook.<depth>.<symbol>` at depths 1, 50, 200 and 1000, and `publicTrade.<symbol>` | Each depth: one venue snapshot, then level deltas. The recorder merges the depths into one book and records the level changes to it, plus an image of it every minute | On start, when a depth deeper than 1 restarts, and every minute | Several |
| Coinbase | `level2`, `market_trades`, and `heartbeats` | One venue snapshot of the whole book, then level deltas. The venue guarantees delivery of book updates | On subscribe only | Several, batched on a short interval |
| Lighter | `order_book/{market_index}` and `trade/{market_index}` | One venue snapshot of the book, not capped by the subscription, then level deltas | On subscribe only | Several, with liquidations in the same message |
| OKX | `books` and `trades` | One venue snapshot of 400 levels a side, then level deltas | On subscribe only | Several |

A recorder restart also resubscribes, which brings a new venue snapshot; see
[How each venue seeds](../architecture/market-data-feeds.md#how-each-venue-seeds).

**Trades.** Details the table has no room for:

- Coinbase's trade `side` is the maker side, not the aggressor's; replay
  inverts it (`coinbase::TRADE_SIDE`).
- Not every trade a venue sends printed on its order book (Binance `X: NA`
  trades with zero price and size, Lighter deleveraging records at a zero
  price). Recorders archive every trade; the normalizer drops the ones that
  did not print, so replay and the live stream agree:
  - Any trade without a positive price and size, on every level venue
    (`level_events::is_print`).
  - A Binance trade whose archived `tradeType` is not `MARKET`
    (`level_events::is_book_trade_type`), e.g. `INSURANCE_FUND` and `ADL`.
    Recordings from before 2026-10-26 hold no trade type, so only the first
    rule applies to them.

  [Binance Streams](../reference/binance-streams.md) lists every Binance field
  and what the recorder does with it.
- On Binance, Bybit, HelloTrade, Lighter, and OKX, a trade often reaches
  replay in the same packet as, or just before, the book update it causes, so
  the feed applies the trade to its own book; see
  [Adjusting Books for Trades](#adjusting-books-for-trades).

**Bybit's merged book.**

- Bybit sends its book at fixed depths, each on its own cadence (shallower
  is faster: 1 level every 10 ms, 1000 every 200 ms).
- The recorder subscribes to all four, keeps each depth's book as sent, and
  takes each price from the most recently generated book, by Bybit's `seq`,
  that reaches it (`bybit::merged_book`).
- The recorder leaves out the separate `orderbook.rpi` stream: Retail Price
  Improvement orders fill only against Bybit's own retail interface, not
  against an API order.

**On-chain venues** send order updates, plus a book snapshot the recorder
builds itself (marked `"recorder": true`, holding each order) when it starts,
when a market joins, and on every UTC minute:

| Venue | Chain events decoded | Book messages |
| --- | --- | --- |
| Crystal | `OrdersUpdated` and `Fill` logs | Order updates for place, cancel, and decrease, and a combined trade and order update for each `Fill`; the aggregate `Trade` log is dropped. With no archived book snapshot to resume from, the recorder builds its book by walking the chain's FIFO order lists |
| Drake | Order events | Order updates for add, change, and cancel, plus combined fills |
| KURU2 | `BookUpdatesPacked`, `TradesPacked`, and `PassiveBandUpdated` logs | Order updates for orders placed and removed, maker fills as combined trade and order updates, and each passive liquidity band as a bid at its low price and an ask a fixed spread above it. The contract has no per-order book view, so with no archived book snapshot to resume from, the recorder rebuilds the book from the market's deployment |
| Perpl | Order lifecycle events | Order updates for placement, change, cancellation, authority cancel, and expiry, plus maker fills as combined trade and order updates. `OrderExpired` comes from the venue, unlike the inferred stale-order removal below |

### How far a book reaches

How many levels each venue sends is in the table above. How far they reach
depends on the symbol: Hyperliquid's 20 levels span only a few bps on BTC and
ETH, while Binance and Coinbase books reach far from the midpoint.

- Replay and the strategy keep a level venue's book only within
  `max_book_depth_bps` of the midpoint, 200 bps by default; see
  [Feed settings](strategies/README.md#feed-settings).
- Databento resolves to `SourceExchange::Other`: not capped, does not wait
  for a book image, applies no trade to its book.
- HelloTrade: not capped, but waits for a book image and applies leading
  trades.

### Public venue documentation

- [Binance Spot WebSocket streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)
- [Binance USD-M Futures: managing a local order book](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)
- [Binance USD-M Futures partial book depth streams](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Partial-Book-Depth-Streams)
- [Bybit public orderbook stream](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook)
- [Bybit public trade stream](https://bybit-exchange.github.io/docs/v5/websocket/public/trade)
- [Coinbase WebSocket channels](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels)
- [Hyperliquid WebSocket subscriptions](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)
- [Lighter WebSocket reference](https://apidocs.lighter.xyz/docs/websocket-reference.md)
- [OKX market data WebSocket channels](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-ws-order-book-channel)

## Adjusting Books for Trades

**Why.** On coalesced level-book venues the trade print arrives before the
throttled book update that reflects it, so the last published book shows
liquidity the trade already consumed.

**Behavior.** `MarketDataEngine` applies the trade to the feed's book before
dispatching the trade callback:

- A buy reduces the ask quantity at the trade price; a sell reduces the bid
  quantity. A level the trade size exhausts is clamped to zero.
- The trade also clears every level it printed through, whatever its size:
  with the best offer at 100, a buy at 101 removes all offers at 100, since
  the venue matched them first. This is the order-by-order trade rule (see
  [Removing Stale Orders](#removing-stale-orders-in-order-by-order-sources))
  applied to whole levels, so it also removes any bid above a trade or ask
  below it. These removals are expected on these venues and not logged.
- When the correction changes the book, the engine dispatches the trade
  callback, then a synthetic book callback so book subscribers refresh from
  the cleaned `Feed`. The synthetic `FeedBookUpdate` has `is_synthetic = true`
  and `update = None`; consumers that need source update fields must skip
  synthetic updates before reading `update`.
- Signal sampling counts the synthetic callback as a book update in the
  trade's packet: a `BookSampler` matching every book update samples it, and
  BBO samplers and lookaheads read the cleaned `Feed`, so a trade that moves
  the BBO counts as a BBO change. The venue's next book message remains the
  next source-of-truth book update.

**Where it applies** (`SourceExchange::trades_lead_the_book`):

- On: `BINANCE`, `BYBIT`, `HELLOTRADE`, `LIGHTER`, `OKX`, where trades
  reliably lead the next matching book reduction.
- Off: Coinbase, Hyperliquid, and Databento.
- Not needed: order-by-order venues (Kuru, KURU2, Perpl, Drake, Crystal),
  whose updates already carry the book change.

The timing analysis is in
[`crates/market_data/handling-leading-trades.md`](../../crates/market_data/handling-leading-trades.md).

## Removing Stale Orders in Order-by-Order Sources

Order-by-order venues rebuild the book from create, cancel, and trade events.
A missed cancel would leave a phantom order forever: the venue never resends
its book, and the recorder's minute book snapshots come from its own state.
So every consumer's feed infers and removes such orders from later evidence:

- A trade at P removes all bids above P and all offers below P, whatever its
  side. For a fill of a known maker order, P is the maker's resting price.
- An offer left resting at P removes all bids above P; a bid left resting at
  P removes all offers below P.
- Example: a trade or new offer at 100 removes bids at 101 and 102 but keeps
  bids at 100 and below.

Replay and live remove the same orders, the exchange simulator applies the
rule to its own book, and recorders apply it to their book snapshots. Level
venues get a parallel rule from their own deltas.
[Removal of stale orders and levels](../architecture/market-update-types.md#removal-of-stale-orders-and-levels)
is the full rule, its exceptions, and the log lines.
