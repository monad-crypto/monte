# Market Data

Market data enters the strategy layer as normalized `MarketDataPacket` values.
Exchange-specific parsing happens before this point. Once a packet reaches
`MarketDataEngine`, replay, simulation, signal sampling, and live trading should use
the same feed and signal path.

## Contents

- [Instruments](#instruments)
- [Packets And Updates](#packets-and-updates)
- [Exchange Feed Semantics](#exchange-feed-semantics)
- [Feed State](#feed-state)
- [Adjusting Books for Trades](#adjusting-books-for-trades)
- [Removing Stale Orders in Order-by-Order Sources](#removing-stale-orders-in-order-by-order-sources)
- [Historical Files](#historical-files)

## Instruments

Instrument ids use `EXCHANGE.SYMBOL` form, for example:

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
  aggregate price levels: an initial snapshot followed by incremental level
  updates, throttled or coalesced to a cadence. Public trades arrive on a
  separate stream. Because the two streams are independent, a trade can arrive
  before the next book update that removes or reduces the displayed level. This
  is the timing gap that [Adjusting Books for Trades](#adjusting-books-for-trades)
  compensates for. Binance, Bybit, Coinbase, Lighter, and OKX use this model.
  Hyperliquid is a variant: its `l2Book` feed is snapshot/block oriented rather
  than a throttled depth stream, so it should not be assumed to behave like the
  CEX depth streams.
- **Order-by-order books (on-chain CLOBs).** The book is reconstructed from
  individual order creation, change, cancellation, and trade events sourced from
  chain blocks (EVM RPC `newHeads`). Each event carries its own book-state
  change, so the book and trades stay consistent within a source event and no
  leading-trade correction is needed. Their cadence is block time rather than a
  fixed millisecond interval. Kuru, Perpl, Drake, and Crystal use this model.
  Because events can in principle be missed, these feeds get the
  [stale-order safeguard](#removing-stale-orders-in-order-by-order-sources).

| Venue | Instrument examples | Feed model | Feeds / channels used | Publish behavior |
| --- | --- | --- | --- | --- |
| Binance | `BINANCE.MONUSDTP` | Coalesced level book | Multiple streams on one connection: partial depth and trades. Current code uses top-20 depth at `100ms`. | Partial-depth streams publish the top levels as a pulsed snapshot at a fixed cadence. Trade streams publish raw trades separately. |
| Bybit | `BYBIT.MONUSDTP` | Coalesced level book | `orderbook.50.<symbol>` and `publicTrade.<symbol>`. | A level-50 snapshot followed by incremental deltas, pushed at high frequency when the book changes. Trade messages are pushed separately and may contain multiple trades. |
| Coinbase | `COINBASE.MONUSD` | Coalesced level book | `level2`, `market_trades`, and `heartbeats`. | `level2` provides a snapshot plus absolute-quantity level updates and guarantees delivery of book updates. `market_trades` is a separate trade feed batched on a short interval. Coinbase trade `side` is the maker side. |
| Hyperliquid | `HYPERLIQUID.MONUSDCP` | Snapshot/block level book | `l2Book`, `bbo`, and `trades`. | `l2Book` publishes full book snapshots and is snapshot/block oriented. `bbo` only publishes when the BBO changes on a block. Trades arrive on a separate feed. |
| Lighter | `LIGHTER.MONUSDCP` | Coalesced level book | `order_book/{market_index}` and `trade/{market_index}`. | Order-book changes are batched at a short interval. Trade data is published separately; observed data often has a book update in the same packet or immediately after a trade. |
| OKX | `OKX.MONUSDTP` | Coalesced level book | `books` and `trades`. | `books` publishes an initial 400-depth snapshot and then absolute level updates at a short fixed cadence. Trades are pushed whenever trades occur and may be aggregated. |
| Crystal | `CRYSTAL.MONUSDC` | Order-by-order (on-chain) | Monad `monadNewHeads` (finalized blocks); on-chain `OrdersUpdated` and `Fill` logs. | Decodes per-order place/cancel/decrease from `OrdersUpdated` and combined trade+order updates from each `Fill` (the aggregate `Trade` log is dropped). Replay seeds from periodic per-order snapshots reconstructed by an on-chain FIFO linked-list walk. |
| Drake | `DRAKE.MONUSDCP` | Order-by-order (on-chain) | EVM RPC `newHeads`; on-chain order events. | Same shape as Kuru and Perpl: typed order add/change/cancel deltas plus combined fills. |
| Kuru | `KURU.MONUSDC` | Order-by-order (on-chain) | Monad `monadNewHeads` (finalized blocks); on-chain order and trade events. | Emits incremental `OrderBookUpdate` deltas per source event (create, flip-create, cancel, trade) and pulsed full snapshots at minute boundaries. A trade arrives combined with its book delta in one update. |
| Perpl | `PERPL.MONUSDCP` | Order-by-order (on-chain) | EVM RPC `newHeads`; on-chain order lifecycle events. | Emits incremental order deltas per source event (placement, change, cancellation, authority cancel, expiry) plus periodic snapshots. Maker fills arrive as a combined order-and-trade update. Note `OrderExpired` is a source-driven event, distinct from the inferred stale-order removal below. |


Two additional sources are historical-only and are not part of the live
comparison above: **Databento** (top-of-book L1 plus trades) and **HelloTrade**
(public snapshots plus trades over WebSocket). Both replay into the same
normalized packets and resolve to `SourceExchange::Other`.

Relevant public documentation:

- [Binance Spot WebSocket streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)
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
trade size exhausts it. When this correction changes the book, the engine
dispatches the trade callback first, then a synthetic book callback so signals
subscribed to book updates can refresh from the cleaned `Feed`. The synthetic
`FeedBookUpdate` has `is_synthetic = true` and `update = None`; consumers that
need source update fields must skip synthetic updates before reading `update`.
Signal sampling `BookSampler`s ignore synthetic callbacks, so these callbacks refresh
book-derived signal values without firing book-sampler indicators by themselves.
The next exchange book message remains the next source-of-truth book update.

**Where it applies.** Enabled for `BINANCE`, `BYBIT`, `LIGHTER`, and `OKX`,
where the empirical timing analysis shows trades reliably lead the next matching
book reduction. It is disabled for Coinbase and Hyperliquid, where the observed
relationship is less consistently a clean leading-trade pattern, and it is
unnecessary for the order-by-order sources (Kuru, Perpl, Drake, Crystal), whose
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
logs each removal as a `WARN` line in the strategy log, which the viewer shows.
The exchange simulator keeps its own copy of the book for queue positions and
applies the same rule to it, so a stale order cannot reject a simulated
post-only order or take a fill after the feed has dropped it.
Every order-by-order recorder also removes these orders from the state used
for new snapshots and checkpoints, by the same rule, so later snapshots do not
restore them.

**Where it applies.** Every order-by-order source: Kuru, KURU2, Perpl, Drake,
and Crystal. It does not apply to level-book feeds, whose updates do not say
which orders are stale; a crossed level book is held by the
[crossed-book rule](../architecture/feed-validity.md#crossed) instead.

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

Historical readers turn persisted Avro files into normalized packets. Avro
parsing is outside `MarketDataEngine`; profiling at the engine boundary measures
signal and feed work, not file parsing.

See [Replay Vs Live](replay-vs-live.md) and [Feed Replay](../core-workflow/feed-replay.md).
