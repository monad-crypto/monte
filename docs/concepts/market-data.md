# Market Data

Market data enters the strategy layer as normalized `MarketDataPacket` values.
Exchange-specific parsing happens before this point. Once a packet reaches
`MarketDataEngine`, replay, simulation, SignalDump, and live trading should use
the same feed and signal path.

## Contents

- [Instruments](#instruments)
- [Packets And Updates](#packets-and-updates)
- [Exchange Feed Semantics](#exchange-feed-semantics)
- [Feed State](#feed-state)
- [Adjusting Books for Trades](#adjusting-books-for-trades)
- [Removing Stale Kuru Orders](#removing-stale-kuru-orders)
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

This section records the public-feed behavior that matters when comparing trade
updates with book updates. It was last reviewed on 2026-06-23.

For most level-book CEX feeds, book updates are throttled or coalesced while
trade updates are published from a separate trade stream. That means a trade can
arrive before the next book update that removes or reduces the displayed level.
Hyperliquid is different: its book feed is block/snapshot oriented and should
not be assumed to behave like the throttled CEX depth streams.

| Exchange | Instrument examples | WebSocket feeds used | Publish behavior |
| --- | --- | --- | --- |
| Binance | `BINANCE.MONUSDTP` | Multiple streams on one connection: partial depth and trades. Current code uses top-20 depth at `100ms`. | Partial-depth streams publish top levels at a fixed cadence. Trade streams publish raw trades separately. |
| Bybit | `BYBIT.MONUSDTP` | `orderbook.50.<symbol>` and `publicTrade.<symbol>`. | Level-50 order book updates are pushed at high frequency when the book changes. Trade messages are pushed separately and may contain multiple trades. |
| Coinbase | `COINBASE.MONUSD` | `level2`, `market_trades`, and `heartbeats`. | `level2` provides absolute level quantities and guarantees delivery of book updates. `market_trades` is a separate trade feed batched on a short interval. Coinbase trade `side` is the maker side. |
| Hyperliquid | `HYPERLIQUID.MONUSDCP` | `l2Book`, `bbo`, and `trades`. | `l2Book` is snapshot/block oriented. `bbo` only publishes when the BBO changes on a block. Trades arrive on a separate feed. |
| Lighter | `LIGHTER.MONUSDCP` | `order_book/{market_index}` and `trade/{market_index}`. | Order-book changes are batched at a short interval. Trade data is published separately; observed data often has a book update immediately after a trade. |
| OKX | `OKX.MONUSDTP` | `books` and `trades`. | `books` publishes an initial 400-depth snapshot and then absolute level updates at a short fixed cadence. Trades are pushed whenever trades occur and may be aggregated. |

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

This lets SignalDump and strategy replay see the same book state that actors
would see live.

## Adjusting Books for Trades

For `BINANCE`, `BYBIT`, `LIGHTER`, and `OKX`, `MarketDataEngine` applies public
trade impact directly to the feed's local book before dispatching the trade
callback. A buy trade reduces the displayed ask quantity at the trade price, and
a sell trade reduces the displayed bid quantity at the trade price, clamping the
level to zero when the printed trade size exhausts it.

See
[`crates/market_data/handling-leading-trades.md`](../../crates/market_data/handling-leading-trades.md)
for the empirical timing analysis that motivates local leading-trade handling.

When this local correction changes the book, `MarketDataEngine` first dispatches
the trade callback, then dispatches a synthetic book callback so signals
subscribed to book updates can refresh from the cleaned `Feed`. The synthetic
`FeedBookUpdate` has `is_synthetic = true` and `update = None`; consumers that
need source update fields must skip synthetic updates before reading `update`.
SignalDump `BookSampler`s ignore synthetic callbacks, so these callbacks refresh
book-derived signal values without firing book-sampler indicators by themselves.
The next exchange book message remains the next source-of-truth book update.

This behavior is currently disabled for Coinbase and Hyperliquid based on the
linked timing analysis, and for Kuru and Perpl because their normalized order
updates already carry the book-state changes from the source events.

## Removing Stale Kuru Orders

A missing cancellation can leave a stale order in the Kuru book. Before applying
an incoming trade or order creation, the parser removes resting orders that
conflict with the event price:

- A trade at price P removes all bids above P and all offers below P, regardless
  of the trade side.
- A new offer at P removes all bids above P.
- A new bid at P removes all offers below P.

These comparisons are strict. Orders at P remain unless the incoming event
itself changes or removes them. The rule removes every order at each affected
price and also applies to flip-order creation events. A cancellation does not
trigger this rule.

For example, a trade or new offer at 100 removes bids at 101 and 102, but keeps
bids at 100 and below. A trade or new bid at 100 removes offers at 98 and 99,
but keeps offers at 100 and above.

The parser sends inferred order removals before the incoming event, so replay
and live consumers receive the same book corrections. These removals do not
create trades or source cancellation events. The writer also removes these
orders from the state used for new snapshots and checkpoints, so later
snapshots do not restore them.

This rule does not recover missing events or prove that an archive is complete.
A stale order can remain until a later trade or order creation crosses its
price. Raw archived events and existing snapshots remain unchanged. Stored
hourly statistics must be regenerated with the updated parser to reflect the
corrections.

See [Removal of stale Kuru orders](../architecture/market-update-types.md#removal-of-stale-kuru-orders)
for update types and regression capture results.

## Historical Files

Historical readers turn persisted Avro files into normalized packets. Avro
parsing is outside `MarketDataEngine`; profiling at the engine boundary measures
signal and feed work, not file parsing.

See [Replay Vs Live](replay-vs-live.md) and [Feed Replay](../core-workflow/feed-replay.md).
