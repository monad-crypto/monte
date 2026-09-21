# HelloTrade public-feed capture

`messages.jsonl` records a one-minute unauthenticated production WebSocket session
from `wss://marketdata.app.hello.trade/ws` on 2026-09-21. Each line preserves the
server message and the local nanosecond receive timestamp. Subscriptions cover
BTC, ETH, SOL, QQQ, SPY, NVDA, TSLA, EWY, AMZN, XAU and XAG, with 20-level book
snapshots at the documented 100 ms interval and recent/live trades.

This is the wire-behavior baseline preceding the parser implementation. Book
levels contain bid/ask prices and quantities. Trades contain price and unsigned
quantity: the feed does not supply aggressor side or trade IDs. Zero quantities
mark the end of the initial trade snapshot; negative quantities are corrections.

Sources:
- https://docs.hello.trade/developer-tools/websocket-api/market-data/partial-order-book
- https://docs.hello.trade/developer-tools/websocket-api/market-data/live-trades
