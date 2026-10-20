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

## Expected output

`signals.csv` is the 258-row end-to-end signal sampling snapshot generated from this
wire fixture through the production HelloTrade writer. It samples every book
snapshot and normalized live trade, with BP, BQ, AQ, AP, signed trade quantity,
and trade price. Initial trade history and snapshot-end markers produce no
trade signals. Each instrument's last event is the exclusive replay end.
Every captured book value, trade price, and trade quantity magnitude has been
checked against the original wire message with the same receive timestamp.

## Run

```sh
cargo build --release -p algo-mm-market-data-archive --bin hellotrade_market_data_writer -p algo-mm-signal-sampling --bin signal_sampling
PYTHONPATH=src python3.12 -m unittest tests.test_hellotrade_signal_sampling
```

Set `UPDATE_HELLOTRADE_FIXTURE=1` to regenerate the CSV. Review every changed row
against `messages.jsonl` before accepting a new snapshot.

## Cancellation coverage

The cancellation regression test inserts synthetic negative-quantity copies
immediately after positive trades in `messages.jsonl`, covering initial history
and live prints across symbols. The writer retains these corrections and emits
status diagnostics. Replay skips them with a warning and must reproduce all 258
rows of `signals.csv` exactly, including book context and signed trade impulses.
The original recorded fixture and snapshot remain unchanged.
