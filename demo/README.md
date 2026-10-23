# MON paper market-making demo

This browser demo displays Coinbase MON-USD and Kuru MON-USDC books.
It computes a Coinbase-based fair value and displays paper quotes on Kuru.
It never signs or submits orders.

## Run

Run from the repository root:

```sh
python3 -m http.server 8000 --directory demo
```

Open `http://localhost:8000/index.html`.
The browser connects directly to both venue WebSockets.
The demo does not use a Rust backend.

## Inputs

| Input | Endpoint and subscription used by the page |
| --- | --- |
| Coinbase | `wss://ws-feed.exchange.coinbase.com`, `level2_batch`, `MON-USD` |
| Kuru | `wss://ws.kuru.io/ws`, `orderbook`, market `0x065c9d28e428a0db40191a54d33d5b7c71a9c394` |

These are the endpoints configured in `index.html`.
Their presence in the code does not confirm current public-feed availability.
The production Coinbase recorder uses Advanced Trade
(`wss://advanced-trade-ws.coinbase.com`) instead.

The page applies Coinbase venue snapshots and level updates.
It replaces the Kuru book on each book message.

## Fair value and quotes

The demo combines midpoint and a depth-walk price from Coinbase.
The depth target is 50,000 MON.
The demo uses the terminal price reached on each side.
Rust `PriceForSize` uses a volume-weighted average fill price.
The default weights are 0.2 for midpoint and 0.8 for depth price.
The weighting slider changes those values.

The required-edge slider defaults to 20 bps.
The demo uses a 50,000 MON position scale.
Entry skew is 0.5 and exit skew is 0.25.
These are demo constants, not Rust actor defaults.
Quote size is drawn at random from 9,000 to just under 11,000 MON.

```text
bid = fair_value * (1 - buy_edge_bps / 10000)
ask = fair_value * (1 + sell_edge_bps / 10000)
```

A long position widens the buy edge and reduces the sell edge.
A short position has the reverse effect.
At the demo position cap, only the side that reduces position remains active.
This demo mode rule differs from the production drawdown state machine.

## Paper fills

The demo checks whether the opposing Kuru price crosses a paper quote.
It then uses a random fill decision with a 1.5-second cooldown per side.
It clips the resulting position to the demo cap.

These fills do not use the Rust simulator's latency or queue model.
Use [strategy simulation](../docs/core-workflow/build-a-strategy.md) for reproducible backtests.

## Display and units

The shared ladder uses 29 rows around the Coinbase midpoint.
The five inner rows on each side use 1 bp spacing.
The nine outer rows use 2 bps spacing.
Connectors show the relationship between fair value and paper quotes.

Both books display quantity in MON.
Kuru price uses `raw / 1e18`.
Kuru quantity uses `raw / 1e10`.
The page excludes nonpositive Kuru quantities.

Each venue scales its own depth bars.
Equal bar widths across venues do not mean equal quantities.

## Production code

- [Market-data parsing](../crates/market_data) and [feed state](../crates/feed).
- [Signals](../crates/signals) and [actors](../crates/actors).
- [Strategy state](../crates/strategy) and [simulator](../crates/simulator).

The demo is a separate JavaScript implementation.
It omits production order management, drawdown controls, and transaction submission.
