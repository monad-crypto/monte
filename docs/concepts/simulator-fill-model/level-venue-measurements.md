# Level Venue Measurements

How each enabled level venue orders its trades against its book messages, and
the recordings that show it. Read this when checking a venue's setting or
enabling a new one; the model itself is in [Level Venues](level-venues.md).

## Contents

- [Summary](#summary)
- [How trades were matched](#how-trades-were-matched)
- [Per venue](#per-venue)
- [Enabling another venue](#enabling-another-venue)

## Summary

Each venue's book messages and book lead are set in
`QueueModel::for_instrument` (`crates/simulator/src/simulator/level_queue.rs`).

| Venue | Book messages | Order | Book lead |
| --- | --- | --- | --- |
| HelloTrade | Image of visible levels, every message | Trades first | none |
| Binance (spot, perpetual) | Image of 20 levels every 100 ms | Trades first | none |
| Bybit (spot, perpetual) | Changes every 20 ms | Trades first | none |
| OKX (spot, swap) | Changes every 100 ms | Trades first | none |
| Lighter | Changes | Trades first | none |
| Kraken (spot) | Changes | Trades first | none |
| Coinbase | Changes | Book usually first | 100 ms |
| Hyperliquid | Image of 20 levels a side | Book first | 5 ms |

## How trades were matched

- **Matching:** each trade is compared with the book message whose drop at
  the trade's price equals the trades there since the level last changed (the
  trade leads), or the trades there before it next changes (the book leads).
- **Data:** unless noted, the BTC figures are from 5.5 minutes recorded on
  2026-10-26 from 02:30:07 UTC, the recording the simulation fixtures are cut
  from.

## Per venue

### HelloTrade

- **Trades first.** Over 2026-10-20 to 10-22, 8,233 BTC trades came 50 ms
  (median) before the image that showed them, and 89 after.
- **Tiny prints.** Its 1e-8 BTC prints, twice a minute, are what the
  trade-through cap is for.
- **One order per level.** A level is almost always one order at a price with
  eight decimals, so an order of ours on a coarser tick is usually at the
  front of its own level.
- **No modify priority.** Live HelloTrade order entry sends a modify as a
  cancel and a new order, so it keeps no priority there either.

### Binance (spot and perpetual)

- **Perpetual: trades first.** A perpetual's image carries the exchange's
  transaction time in milliseconds, as its trades do. In 30 minutes of BTCUSDT
  perp on 2026-10-22, no image stamped after a trade arrived before it, out
  of 218,780 trades; 470 (0.21%) arrived after an image stamped in the same
  millisecond.
- **Spot: trades first.** Spot images carry no exchange time. In 30 minutes of
  spot BTCUSDT on 2026-10-25, 21,213 trades that cleared a level came before
  the image without it.
- **Levels no image showed.** Trades often print at a level posted and traded
  between two images. The model fills an order of ours resting there first,
  as it was there first.
- **Depth.** Twenty levels cover about $4 of a BTCUSDT book either side. An
  order of ours 0.25 bp from the midpoint is in view in 99% of images; at
  0.5 bp, about a third.
- **Zero prints.** It prints the odd trade with zero price and size, 9 of the
  12,644 in the perpetual fixture's minute. The simulator ignores them rather
  than read one as a print through everything better, which is a whole side
  of the book.

### Bybit (spot and perpetual)

- **Trades first.** 502 of 523 matched spot BTCUSDT trades and 3,211 of 3,491
  perpetual ones came first; their changes followed within 31 ms.
- **Depth.** Those are 50-level recordings. Since 2026-10-29 the recorder
  merges depths, and the top of the book also changes every 10 ms.

### OKX (spot and swap)

- **Trades first.** All 399 matched spot BTC-USDT trades came first, and
  3,264 of 3,545 swap ones. Their changes followed within about 100 ms.
- **The other 281 swap matches** came 250 ms apart at the median: too slow to
  be the book leading rather than a cancel and a later trade at the same
  price.
- **Older recordings.** Before the `books` channel, recordings held five-level
  images; the simulator reads those as images.

### Lighter

- **Trades first.** 2,589 of 2,592 matched BTC trades came first, their
  changes within 143 ms.

### Kraken (spot)

- **Trades first, on every pair recorded.** Of 439 matched trades across
  USDC/USD, BTC/USD, and ETH/USD, none came after the change that showed it,
  and none hit an already-empty level.
- **Timing.** Changes followed within 3.4 ms on USDC/USD, 22.2 ms on BTC/USD,
  and 6.0 ms on ETH/USD; 0.2 ms or less at the median.
- **Data.** Kraken has no MON market, so these are from USDC/USD on 2026-11-11
  from 05:29 UTC, and BTC/USD and ETH/USD the same day from 13:06
  ([Kraken](../../analysis/leading-trades.md#kraken)).
- **Depth.** BTC/USD and ETH/USD rest at the subscribed 1,000 levels a side,
  so on about a third of its book messages the recorder drops the level that
  fell out of depth and archives a removal for it. A replayed book matches the
  one it verified.

### Coinbase

- **Book usually first.** 436 of 598 matched BTC-USD trades came after the
  change that showed them: by 14 ms at the median, and under 90 ms for 99 in
  100. In the older fixtures, 29% and 40% did in 70 seconds of BTC-USD and
  ETH-USD.
- **The other 162 trades** came first, their changes up to 600 ms after.
- **Book lead:** 100 ms.

### Hyperliquid

- **Book first.** Each block's image comes about a tenth of a millisecond
  before that block's trades, for all 205 matched BTC trades.
- **Depth.** 20 levels a side, in whole dollars on BTC.
- **Book lead:** 5 ms.

## Enabling another venue

- **Check how its trades are ordered against its book messages** first, as
  above.
- **Databento** sends only its best level, so an order of ours off the touch
  would always be out of view.
