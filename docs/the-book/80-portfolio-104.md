# $104 portfolio replay: cash sensitivity, not observed returns

This replay starts with **$104 USDC** and reserves **25% of then-available cash** at each Robinhood Chain Uniswap v4 signal. The sample runs from **2026-10-02 04:17:55 UTC to 2026-10-03 04:17:55 UTC**. It independently checks 160 combinations: 3–6 distinct pools, 60/120/180/300/600-second entry windows, and exit when frozen secondary-pool liquidity remaining first falls below 95/90/85/80/75/70/60/50% of its observed peak. A 30-minute maximum hold supplies an exit event if the liquidity threshold is not crossed. The entry check requires positive LP in an entry-known static high-fee pool; there is **no minimum USD deposit floor**. The [chain event matrix](https://github.com/staccDOTsol/the-book/blob/41bcd39cb8acfb914075c5406be66b3831017942/forensics/results/threshold-matrix-24h-no-floor-30m.json) supplies the signals and exits, and the compact 160-cell cash table (`portfolio-104-no-floor-30m.csv`) gives the four price-missing scenarios for each rule.

For a price comparison, the replay uses the first complete Mobula one-minute bar whose **start is strictly after** each event, with a maximum 120-second lag. It reserves buy cash at the chain signal but makes modeled sell proceeds available only when that later exit bar starts. An event without a paired entry and exit bar remains **unpriced**. The main conservative sensitivity assumes **$0 returned** from each such exit; an alternative assumes exactly the original principal is returned at the next minute boundary. Missing historical bars are **not evidence that a Fomo quote failed or the token rugged**. These assumptions are neither bounds on the true return nor actual trades.

At the **3 pools / 300 seconds / 75% remaining** rule, the matrix has **49 signals and 49 exits**: 10 frozen-pool liquidity exits and 39 maximum-hold exits. Thirty-nine exits have paired later bars; **10 have no usable pair**. Peak overlap is five positions. Every new buy is recalculated as 25% of the cash available in its own scenario.

| Assumption for the 10 unpriced exits | Gross bar-price proxy end cash | End cash with 0.87506975 LAUNCH factor applied to priced exits |
| --- | ---: | ---: |
| $0 returned | **$11.384709** | **$3.926481** |
| Original principal returned | $103.827724 | $39.971229 |

At 75% remaining, the same conservative $0-for-unpriced and LAUNCH-factor scenario varies sharply by entry rule:

| Entry rule | Signals | Unpriced exits | Modeled end cash |
| --- | ---: | ---: | ---: |
| 3 pools / 300s | 49 | 10 | $3.926481 |
| 4 pools / 300s | 21 | 3 | $27.262350 |
| 5 pools / 300s | 10 | 0 | $117.299905 |
| 5 pools / 600s | 20 | 3 | $41.485446 |
| 6 pools / 600s | 9 | 0 | $91.413904 |

The 5/300 value is a one-day, in-sample price-bar scenario. Its ten paired bars do not establish that $26-sized Fomo routes were available at those times.

### Later-candle sensitivity for 3/300

Of the ten exits unpriced under the two-minute candle limit, eight have a later candle in the cached period. Seven occur within 30 minutes; the eighth occurs about 7 hours 44 minutes after the planned exit. One of the seven within 30 minutes shares its first later candle with the entry, so it cannot provide an entry-to-exit return. Allowing a candle delay up to 30 minutes therefore prices **45 of 49** exits and leaves **four** under the assumed $0 recovery. With the same 25%-of-available-cash rule and proceeds available only at the later candle, this sensitivity ends at **$19.655421 gross** or **$6.625106** with the LAUNCH factor. The lag comparison (`portfolio-104-3-300-candle-lag-sensitivity.json`) records both settings. Those later candles are evidence of later trading, not an executable quote at the scheduled exit.

The factor is the cash return ratio from one much later actual LAUNCH $4 round trip ($3.500279 returned). Applying it to every priced replay exit is only a cost sensitivity; it does not estimate each route's fee or slippage. The principal-return scenario leaves unpriced exits flat before any cost factor. None of these four end-cash figures is observed or expected portfolio PnL. One selected 24-hour window, missing bars, one-minute price resolution, unknown $-sized Fomo fills, and the absence of a validated tradeable quote at each event prevent a profitability conclusion. Comparing 160 alternatives on the same period can also select a favorable rule by chance.

The replay code (`portfolio_replay.py`) and cash-path tests (`test_portfolio_replay.py`) preserve the time ordering and independently resize buys under each scenario. Reproduction requires historical OHLC cache for all signaled tokens; the local cache is excluded from the repository, and the tracked CSV is the compact recorded result.
