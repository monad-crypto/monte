# Quote-only v4 LP: observed price-boundary exit chronology

This replay uses the same 24-hour Robinhood Chain birth sample as the [high-fee activity screen](90-high-fee-lp-screen.md). It proposes one adjacent tick-spacing interval of **single-sided USDG or ETH** liquidity outside each pool's price at the **completed positive-seed block**. The entry price must be strictly outside the band on the quote side. The event helper (`v4_quote_boundary_replay.py`) uses exact Uniswap v4 TickMath `sqrtPriceX96` bounds and later-block Swap prices to date (1) first contact with the entry edge, (2) strict interior activation, (3) full conversion to token at the far edge, and (4) a return to full quote at the entry edge *after* activation. The pool-level CSV (`v4-quote-boundary-replay-24h.csv`) includes the observed boundary block/time and an explicit 30-minute cap block.

Among **880** legal adjacent quote-only entries in zero-hook static-fee **≥70%** pools:

| Time after completed entry block | Interior activated | First price-boundary exit | Full token first | Back to full quote first |
| ---: | ---: | ---: | ---: | ---: |
| 5 minutes | 34 | 25 | 23 | 2 |
| 10 minutes | 50 | 37 | 35 | 2 |
| 30 minutes | 65 | 52 | 50 | 2 |

The first price-boundary exit is whichever of full token or post-activation full quote occurs first. “Full” describes the **LP principal inventory** at the exact band edge; accrued fees could still contain either currency. Some positions later reach the other edge; those later events do not change the first-exit count. Applying a **provisional** own-pool raw-liquidity exit below 75% of the observed peak and a 30-minute cap to all 880 pools gives **47 full-token, 2 back-to-quote, 71 liquidity, and 760 cap** exits. For just the 65 activated by 30 minutes, the corresponding first reasons are **47 / 2 / 5 / 11**. The LP signal tracks other users' pool liquidity, not ownership of a suspected operator. The token-wide dynamic LP proxy remains birth-cohort-bounded and unsuitable as a verified capital exit signal.

The 30-minute cap is mapped to the **first block whose timestamp is at or after** the scheduled deadline, with an archive snapshot after that block completes. The read-only cap resolver (`resolve_rh_time_cap_blocks.py`) proved each mapping with adjacent block headers; it does not infer transaction order inside the cap block. All 880 pools have complete 30-minute Swap observation. This is a historical path screen: the proposed LP was never minted, and adding it can change routing, price, token inventory, and fee allocation. No LP fees, liquidation proceeds, or profit are established by these counts.
