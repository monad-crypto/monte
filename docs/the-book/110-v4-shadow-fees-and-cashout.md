# High-fee quote-only LP: fee share, exit inventory, and cashout

This follow-up uses the same Robinhood Chain 24-hour cohort and one-interval, adjacent, USDG/ETH-only proposed position as the [activity screen](90-high-fee-lp-screen.md). The exact TickMath entry check confirms that **all 880 legal birth-block ranges are 100% quote asset** at the completed birth-block price. A transaction landing two blocks later would still mint quote-only in **873** original ranges; the other **7** must be repriced or skipped. This replay skips them. A live implementation must read the price again immediately before minting.

The [price-boundary chronology](100-v4-quote-boundary-exits.md) exits on the first complete conversion to token, first return to quote after activation, an own-pool net-liquidity fall below 75% of its observed peak, or a 30-minute cap, whichever is first. The 75% setting is a sensitivity choice, not an identified optimum. Liquidity is observed at completed blocks. The cash replay allows a burn in the next block and spends proceeds only after that block completes.

## Historical fee share is mostly token-denominated

The [fee allocator](https://github.com/staccDOTsol/the-book/blob/41bcd39cb8acfb914075c5406be66b3831017942/forensics/v4_shadow_lp_fees.py) reconstructs historical LP liquidity across the proposed interval and assigns a hypothetical position its share of fees on the observed in-band portion of each Swap. It applies actual static and protocol fee pips, credits fees in the **input currency**, stops at the first exit, and values inventory at the historical post-Swap spot price. A $104 wallet starting with 25% of available cash produced 873 valid original-band entries. Under the 75%-remaining/30-minute exit rule, **81** historical Swaps overlapped its ranges before exit; three passed through a band with **zero historical active liquidity**, where fee attribution after injecting a new LP is unidentified. The fixed-history spot tally marked exit principal at **$3,757.59** and modeled fees at **$128.65** across recycled positions. Those are cumulative position flows, not a $3,886 wallet balance.

The dynamic wallet matrix (`v4_shadow_wallet_matrix.py`) recalculates each stake from cash actually available after earlier spot-marked exits. It uses a $104 starting balance, a two-block mint delay, the same exit rule, $2,600/ETH, and a sampled add-plus-remove gas proxy of **0.000013802 ETH** per entered position. It omits token liquidation impact and liquidation gas. Selected outputs:

| Share of available cash per entry | Entered | Final wallet at historical exit spot marks |
| ---: | ---: | ---: |
| 0.5% | 873 | $104.54 |
| 1% | 873 | $117.65 |
| 2.5% | 873 | $124.14 |
| 5% | 873 | $111.16 |
| 25% | 859 | $68.10 |

The **2.5% spot-mark peak is not realized profit**. In thin high-fee pools, swapping fee tokens back to USDG/ETH can return far less than the marginal pool price. A historical same-pool Quoter replay (`v4-quote-wallet-2p5-revert-sensitivity.json`) for the 2.5% wallet, with token exits priced at the observed chain state, gives **$26.52** final cash when eight reverted token routes receive zero proceeds. Re-running the cash path while generously giving those eight their historical spot marks yields **$30.67**. Both include the sampled mint-and-burn gas, omit liquidation gas, and use the modeled fee tokens. Forty-seven token exits returned nonreverting same-pool quotes. Other routing could recover more value, and injecting the position would itself change subsequent swaps and prices. These are route sensitivities, not executable counterfactual returns.

Two local historical-block fork examples show why the fixed-history fee mark needs validation. In a 97% fee pool, a **$3.996** USDG-only mint followed by the exact signed historical swap and immediate burn returned **$3.805908 USDG plus 173,137.997764 tokens**. Fee-growth accounting attributed **167,943.857831** of those tokens to LP fees. The local same-pool quote to sell all withdrawn tokens was **$0.183113**, leaving **$3.989021 before gas**, a **$0.006979 loss**; sampled mint/burn gas adds about **$0.036**. Other same-token pools available at that block were checked, and no tested single-pool route improved the result; a multi-hop route was not tested. In another 89% fee pool, the injected $3.999131 LP materially changed the historical swap path and exited near its initial quote amount plus a tiny token fee, losing roughly gas. Neither immediate-burn example follows the full 30-minute exit policy; they validate fee and routing mechanics, not the day's strategy PnL.

The high-fee firehose therefore has **no demonstrated positive executable return**. The next comparison concentrates on fast 4–5-pool token bursts and lower-fee, zero-hook LP destinations, with fee income measured against the quote capital available only after each signal block.
