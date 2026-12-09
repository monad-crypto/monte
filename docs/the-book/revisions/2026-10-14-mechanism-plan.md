# Same-transaction mechanism audit

Recorded 14 October 2026 before computing this audit's results. This is a new exploratory check of the original kingmaking hypothesis, not a preregistered confirmation or a replacement for the frozen analyses.

Use the main-window archived launch, curve-trade, side-pool liquidity and side-pool event files. Fix the common cutoff to block 87,700,165 and retain the first 24 hours of each launch. The evaluation cohort is the second half of native-ETH launches, using the existing 259 frozen rigs. Also report the existing four-parameter subgroup separately.

Identify native-ETH, zero-hook v4 side pools that received a positive liquidity addition from a frozen rig. Join each positive LP event to its transaction sender by pool and transaction hash. Retain subsequent token-input/ETH-output swaps only while some position originally added by a rig still has positive liquidity. That position-origin label does not establish continuing beneficial ownership or fee entitlement.

Join curve buys and side-pool token sells on exact transaction hash and token. Report all coincidences, log ordering, exact aggregate token-quantity equality, actual curve input and pool ETH output, and whether graduation occurred in that transaction. Distinguish curve-buy-before-side-sell paths from other ordering. Report counts and quote amounts; do not call coincidences arbitrage, profit, common ownership, or proof of a causal effect on graduation. A complete transfer/settlement trace is required for stronger route attribution.

Preserve negative findings. The absence of a route in this native zero-hook subset does not exclude multi-transaction, other-quote, v3, hooked, signal, or off-chain mechanisms. Record source hashes and deterministic candidate examples for receipt validation.
