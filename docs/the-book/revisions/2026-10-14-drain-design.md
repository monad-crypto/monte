# Drain accounting audit — fixed design, 14 October 2026

This document was written before running `drain_audit.py`. The original thesis remains the hypothesis under test: recurring liquidity providers select successful launches while remaining economically flat and leaving losses with other traders. This audit does not assume that hypothesis is true.

## Fixed scope

- Common observation cutoff: block **87,700,165**, the minimum explicitly saved collection head in the main curve and side-liquidity metadata and graduated-pool collection. Later events are excluded. The side-event file has no collection-head field; its events are truncated to this same block.
- Cohort: the 153 graduated held-out launch tokens in the saved `postgrad.json`, matched to main-window launch records. The frozen 259-rig and 1,357-early-buyer lists in `frozen/2026-10-13.json` are used without change.
- Historical curve cash flows use each launch's first 24 hours, matching the original graduation cohort. Graduated and side-pool events end at the common cutoff.
- Groups, first match: creator, frozen rig, frozen early buyer, high-frequency wallet (more than ten main-window ETH launches in curve-recipient or graduated-pool-transaction records), and low-frequency residual. An unavailable transaction initiator is a separate unknown group. These are address classifications, not validated human/bot identities or beneficial-owner classifications.

## Accounting rules

1. Report native ETH, WETH and USDG separately. Native-ETH-denominated event flow is not complete wallet profit: gas, transfers, external venues, hook charges and beneficial ownership remain incomplete.
2. Report signed token changes from the observed events as **partial token-flow balances**, never measured holdings. Transfers are not available for every group and venue. Negative partial balances diagnose missing inventory sources; they are not short positions.
3. Side LP principal is reconstructed from liquidity change, range and pre-event square-root price. The position key uses the on-chain LP sender, ticks and salt; transaction initiators are not part of this key. Position attribution follows the first known add initiator provisionally; ownership transfers are not observed. Unknown initiators never default to the shared PositionManager or residual traders.
4. Estimated fee accrual is recorded in its payment currency. Token fees are not added to native ETH cash. Allocation by pre-swap active liquidity is approximate because it omits within-swap tick crossings, protocol fees and ownership changes; it is never labelled realized fee income.
5. Graduated-pool principal at cutoff is computed from net liquidity in every saved range and the last pre-cutoff square-root price. It excludes uncollected fees. The legacy graduation-plus-swap quote ledger is reported separately; its difference from principal is not assigned to side-pool reserves.
6. Additional graduated-pool liquidity additions and removals are measured separately. The first LP event in each pool represents the graduation's internal transfer and is not charged to its transaction initiator as personal funding. Saved LP events do not identify position owners, so these flows are not assigned to a retail/rig profit table.

## Conditional exit scenarios and proof limits

All 120 orders are appropriate only for known holdings and a closed five-group inventory. This saved data does not meet that condition. The audit therefore reports two explicitly conditional liquidation scenarios, using positive partial token-flow balances, fixed pool liquidity, and the stated launch fee/tax haircut. These are illustrations of price impact, **not bounds on actual trader losses or P&L**, and do not close unknown actors or LP positions. Negative partial balances are disclosed and skipped rather than treated as actual shorting. Native event flow plus a scenario exit receipt is labelled a partial-flow scenario total.

Tests of the original claim are reported component by component. Near-zero aggregate event flow, even if reproduced, cannot prove delta neutrality. Proof would additionally require reconciled inventory, transfers, acquisition costs, LP rights, fees, and any offsetting exposures.

## Reproducibility and validation

The script records input SHA-256 hashes, group counts, event coverage, skipped assets, unknown initiators and partial-balance diagnostics. It verifies event cutoff, non-negative final pool liquidity, and the monotonic first/last conditional receipt property. It performs no transactions and modifies no source data. Read-only transaction lookups may recover missing initiators; any unrecovered ones remain unknown.
