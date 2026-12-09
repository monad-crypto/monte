# The book

Forensic record of how newly launched tokens are worked, written from public chain data. Each chapter can be read on its own. The Kingmakers manuscript that this record supports is [Kingmakers](../kingmakers.md).

The committed chapter list is [00-index.md](00-index.md), from [`staccDOTsol/the-book`](https://github.com/staccDOTsol/the-book/tree/kingmaker-test) branch `kingmaker-test` at [`41bcd39`](https://github.com/staccDOTsol/the-book/commit/41bcd39cb8acfb914075c5406be66b3831017942). Chapters 80, 100, and 110 were in the working tree at `~/the-book` and were not in that commit. The definitions file, the results memo, and the October revision notes were the same way: definitions and results from that commit, the 19 October results section from the uncommitted diff, and the revision notes from the untracked working tree.

The public-docket chapter was not included. Code, query dumps, Foundry broadcast output, and build artifacts were not included. A relative link that pointed at a script or result file in the original repo now points at that file on the commit above.

## Chapters

| Chapter | What it is |
| --- | --- |
| [Definitions](definitions.md) | Rules fixed before outcomes were computed, including the five amendments |
| [Results](results.md) | Risk-set result, drain ledger, and the 19 October first-seconds check |
| [00 Index](00-index.md) | Committed record index |
| [40 XGAS.DEV](40-onchain-xgasdev.md) | Launch forensics and five market-structure indicators |
| [50 Cluster](50-cluster.md) | Wallet activity, funding, and the public-router correction |
| [60 Launch replay](60-launch-replay.md) | LAUNCH pool signals and price-print limits |
| [70 Cadence matrix](70-cadence-matrix.md) | Historical token-swap comparison on a frozen pool set |
| [80 Portfolio 104](80-portfolio-104.md) | Cash sensitivity of a $104 replay (working tree) |
| [90 High-fee LP screen](90-high-fee-lp-screen.md) | 24-hour v4 no-hook high-fee LP firehose |
| [95 Fee cutoff](95-v4-fee-cutoff-sensitivity.md) | Static-fee cutoff sensitivity |
| [100 Quote-boundary exits](100-v4-quote-boundary-exits.md) | Quote-only v4 LP exit chronology (working tree) |
| [110 Shadow fees](110-v4-shadow-fees-and-cashout.md) | High-fee quote-only fee share and cashout (working tree) |
| [120 Pons hook](120-pons-hook-and-burst-universe.md) | Graduation hook, fee routing, and the burst universe |
| [130 Lower-fee replay](130-lower-fee-burst-lp-replay.md) | Lower-fee LP marks after funded bursts |
| [140 Two-fee model](140-nothingburger-two-fee-arb-model.md) | Creator-tax and LP-fee route math |
| [150 Counterfactual replay](150-nothingburger-counterfactual-replay.md) | One-wallet historical-shock replay |
| [160 Every-launch plan](160-pons-every-launch-pool-plan.md) | Factory discovery and position gas at every-launch cadence |

## Revision notes

| Note | What it is |
| --- | --- |
| [14 October design](revisions/2026-10-14-design.md) | Recorded sensitivity design |
| [Drain design](revisions/2026-10-14-drain-design.md) | Drain accounting audit, fixed before the run |
| [Mechanism plan](revisions/2026-10-14-mechanism-plan.md) | Same-transaction mechanism audit |
| [Same-day momentum](revisions/2026-10-14-same-day-momentum.md) | Same-day momentum match |
| [19 October design](revisions/2026-10-19-design.md) | First seconds after graduation, fixed before the run |
| [19 October revision note](revisions/2026-10-19-revision-note.md) | What changed in the manuscript that day |
