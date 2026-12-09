# Revision note, 19 October 2026

For the comment on the Ledger submission of *Kingmakers: Liquidity Rigs and Which Identical Charts Run*. The revised manuscript replaces the 14 October draft (public gist `d188f1d24a0265c2ed533347cbcae47a`, which that draft matched line for line).

## What prompted it

An outside reader replicated the graduation effect on an independent copy of the chain and raised three points: the paper never says who the king is; no copy of the signal is profitable, so the effect cannot be used to pick winners; and the causal chain is weak, because rigs often arrive late and an automated sell lands within seconds of graduation.

## What changed

1. **The king is defined** (Introduction). The king is the chart that graduates and the wallet that created it; graduation is the only outcome the launchpad rewards, and the creator tax is charged in that wallet's name. The kingmaker is the rig. The paper now says in words that it makes no claim that a follower of the blessing profits; the follower is the buyer in the first seconds after graduation.
2. **Creator tax restored to the ledger** (Table "Who pays"). Creator tax charged on the 153 graduated curves is 42.98 ETH and the trade fee 26.43 ETH, shown as charges, not address flows. Creators' trading flow is −68.23 ETH; credited with the whole tax they are at −25.25 ETH of observed flow. The archive cannot show whether the tax was claimed.
3. **New result: the first seconds after graduation** (new Section, new table, new note 25). Design recorded before the run, same cohort, groups and cutoff as the ledger. The reader's sell replicates: the first sell lands within five seconds of pool creation on 150 of 153 graduates, at a median latency of zero seconds, and it is never a rig and never the creator. Within five seconds 225 ETH leaves the pools and 256 ETH enters; rigs take 0.001 ETH, seven creators take 21.9 ETH selling their own curve purchase, early-buyer wallets 39 ETH, and low-frequency addresses 127 ETH, of which 108 ETH is for tokens the selling address never bought on the curve or in the pool. The price does not crash at once (median unchanged at five seconds, down 89% at 24 hours). Rig graduated-pool income accrues over hours, not in the exit.
4. **Rigs arrive late, measured** (same Section). On the graduates, the first rig add follows graduation on 71 of 151 and has a median lead of 0.7 minutes. Post-graduation adds are never treated in the matched test, but the paper now states that on-chain state cannot separate a rig that causes a graduation from one that arrives when graduation is seconds away, and the Discussion's anticipation paragraph is rewritten to say so.
5. **Abstract, Limitations, Data availability, Amendment history and AI disclosure** updated to match.

## What did not change

The matched estimates (Tables "main" and "revision"), the frozen rig list, the cohort, the cutoff and every number in the 14 October ledger. No test was re-run with a changed design.

## Where the new work is

`forensics/kingmaker/revision-2026-10-19/`: `DESIGN.md` (recorded before the run), `postgrad_dump.py`, `postgrad-dump.json`, `postgrad-dump-report.txt`, with input SHA-256 hashes. Summary in `forensics/kingmaker/RESULTS.md`.
