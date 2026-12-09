# Composer red team

The 2026-10 runs ask one question: can an outsider, with no stored
authority, move value and keep a gain after fees. The answer recorded for
the programs that were finished is no.

This page is the threat model, the scope, and the limit of that answer.
Per-controller classes are in `audits.md`. The checklist those write-ups
had to clear is `methodology.md`.

## Threat model

The attacker is an outsider. They can send transactions. They do not hold
the authority the program stores (owner, keeper, withdrawal-request
authority, or a fixed message signer).

A result counts only after the five bars in `methodology.md` (pin the
binary, outsider caller, value moved, complete transaction where flash
funding matters, and accounted deltas) are present. Interim quotes, fork-only state, and transaction-local aborts
are not findings. An authority rejection with no persisted balance change is
gated. A completed route on which the caller loses tokens, or gains only
while every vault is conserved, is conserved-negative.

The source notes state that nothing in the ledger was a value-moving mainnet
broadcast, apart from a previously documented ATA setup on 2026-10-15.
monte does not carry the probes that built those transactions. They remain
in [composer-runs](https://github.com/staccDOTsol/the-composer-rescue/tree/0d8dca53e5f1907da496a8b17a1495af8dc54658/composer-runs).

## Scope and result

The ledger dated 2026-10-19 is a work index over a hand-picked set of
controllers, on the order of twenty programs. The source README states the
discovery inventory it was not claiming to cover: 77,715 executable program
ids. The same README's scoreboard, commit
[765e4d32](https://github.com/staccDOTsol/the-composer-rescue/commit/765e4d32f77f7d00f8b05b639c5c3f88ca52da20)
(2026-10-22), reports:

- Hylo: caller lost 17,339 JitoSOL, matching protocol fees
- OnRe: caller lost about 2.86 million USDG; lender vaults conserved
- Jupiter DEX-peg: lost 20.60 USDC before network fees
- Meteora Lock: outsider updates failed stored-authority checks; no persisted change
- AlphaQ: caller lost 8.36 and 11.03 USDC after fees
- Validator Bonds: claim failed `InvalidWithdrawRequestAuthority` before movement

`tests/test_composer_break_harness.py` recomputes those six through the gate
and checks every ledger row. No row is a finding. PancakeSwap and the Orca
staking controller are incomplete in the ledger: the first blocked on an
exit quote, the second was still under review. Incomplete is not a finding
and not a pass.

## Limits

- The sample is the controllers in `audits.md`, not the chain.
- A receipt can predate the current binary. The FlashX retrieval is the
  example: the receipt does not prove the deployed executable, and the
  learned account shape did not cover it.
- Vault balances in the source ledger are gross signals. They overlap
  liabilities and are not exploitable value. This page does not repeat them.
- Live programs change. A class here is evidence about the binary that was
  pinned on the run date, which is in the original write-up.

## Provenance

Original path `~/the-composer-rescue` on Williams-MacBook-Pro-2 (export
2026-12-09). Remote
[staccDOTsol/the-composer-rescue](https://github.com/staccDOTsol/the-composer-rescue),
branch `main`, commits
[0d8dca53](https://github.com/staccDOTsol/the-composer-rescue/commit/0d8dca53e5f1907da496a8b17a1495af8dc54658)
and
[765e4d32](https://github.com/staccDOTsol/the-composer-rescue/commit/765e4d32f77f7d00f8b05b639c5c3f88ca52da20),
both 2026-10-22, author `stacc`. No public post from
[@STACCoverflow](https://x.com/STACCoverflow) was found that links
`the-composer-rescue`.
