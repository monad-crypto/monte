# Composer

The Composer recovers the callable interface of a deployed program, then an
audit run records whether an outsider route conserved the vaults. monte keeps
the interface checks and the decision gate. The signed-route probes that
produced the 2026-10 ledger stay in the source repository.

## What it is for

A published IDL is the interface when one is on chain. When it is not, the
Composer service infers a schema from landed transactions: discriminator,
positional accounts, signer flags, and the raw argument bytes after the
discriminator. A learned name is a hint. Argument bytes stay opaque. A schema
covers a receipt only when the discriminator, the account count, and the
argument length match. A receipt proves the live binary only when its slot is
at or after that program's last deploy slot.

The audit ledger then applies one bar. A run is a finding only when all of
the following are present and the accounting shows an outsider gain taken
from a vault:

- the current deployed binary is pinned
- the caller is an outsider
- a control actually moved value
- the transaction is complete where flash funding matters
- user and protocol balances are both accounted

An authority rejection, a rolled-back transaction, a quote, a fork-only
state, or a transaction-local abort is not a finding. The 2026-10-19 ledger
records no finding. The outcome index is `audits.md`. The steps are
`methodology.md`. The threat model and the limit of that result are
`red-team.md`.

Python:

- `monte.composer.idl` — published IDL field models
- `monte.composer.learned` — learned account requirements, receipt coverage, deploy pin
- `monte.composer.rpc` — raise `maxSupportedTransactionVersion` to at least 1 on `getTransaction` and `getBlock`
- `monte.composer.verdict` — HTTP error and simulation classification
- `monte.composer.gate` — the decision procedure
- `monte.composer.scoreboard` — the published outcome classes
- `monte.composer.harness` — replays the scoreboard; empty means no finding

## Provenance

| | |
| --- | --- |
| Author | Jarett Dunn (`staccDOTsol`, X [@STACCoverflow](https://x.com/STACCoverflow)) |
| Original path | `~/the-composer-rescue` on Williams-MacBook-Pro-2, exported 2026-12-09 |
| Remote | [staccDOTsol/the-composer-rescue](https://github.com/staccDOTsol/the-composer-rescue) `main` |
| Commits | [765e4d32](https://github.com/staccDOTsol/the-composer-rescue/commit/765e4d32f77f7d00f8b05b639c5c3f88ca52da20) (2026-10-22, README and scoreboard) and [0d8dca53](https://github.com/staccDOTsol/the-composer-rescue/commit/0d8dca53e5f1907da496a8b17a1495af8dc54658) (2026-10-22, howto and run evidence) |
| Service | `https://the-composer-svc.fly.dev` (`GET /idl/{program}`, `GET /learn/{program}`) as recorded in `composer-runs/2026-10-19/composer-service-access.md` |
| Client | [staccDOTsol/ftl](https://github.com/staccDOTsol/ftl) `main` at [46709ec](https://github.com/staccDOTsol/ftl/commit/46709ec164d7f02b8c3075704c554824dee636eb) (2026-10-20), paths `app/src/lib/composer.ts` and `server/src/solana/composer-rpc-compat.mjs`, original path `~/ftl` |
| Mac metadata | `meta.json` for `~/the-composer-rescue` (`ahead_behind` `0\t0`, branch `main`) and `~/ftl` (same) |

A search of public posts from @STACCoverflow for `the-composer-rescue` returned no post. The GitHub commits above are the sourced record.

## What stayed out

The Mac export and the source tree also contain material this fold does not commit:

- Program binaries (`*.so`), generated Anchor IDL and types, Cargo fingerprints, census JSON, and simulation dumps.
- The JavaScript probes under `composer-runs/` that build signed routes. They remain in [the-composer-rescue](https://github.com/staccDOTsol/the-composer-rescue/tree/0d8dca53e5f1907da496a8b17a1495af8dc54658/composer-runs).
- Vendored checkouts whose only local diff was deleted generated IDL output: [jup-ag/jupiter-lend](https://github.com/jup-ag/jupiter-lend), [Kamino-Finance/kliquidity-sdk](https://github.com/Kamino-Finance/kliquidity-sdk), [onre-finance/onre-sol](https://github.com/onre-finance/onre-sol), and [smartcontractkit/chainlink-ccip](https://github.com/smartcontractkit/chainlink-ccip) at `9546a59` (2026-05-08).
- IDE harness files (`.claude-ide`, `.grok` hooks) and `~/the-composer-payer.json`, which the export skipped as a keypair.
- The uncommitted `~/ftl` diff (22 files). The export redacted 3 lines as possible secrets, so that diff was not applied. `server/src/solana/composer-rpc-compat.mjs` on the committed revision is the source of `support_v1`; its HTTP proxy was not ported.
- `token-wrap-dev-fee.patch` and `secretsfun/`, which are a separate token-wrap and app tree.
- Unpublished third-party vulnerability write-ups were not part of this export, and none are added here.

RPC URLs, API keys, and keypairs are read from the operator's environment in the original scripts. None are stored here.
