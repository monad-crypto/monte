---
name: composer-audit
description: Record a Composer interface check and classify the run with monte.composer.gate. Use when pinning a deployed program, comparing a learned schema to a receipt, or deciding whether an audit run is a finding.
---

# Composer audit

The Composer recovers a callable interface. An audit run is a finding only
when the gate in `monte.composer.gate` says so. The method and the outcome
index are in `docs/research/composer/README.md` and
`docs/research/composer/audits.md`.

## Record the interface

- Pin the program id, loader, program-data account, last-deploy slot, and the
  SHA-256 of the executable. Store the hash, not the binary.
- Read `GET /idl/{program}` on `https://the-composer-svc.fly.dev` first. When
  the response says there is no published IDL, read
  `GET /learn/{program}?limit=N` with a 60–180 second timeout.
- Treat a learned instruction name as a hint. A name that starts with `ix_`
  means no published IDL declares that discriminator.
- Keep argument bytes opaque. Do not invent a layout for them.
- Hash the raw JSON you saved.

`monte.composer.learned.covers` is true only when the discriminator, account
count, and argument length match the receipt.
`proves_current_binary` is true only when the receipt slot is at or after the
last deploy slot. An older receipt proves history.

`monte.composer.idl` models a published IDL the same way the ftl client does.
`monte.composer.rpc.support_v1` raises the `getTransaction` / `getBlock`
version ceiling to at least 1 so versioned transactions are visible. It does
not forward RPC traffic.

## Classify the run

Call `monte.composer.gate.classify` with the bars you actually have:

- `PINNED` — current binary identity is recorded
- `OUTSIDER` — the caller is not the owner
- `VALUE_MOVED` — a control moved value
- `ATOMIC` — the transaction is complete where flash funding matters
- `ACCOUNTED` — caller and vault deltas are both known

Pass `Accounting(caller_delta, vault_deltas, persisted)`. A negative delta is
a loss. `persisted=False` means the transaction rolled back or an authority
check rejected it before balances changed.

Read the class back as:

- `GATED` — no persisted change
- `INCOMPLETE` — a bar is missing, or there is no accounting. A quote, a
  fork-only state, or a transaction-local abort lands here
- `CONSERVED_NEGATIVE` — the bars hold and the caller did not gain tokens
  taken from a vault. A caller gain with every vault conserved is this class
- `FINDING` — the bars hold, the caller gained, and a vault lost

The 2026-10-19 scoreboard in `monte.composer.scoreboard` has no `FINDING`.
`tests/test_composer_break_harness.py` locks that.

## Leave out of the repo

- RPC URLs that embed a key, API tokens, `.env` files, and keypairs. The
  original payer file `~/the-composer-payer.json` was not exported and must
  not be added.
- Program binaries, generated IDL dumps, and simulation JSON.
- Signed-route probes. Those scripts remain in
  `staccDOTsol/the-composer-rescue` at commit `0d8dca53`.
- Unpublished third-party vulnerability write-ups.

Provenance for a new note: original path, the git remote and commit, the
date, and a link that already exists under `github.com/staccDOTsol` or in the
ledger. Do not invent a link.
