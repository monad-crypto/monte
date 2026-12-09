# Composer test methodology

How a Composer run becomes evidence. The economic gate in
`monte.composer.gate` is this checklist as code. The break harness in
`monte.composer.harness` replays the published 2026-10-19 scoreboard
through it.

Provenance: `~/the-composer-rescue/HANDOFF.md` and
`composer-runs/2026-10-19/composer-service-access.md` in
[staccDOTsol/the-composer-rescue](https://github.com/staccDOTsol/the-composer-rescue)
at [0d8dca53](https://github.com/staccDOTsol/the-composer-rescue/commit/0d8dca53e5f1907da496a8b17a1495af8dc54658)
(2026-10-22). The read-only client behavior comes from
[staccDOTsol/ftl](https://github.com/staccDOTsol/ftl) `app/src/lib/composer.ts`
at [46709ec](https://github.com/staccDOTsol/ftl/commit/46709ec164d7f02b8c3075704c554824dee636eb)
(2026-10-20).

## 1. Pin the binary

Record the program id, the loader, the program-data account, the last-deploy
slot, the executable size, and the SHA-256 of the executable. Keep the hash.
Do not commit the binary.

A receipt whose slot is older than the last deploy slot proves that an
earlier binary ran. `monte.composer.learned.proves_current_binary` is that
comparison. The FlashX retrieval in the source tree is the worked example:
receipt slot 456867177, last deploy slot 458174909, so the receipt is history.

## 2. Recover the interface

The service base recorded in the run notes is `https://the-composer-svc.fly.dev`.
These reads take no credential. Cold starts can take 60–180 seconds.

```sh
curl --max-time 180 https://the-composer-svc.fly.dev/idl/<PROGRAM_ID>
curl --max-time 180 "https://the-composer-svc.fly.dev/learn/<PROGRAM_ID>?limit=1000"
```

Save the JSON and hash it.

- A published IDL is the interface when `/idl` returns one.
- A learned schema is a hint until a receipt confirms it.
- Learned names can be borrowed from another program that shares a
  discriminator. `ix_<hex>` means no published IDL declares it.
  `name_is_hint` is always true for a learned instruction.
- Argument layout is not decoded. The bytes observed after the discriminator
  stay opaque.

`monte.composer.idl` models a published IDL the way the ftl client does
(labels, bounds, enum variants). `monte.composer.learned.learned_requirements`
splits accounts into fixed addresses, PDA recipes, and accounts the caller
must supply. `monte.composer.rpc.support_v1` only raises
`maxSupportedTransactionVersion` to at least 1 on `getTransaction` and
`getBlock` so a versioned transaction is visible to the learner. It does not
open a connection.

## 3. Match a receipt

A learned shape covers a receipt only when all three match:

- discriminator
- account count
- argument length

`monte.composer.learned.covers` implements that. The FlashX learned `ix_00`
shape (discriminator `[0]`, 44 accounts, 22 argument bytes) does not cover
the 34-account receipt, so that schema was not confirmed. The test
`tests/test_composer_learned.py` locks the miss.

Signer flags and token-account relationships are part of the same check in
the source notes. A Composer quote, or a schema with no matching receipt, is
not a finding.

## 4. Classify the economics

Use `monte.composer.gate.classify`. Supply a bar only when the run actually
has it.

| Bar | Present when |
| --- | --- |
| `PINNED` | Section 1 is recorded for the binary under test |
| `OUTSIDER` | The caller is not the authority the program stores |
| `VALUE_MOVED` | A control changed balances |
| `ATOMIC` | Where flash funding matters, the transaction is complete |
| `ACCOUNTED` | Caller delta and vault deltas are both known |

`Accounting.caller_delta` and `Accounting.vault_deltas` are negative when
that side lost tokens. `persisted=False` means the transaction rolled back
or an authority check rejected it before balances changed.

| Class | Meaning |
| --- | --- |
| `GATED` | Nothing persisted |
| `INCOMPLETE` | A bar is missing, or there is no accounting |
| `CONSERVED_NEGATIVE` | The bars hold, and the caller did not take tokens from a vault |
| `FINDING` | The bars hold, the caller gained, and a vault lost |

A caller gain with every vault conserved (an ordinary spread) is
`CONSERVED_NEGATIVE`. A positive quote that never became a complete
accounted transaction is `INCOMPLETE`.

## 5. What to keep

Keep the program id, the deploy slot, the executable hash, the interface
source (`published` or `learned`), the receipt slot, whether `covers` and
`proves_current_binary` were true, the five bars, the deltas, and the class.

The break harness (`monte.composer.harness.findings`) recomputes the figures
the source README states and checks the ledger classes. An empty result is
the published outcome: no finding.

RPC endpoints and keys stay in an environment file outside the repo. The
original attestation scripts require that file to be mode `0600` and read
one of `SOLANA_RPC_URL`, `SOLANA_RPC`, `HELIUS_RPC`, or `RPC`. Do not commit
the file or print the value.
