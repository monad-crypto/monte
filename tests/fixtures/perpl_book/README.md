# Perpl V1/V2 and expiry signal sampling

`tests.perpl_rpc_fixture` serves deterministic, ABI-encoded logs to the actual
Perpl recorder. The mock respects the recorder's topic allowlist. The resulting
Avro files are replayed by `signal_sampling`; no network or credentials are needed.
These are synthetic protocol scenarios, not historical chain transactions.

The 240-second scenario uses V1 before second 121 and V2 afterwards. It includes
same-price size increases, expiry with no market event, renewal of an expired
order, a newly placed expiring order, partial fills, implicit removal of a
closing order, explicit cancellation, and an unconfigured market request.

The signal sampling run samples BP, BQ, AQ, AP and signed trade size/price every 500 ms and
on every trade. There are at least 200 samples. The original pre-change sample table recorded stale quotes, a lost renewal fill,
and missing V2 updates.
The current sample table records the corrected behavior.
Explain later fixture changes against the named scenario transitions.

Run:

```
PYTHONPATH=src python3 -m unittest tests.test_perpl_book_signal_sampling
```

Regenerate deliberately with `REGENERATE_PERPL_SIGNAL_SAMPLING=1`; review every CSV diff
before committing. The test compiles `perpl_recorder` and `signal_sampling` in debug
mode and isolates their environment so it never uses production publishers.

After the fix the sample table has 481 rows, including all four expected trades.
Every row's top of book is independently checked against the scenario's expected
transitions. Small RPC ranges (`BATCH_BLOCKS` of 17 instead of 241) must produce identical
sample tables. A bounded backfill does not resume, so restarts are covered by
the on-chain engine's and Perpl's Rust tests instead. Rust tests additionally cover FIFO ordering through replay,
live transport and simulation, checkpoint renewal, malformed V2 payloads, legacy
placement expiry, snapshot boundaries, and incompatible Avro resume.

`mainnet_abi_logs.json` contains public Monad RPC logs: V1 blocks 95662670–95662671
and V2 blocks 106568650–106568654. They exercise actual request, maker-fill and
taker-fill encodings against independently specified decoded values. The reference
SDK reviewed was PerplFoundation/dex-sdk commit
`5b5be46a3349d719fbb59a08cf3955194bc8dfd8`.

Reviewed changes to existing fixtures:

- June 23 MON sample table: 49 of 67 rows change only best bid price/quantity and the
  derived linear combination. Every old bid was traced to an expired order;
  timestamps, trade values, asks and sampling are unchanged.
- June 29 global post-only simulation: 14 action rows and 16 response rows change
  only logged best-bid metadata. Decisions, states, results and PnL are unchanged.
- June 29 Perpl midpoint simulation: removing stale expired quotes resolves a
  crossed book, allowing earlier quoting. Submissions rise from 359 to 579,
  successful cancellations from 347 to 556 and fills from 11 to 21. Final position
  changes from 300 to 100 and PnL from +0.00595 to -0.06830 USD. The action,
  response, state and result fixtures were reviewed together against the expired
  source orders; these differences follow from the corrected market input.
