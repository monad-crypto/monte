# Perpl closing-order regression

## Cases

These sample tables use `PERPL.MONAUSDP` and two confirmed chain transactions:

| Case | Block / log | Account / order | Filled | Incorrect residual |
| --- | --- | --- | --- | --- |
| bid_close | 87803265 / 86 | 2968 / 263 | 504 | 95 |
| ask_close | 93139230 / 57 | 1701 / 18 | 1743 | 2818 |

Each fill follows a `PositionClosed` log. The full closing order must be removed,
although the trade quantity is smaller than the resting order quantity.

## Sample table provenance

Commit `1c88c335` contains the original sample table before the filter fix. The fixed
files were generated from ClickHouse chain logs with the Perpl recorder. Each run
starts from the last book snapshot before the test: July 14 at 23:59 UTC, or August 4
at 19:03 UTC. The block ranges are 87803099–87803400 and 93139100–93139300.
These short runs retain older, unrelated stale orders from their seed book snapshots;
they test the two specified fills, not a complete history repair.

Within those blocks, the regenerated data adds 587 `OrderBatchCompleted` records
and six `PositionClosed` records. No existing record is lost. Only two existing
payloads change: the specified fills now have `remainingLotRaw = 0`.

## Expected output

The bid sample table has 533 samples and no BBO change, because another stale bid is
above this order. The ask sample table has 402 samples. Starting at 19:03:40 UTC,
201 samples change from ask 0.020810 / 2818 to ask 0.020816 / 173. All trade
quantities, trade prices, timestamps, and other output fields stay the same.
