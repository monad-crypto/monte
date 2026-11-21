# Data Backfill

- **A backfill writes the same segments a recorder would,** so replay,
  signal sampling, and simulation read it like live recording.
- **Live-only venues cannot be backfilled** (Binance, Bybit, Coinbase,
  HelloTrade, Hyperliquid, Kraken, Lighter, OKX). A stopped recorder there
  leaves a gap only an independent recording can fill.
- **On-chain backfills run by block; Databento by timestamp.**
  `backfill.py` covers Databento, Kuru, Perpl, and Drake; KURU2 and Crystal
  run their recorder with `END_BLOCK`.
- **Every run needs `MARKET_DATA_RECORDED_INSTRUMENTS`,** listing markets by
  native ID. There is no "all", and no recorder reads a market config.
- **Stage, verify, then promote.** Write to an isolated staging root, finalize
  and inspect, then promote into `MARKET_DATA_ROOT`; run `backfill.py plan`
  before `run`.
- **A bounded on-chain run needs a starting book.** Drake seeds from the
  newest archived snapshot and falls back to a depth-limited chain walk;
  Perpl and Crystal walk the chain at `START_BLOCK - 1`.

Read [Recording](../../architecture/recording.md) first. Fixtures:
[Fixture Data](fixtures.md). Perpl repairs: [Perpl](perpl.md). Crystal:
[Crystal](crystal.md).

## Contents

- [Entry Points](#entry-points)
- [Recorded Instruments](#recorded-instruments)
- [Common Flow](#common-flow)
- [Venue Summary](#venue-summary)
- [Databento](#databento)
- [Drake](#drake)
- [References](#references)

## Entry Points

| Task | Entry point |
| --- | --- |
| Backfill Databento, Kuru, Perpl, or Drake | `scripts/market_data/backfill.py` |
| Backfill or record Crystal | `crystal_recorder`; see [Crystal](crystal.md) |
| Generate checked-in fixtures | `scripts/market_data/fixture.py` |
| Refresh the catalog | `scripts/market_data/catalog.py` |
| Sync data to object storage | `scripts/market_data/sync.py` |

- **Binaries** live under `crates/market_data_recorder/src/bin` and
  `crates/market_data_backfill/src/bin`.
- **`backfill.py` does not accept `--exchange crystal`**; Crystal uses its own
  recorder.

## Recorded Instruments

Every recorder, backfilling or not, requires
`MARKET_DATA_RECORDED_INSTRUMENTS`: the path of a JSON file listing the
markets to record, by native ID. There is no "all".

| Venue | Entry shape |
| --- | --- |
| Databento | `{"instruments": [{"raw_symbol": "SPY"}]}` |
| Perpl, Drake | `{"instruments": [{"market_id": 10}]}` |
| Kuru, KURU2, Crystal | `{"instruments": [{"market_address": "0x..."}]}` |

- **No recorder reads a market config**, so `backfill.py` takes none.
- **`backfill.py` passes its own environment through** to the recorder, so
  set the variable there.
- **`backpopulate_missing_kuru_data.py`** reads the same file to choose the
  markets it checks.

## Common Flow

1. Write backfill data to an isolated staging root.
2. Use a separate checkpoint for chain backfills.
3. Finalize the output files.
4. Inspect replay and recording output.
5. Promote the verified files into `MARKET_DATA_ROOT`.
6. Update metadata and upload the finalized files.

`backfill.py` supervises staging, finalization, and promotion. Run its `plan`
command to inspect paths before `run`.

## Venue Summary

| Venue | Entry point | Range given by | Book seed for a bounded run | Repair procedures |
| --- | --- | --- | --- | --- |
| Databento | `backfill.py --exchange databento` | Timestamps | None (level data) | None |
| Kuru (retired) | `backfill.py --exchange kuru` | Blocks | See the storage contract in [the market data spec](../../reference/market-data-spec/kuru.md) | None |
| Drake | `backfill.py --exchange drake` | Blocks | Newest archived book snapshot; chain walk fallback | None |
| Perpl | `backfill.py --exchange perpl` | Blocks | Chain walk at `START_BLOCK - 1` | [Closing orders; V1/V2 and expiry](perpl.md#repairing-recorded-history) |
| Crystal | `crystal_recorder` with `END_BLOCK` | Blocks | Chain walk at `START_BLOCK - 1` | None |

- **Kuru (the first protocol) is retired:** nothing records or trades it, and
  KURU2 replaced it on the same markets. Its row and
  [fixture example](fixtures.md#kuru-fixture-example-retired-venue) stay
  because the checked-in Kuru fixtures still reproduce from them.
- **Other on-chain venues**, such as KURU2, backfill by running their recorder
  with `END_BLOCK`.
- **Live-only venues cannot be backfilled** (Binance, Bybit, Coinbase,
  HelloTrade, Hyperliquid, Kraken, Lighter, OKX). Stopped recording leaves a
  gap that only an independent recording can fill. See
  [Live recording setup](../recorder-setup/README.md).

## Databento

- **Range:** timestamps. No block, RPC, or checkpoint options.
- **Data:** historical `MBP-1` and `Trades` for the raw symbols in the
  recorded instruments file. Same Avro event schema and `market_definition`
  header as live recording, then the shared finalize, promote, catalog, and
  upload flow.
- **Dataset:** `DATABENTO_DATASET` (default `EQUS.MINI`). It reads no market
  config.
- **`DATABENTO_API_KEY`:** required.
- **`DATABENTO_BACKFILL_CHUNK_SECONDS`:** bounds one API request window.
- **`DATABENTO_BACKFILL_REQUEST_PAD_SECONDS`:** pads API requests; events are
  then filtered back to the exact requested event-time window.

```bash
PYTHONPATH=src python3 scripts/market_data/backfill.py run \
  --exchange databento \
  --start 2026-09-18T14:30:00Z \
  --end 2026-09-18T14:31:00Z \
  --market-data-root /data/market_data \
  --segment-seconds 900
```

## Drake

- **Archive first:** each book is recovered from the newest book snapshot at
  or before the requested start, which holds every resting order.
- **Chain walk fallback:** only a market the archive has nothing for falls
  back to a historical `eth_call` at `START_BLOCK - 1` using
  `getTopNBuyOrders` and `getTopNSellOrders`.
- **The walk is depth-limited**, which is why it is the fallback: the top 200
  price levels per side by default. Set `DRAKE_SNAPSHOT_DEPTH` to change it,
  or to `0` to skip the walk and start from an empty book.

## References

- [Live recording setup](../recorder-setup/README.md): recorder settings and the
  finalizer and repair tools.
- [Market data storage spec](../../reference/market-data-spec/README.md): on-chain
  recorder storage contracts.
- [Live deployment design](../../architecture/live-deployment-design.md#historical-jobs):
  how backfills fit the archive lifecycle.
