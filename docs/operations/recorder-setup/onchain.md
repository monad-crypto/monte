# On-chain Venue Recording

Recording KURU2, Crystal, Perpl, and Drake. Shared settings are in
[Live Recording Setup](README.md); these recorders run on the shared
[on-chain recording engine](../../reference/market-data-spec/onchain-engine.md),
not the rotating writer.

None reads a checked-in config, nor does the retired Kuru's `kuru_recorder`,
which still runs backfills.

## Recorded instruments

Each file lists the venue's native IDs, and nothing else:

```json
{"instruments": [{"market_address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D"}]}
{"instruments": [{"market_id": 10}, {"market_id": 31}]}
```

| Venue | Key | Names |
| --- | --- | --- |
| Kuru, KURU2 | `market_address` | The OrderBook, or the OrderBook proxy |
| Crystal | `market_address` | The Crystal market |
| Perpl | `market_id` | The exchange's `perpId` |
| Drake | `market_id` | The exchange's `instId` |

- **Lookup:** at startup the recorder reads each market's views on chain. It
  refuses a market the venue does not list, or two the naming rule gives one
  name.
- **As of which block:** a bounded backfill reads them as of `START_BLOCK`,
  or `END_BLOCK` for a market deployed inside the range; following the chain,
  at the latest block.
- **File changes:** Kuru and Drake also re-read the views whenever the file
  changes.

## Instrument IDs

From each venue's naming rule in `crates/venues`, never from the host:

- **Kuru, KURU2, and Crystal:** base token symbol, quote token symbol
  (`XAUt0`/`USDC` is `XAUT0USDC`). Kuru's and KURU2's zero base token, and the
  token Crystal's router names in `weth()`, are the native token, `MON`.
- **Perpl:** base, collateral, `P`, without a relisting's version: `SOL_v2`
  is `SOLAUSDP`.
  - A paused perpetual is skipped with a warning, so an asset's retired
    listing never takes its live one's name, and one paused market never
    stops the others recording.
  - A market paused at startup is recorded from the next restart or edit of
    the file.
- **Drake:** `<ASSET>AUSDP`. The chain names no asset, so each market ID's
  asset is listed in `ASSETS` in `crates/venues/src/drake.rs`.
  - A new Drake market needs a line there and an `instrument-metadata.json`
    entry, or the recorder refuses to start.
  - The base token's symbol must contain the asset.

## Market definition and units

- **Every segment of every stream** carries the market's definition as JSON
  under `market_definition`: the native ID, kind, base and quote, and the
  scales replay needs, so a market any installation recorded replays and
  registers.
- **Older segments** name their market, and the units replay needs, through
  their market directory's sidecar.
- **Kuru, KURU2, Crystal, and Perpl** quantities are in base units, so they
  need no `instrument-metadata.json` entry.

## Environment

- **Contract addresses** are protocol constants with environment overrides:
  `CRYSTAL_ROUTER_ADDRESS`, `PERPL_INSTANCE_ADDRESS`,
  `DRAKE_TRADING_ADDRESS`, `DRAKE_COMMON_HELPER_ADDRESS`, and
  `DRAKE_PLATFORM_MANAGER_ADDRESS`.
- **Crystal's book walk** defaults to 100 ticks and 100 levels
  (`CRYSTAL_DISTANCE`, `CRYSTAL_MAX_LEVELS`).
- **Follow vs backfill** (`START_BLOCK`, `END_BLOCK`): see the
  [supervision checklist](README.md#supervision-checklist).
