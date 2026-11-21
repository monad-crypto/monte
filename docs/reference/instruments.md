# Instruments

The canonical instrument IDs, and where to find which instruments exist. A
lookup.

## Canonical IDs

- Instrument IDs are `VENUE.SYMBOL`, from the venue's naming rule in
  `crates/venues/src` (see
  [market definitions](../architecture/market-definitions.md#naming)). Never
  use venue display names or legacy aliases.
- The symbol is everything after the first dot. A Hyperliquid builder-dex
  perp's symbol carries its dex: `HYPERLIQUID.XYZ.TSLAUSDCP`.
- Perpetual symbols usually end in `P`: `BINANCE.BTCUSDT` is spot,
  `BINANCE.BTCUSDTP` is perpetual. The suffix is part of the symbol.

## Which instruments exist

No list of instruments is checked in, and no venue config defines one.

- **Recorded data:** the segment index (`market_data_segments`, one row per
  segment with its `instrument_id`) and the
  [Data Dashboard](../operations/dashboard.md), which shows it. Every
  instrument any installation recorded and registered is there.
- **What a host records:** each recorder unit's recorded instruments file
  (`MARKET_DATA_RECORDED_INSTRUMENTS`, from that unit's `instruments` in the
  production services config). It lists native IDs; the recorder names each
  market by its venue's rule at startup.
- **What one market directory holds:** its segments' `market_definition`
  header, or for segments recorded before their venue wrote one, its
  `legacy-market.json` sidecar.

KURU1 (the first protocol, archived as `KURU`) is retired: nothing trades or
records it, and its instruments exist only in archived data.

Add quantity metadata for each new instrument ID that needs it, and keep
metadata for delisted instruments so old archives remain readable; see
[Instrument metadata](instrument-metadata.md).
