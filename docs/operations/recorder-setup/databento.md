# Databento Recording

Recording US equity data from Databento. Shared settings are in
[Live Recording Setup](README.md).

The recorder subscribes to `MBP-1` for top-of-book updates and `Trades` for
public trade prints. Set `DATABENTO_API_KEY` in the recorder environment.

## Recorded instruments

The file lists raw symbols, trimmed and uppercase, and nothing else:

```json
{ "instruments": [{ "raw_symbol": "SPY" }, { "raw_symbol": "QQQ" }] }
```

- **`DATABENTO_DATASET`** names the dataset (default `EQUS.MINI`, which every
  older segment was recorded from). It must be one of the US equity datasets
  in `EQUITY_DATASETS` (`crates/venues/src/databento.rs`), whose sizes are
  shares, so Databento instruments need no `instrument-metadata.json` entry.
- **Instrument ID:** the raw symbol keeping only letters and digits, from the
  naming rule in `crates/venues/src/databento.rs`. `BRK.B` is
  `DATABENTO.BRKB`.
- **No lookup before recording.** Databento's only symbol lookup is its keyed
  historical API. Instead the live recorder exits with an error if the
  gateway reports it could not resolve a raw symbol, or has not sent a symbol
  mapping for every raw symbol 60 seconds after the session starts. A
  backfill's historical requests refuse such a symbol themselves.
- **No EQUS.MINI session starts from Sunday 09:30 to Monday 06:00 UTC.**
  Databento's gateway maps no EQUS.MINI symbol for a session started then,
  around its Sunday 10:30 UTC restart, so the recorder waits for Monday 06:00
  before connecting. US equities do not trade in that window. A session
  already open when it begins records on until the restart ends it.
- **Market definition:** each segment's header carries instrument, raw
  symbol, dataset, kind, base, and quote under `market_definition`, so a
  symbol any installation recorded replays and registers.

## Backfill

`databento_backfill` in `algo-mm-market-data-backfill` backfills a timestamp
range:

- **Range:** `WRITE_START_NS` and `WRITE_END_NS`. No block, RPC, or checkpoint
  settings.
- **Symbols:** the raw symbols of the recorded instruments file
  `MARKET_DATA_RECORDED_INSTRUMENTS` names.
- **Source:** the historical API at `DATABENTO_HISTORICAL_URL` (default
  `https://hist.databento.com`).
- **Output:** the same Avro event files as live recording.

## Trade side

Some equity trade rows report side `N`. The recorder stores that raw unknown
side. Live publish and historical replay infer a buy or sell side from the
current BBO, then from the tick rule, so trade signals stay signed.

## Output

```text
MARKET_DATA_ROOT/
  databento/
    events/
      <raw_symbol>/
        YYYY/
          MM/
            DD/
              <segment_start_ns>.avro
              <segment_start_ns>_<stop_ns>.avro
```

The live bus source is `DATABENTO`.
