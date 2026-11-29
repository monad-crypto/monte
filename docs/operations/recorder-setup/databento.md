# Databento Recording

Recording US equity data from Databento. Shared settings are in
[Live Recording Setup](README.md).

The recorder subscribes to the dataset's top of book and `Trades` for public
trade prints. Set `DATABENTO_API_KEY` in the recorder environment.

| Dataset | Namespace | Top of book | Trades |
| --- | --- | --- | --- |
| `EQUS.MINI` | `EQUSM` | `MBP-1`: a composite of the smaller venues licensed for it; not Nasdaq or NYSE | Its venues' prints, anonymized |
| `XNAS.BASIC` | `XNASB` | `CMBP-1`: Nasdaq's own best bid and ask | Nasdaq's own prints (publisher 81). The archive also holds PSX, Texas, and the FINRA/Nasdaq TRFs' off-exchange prints (publishers 82 and 83, which can print well away from the book), but the instrument does not carry them, live or in replay |

Both are recorded into the same Avro schema. `CMBP-1` has no sequence number
or order counts, so those are recorded as absent and zero. Every row keeps its
`publisherId`. Which publishers' trades an instrument carries is
`trade_publishers` on its dataset in `crates/venues/src/databento.rs`; a print
it does not carry still takes a publisher sequence, published as an empty
envelope, and never reaches trade-side inference.

## Recorded instruments

The file lists raw symbols, trimmed and uppercase, and nothing else:

```json
{ "instruments": [{ "raw_symbol": "SPY" }, { "raw_symbol": "QQQ" }] }
```

- **`DATABENTO_DATASET`** names the dataset (default `EQUS.MINI`). It must be
  one of the US equity datasets in `DATASETS` (`crates/venues/src/databento.rs`),
  whose sizes are shares, so Databento instruments need no
  `instrument-metadata.json` entry. One recorder records one dataset, over
  its own live session, so each dataset runs as its own
  `databento_recorder` unit. The production services config requires every
  such unit to set `"extra_env": {"DATABENTO_DATASET": "<dataset>"}`, and
  refuses two units with one dataset. The generated unit sets it, never the
  shared environment file, which would give every unit the same dataset.
- **Instrument ID:** `DB.<namespace>.<symbol>`, from the naming rule in
  `crates/venues/src/databento.rs`. The namespace is the dataset's (`EQUSM`
  for `EQUS.MINI`); the symbol is the raw symbol keeping only letters and
  digits. `BRK.B` in `EQUS.MINI` is `DB.EQUSM.BRKB`, so one symbol recorded
  from two datasets is two instruments.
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
- **Output:** the same segments as live recording.

## Trade side

Some equity trade rows report side `N`. The recorder stores that raw unknown
side. Live publish and historical replay infer a buy or sell side from the
current BBO, then from the tick rule, so trade signals stay signed.

## Output

```text
MARKET_DATA_ROOT/
  db/
    <namespace, lowercase: equsm>/
      events/
        <raw_symbol>/
          YYYY/
            MM/
              DD/
                <segment_start_ns>.avro
                <segment_start_ns>_<stop_ns>.avro
```

Each dataset's recorder locks only its own namespace directory, so two
datasets record side by side. The live bus source is `DB`, and the symbol
includes the namespace (`EQUSM.SPY`).

## Renamed archive

Databento markets were first recorded as `DATABENTO.<symbol>` under
`databento/events/`, all from `EQUS.MINI`.
`scripts/market_data/rename_databento_archive.py` rewrites such an archive
to the names above; each step is a dry run without `--apply`:

1. Stop the Databento recorder, so no segment is open.
2. `rewrite --market-data-root <root>` writes each segment to its new path
   with a new header (only the header changes: the data blocks are copied
   byte for byte and checked). Segments recorded before definitions gain one
   from their sidecar.
3. `register --market-data-root <root> --database-url <url>` indexes the new
   segments as `upload_pending` and deletes the old rows, in one transaction.
   It refuses if the index holds an old segment the rewrite did not produce.
4. Start the recorder on this build; let the upload timer upload the new
   segments.
5. `cleanup --market-data-root <root> --database-url <url> --remote <remote>`
   waits until every new segment is uploaded, then deletes the old objects
   and catalog manifests, exports and uploads the manifests of every date the
   archive covers, and deletes the old local tree.

A research host with its own copy runs `rewrite`, then `cleanup` without
`--database-url` and `--remote`, which checks the rewrite and deletes only
the old local tree. The rewrite is deterministic, so its files match the
uploaded ones byte for byte.
