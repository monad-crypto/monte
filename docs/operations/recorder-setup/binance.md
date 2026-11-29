# Binance Recording

Recording Binance spot and USD-M perpetuals. Shared settings are in
[Live Recording Setup](README.md). Every field Binance sends, and what the
recorder keeps, is in
[Binance Streams](../../reference/binance-streams.md).

## Recorded instruments

The file lists each market by category and Binance symbol, since spot and
USD-M list the same symbols:

```json
{
  "instruments": [
    { "category": "spot", "symbol": "BTCUSDT" },
    { "category": "perp", "symbol": "BTCUSDT" }
  ]
}
```

- **`category`** is `spot` or `perp` (the USD-M perpetual). A unit with
  `BINANCE_CATEGORY` set refuses an entry of the other category.
- **Lookup:** at startup and whenever the file changes, the recorder looks
  each market up on `exchangeInfo` (spot `/api/v3`, USD-M `/fapi/v1`, under
  the REST URLs below). It refuses a symbol the venue does not list, or a
  USD-M symbol that is not a quote-margined perpetual.
- **Instrument ID:** spot is the symbol (`BINANCE.BTCUSDT`), a perpetual the
  symbol and `P` (`BINANCE.BTCUSDTP`), from `crates/venues/src/binance.rs`,
  with no exceptions.
- **Market definition:** each segment's header carries instrument, category,
  symbol, base, quote, tick size, and step size under `market_definition`.
  Older segments name their market through their market directory's sidecar.
- **Units:** quantities are base units, so no `instrument-metadata.json`
  entry is needed.

## Environment

| Variable | Default |
| --- | --- |
| `BINANCE_CATEGORY` | |
| `BINANCE_WS_URL` | |
| `BINANCE_SPOT_WS_URL` | `wss://stream.binance.com:9443` |
| `BINANCE_USDM_WS_URL` | `wss://fstream.binance.com/public` |
| `BINANCE_PERP_WS_URL` | |
| `BINANCE_BOOK_STREAM` | `diff` |
| `BINANCE_DEPTH_LEVELS` | `20` |
| `BINANCE_DEPTH_INTERVAL` | `100ms` |
| `BINANCE_SPOT_REST_URL` | `https://api.binance.com` |
| `BINANCE_USDM_REST_URL` | `https://fapi.binance.com` |
| `BINANCE_DEPTH_SNAPSHOT_LIMIT` | `1000` |

- **`BINANCE_BOOK_STREAM`** is `diff` or `partial`; see
  [Binance Streams](../../reference/binance-streams.md).
- **`BINANCE_DEPTH_LEVELS`** applies to the partial stream.
- **The REST URLs** also serve the diff stream's depth snapshots.

## Output

```text
MARKET_DATA_ROOT/binance/<category>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

`<category>` is `spot` or `usdm`: a `perp` entry records under `usdm`.
