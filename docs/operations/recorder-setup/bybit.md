# Bybit Recording

Recording Bybit spot and linear perpetuals. Shared settings are in
[Live Recording Setup](README.md).

## Recorded instruments

The file lists each market by category and symbol, as Bybit's API does, since
spot and linear list the same symbols:

```json
{
  "instruments": [
    { "category": "spot", "symbol": "MONUSDT" },
    { "category": "linear", "symbol": "MONUSDT" }
  ]
}
```

- **`category`** is `spot` or `linear` (the perpetual). A unit with
  `BYBIT_CATEGORY` set refuses an entry of the other category.
- **Lookup:** at startup and whenever the file changes, the recorder looks
  each market up on `/v5/market/instruments-info` (`BYBIT_REST_URL`, default
  `https://api.bybit.com`). It refuses a symbol the venue does not list, or a
  linear symbol that is not a perpetual settled in its quote.
- **Instrument ID:** spot is the symbol (`BYBIT.MONUSDT`), a perpetual the
  symbol and `P` (`BYBIT.MONUSDTP`), from `crates/venues/src/bybit.rs`, with
  no exceptions.
- **Market definition:** each segment's header carries instrument, category,
  symbol, base, quote, tick size, and quantity step under
  `market_definition`. Older segments name their market through their market
  directory's sidecar.
- **Units:** quantities are base units, so no `instrument-metadata.json`
  entry is needed.

## Environment

| Variable | Default |
| --- | --- |
| `BYBIT_CATEGORY` | |
| `BYBIT_REST_URL` | `https://api.bybit.com` |
| `BYBIT_WS_URL` | |
| `BYBIT_SPOT_WS_URL` | `wss://stream.bybit.com/v5/public/spot` |
| `BYBIT_LINEAR_WS_URL` | `wss://stream.bybit.com/v5/public/linear` |
| `BYBIT_PERP_WS_URL` | |
| `BYBIT_ORDERBOOK_DEPTHS` | `1,50,200,1000` |

`BYBIT_ORDERBOOK_DEPTHS` is a comma-separated list of the book depths to
merge, any of `1`, `50`, `200`, and `1000`, merged into one book; see
`crates/market_data/src/bybit/merged_book.rs`.

## Output

```text
MARKET_DATA_ROOT/bybit/<category>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```
