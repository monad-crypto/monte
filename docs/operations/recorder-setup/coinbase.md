# Coinbase Recording

Recording Coinbase spot products. Shared settings are in
[Live Recording Setup](README.md).

The recorder subscribes to `level2`, `market_trades`, and `heartbeats`.

## Recorded instruments

The file lists product IDs, and nothing else:

```json
{ "instruments": [{ "product_id": "MON-USD" }, { "product_id": "BTC-USD" }] }
```

- **Lookup:** at startup and whenever the file changes, the recorder looks
  each product up on the products API (`COINBASE_REST_URL`, default
  `https://api.exchange.coinbase.com`, path `/products`) and refuses a product
  the venue does not list.
- **Units:** that API lists only spot products, whose sizes are base units,
  so no `instrument-metadata.json` entry is needed.
- **Instrument ID:** base then quote currency, `MON-USD` as
  `COINBASE.MONUSD`, from `crates/venues/src/coinbase.rs`.
- **Market definition:** each segment's header carries instrument, product
  ID, kind, base, quote, and price and size increments under
  `market_definition`, so a product any installation recorded replays and
  registers.

## Environment

| Variable | Default |
| --- | --- |
| `COINBASE_WS_URL` | `wss://advanced-trade-ws.coinbase.com` |
| `COINBASE_REST_URL` | `https://api.exchange.coinbase.com` |

## Output

```text
MARKET_DATA_ROOT/coinbase/events/<product_id>/YYYY/MM/DD/START_STOP.avro
```
