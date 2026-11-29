# OKX Recording

Recording OKX spot and perpetual swaps. Shared settings are in
[Live Recording Setup](README.md).

## Recorded instruments

The file lists OKX instrument IDs. The kind comes from the ID: `-SWAP` is a
perpetual swap.

```json
{
  "instruments": [
    { "inst_id": "MON-USDT" },
    { "inst_id": "MON-USDT-SWAP" }
  ]
}
```

- **`OKX_CATEGORY`** (`spot` or `perp`) on a unit refuses an instrument of the
  other kind.
- **Lookup:** at startup and whenever the file changes, the recorder looks
  each instrument up on `/api/v5/public/instruments` (`OKX_REST_URL`, default
  `https://www.okx.com`). It refuses one the venue does not list, an inverse
  swap, or an ID that does not spell its base and quote.
- **Instrument ID:** base and quote, plus `P` for a swap, where a swap's base
  is the currency its contract is valued in (`XAU-USDT-SWAP` is
  `OKX.XAUUSDTP`), from `crates/venues/src/okx.rs`, with no exceptions.
- **Market definition:** each segment's header carries instrument,
  instrument ID, kind, base, quote, tick and lot size, and a swap's contract
  value under `market_definition`. Older segments name their market through
  their market directory's sidecar.
- **Swap sizes are contracts.** Replay and live consumers scale them by the
  instrument's `instrument-metadata.json` multiplier, and by nothing else. So
  the recorder refuses a swap whose contract value has no entry there or
  differs from it: add or fix the entry first.
- **Spot sizes** are in the base and need no entry.

## Environment

| Variable | Default |
| --- | --- |
| `OKX_CATEGORY` | |
| `OKX_REST_URL` | `https://www.okx.com` |
| `OKX_WS_URL` | `wss://ws.okx.com:8443/ws/v5/public` |
| `OKX_BOOK_CHANNEL` | `books` (also `books5`, `bbo-tbt`, `books50-l2-tbt`, `books-l2-tbt`) |

## Output

```text
MARKET_DATA_ROOT/okx/<category>/events/<inst_id>/YYYY/MM/DD/START_STOP.avro
```

`<category>` is `spot` or `swap`: an `OKX_CATEGORY` of `perp` records under
`swap`.
