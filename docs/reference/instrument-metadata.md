# Instrument metadata

The per-instrument quantity multipliers in
`crates/market_data/config/instrument-metadata.json`: what they mean, the
current values, and how to check and change them.

```json
{
  "schema_version": 1,
  "instruments": {
    "OKX.XAUUSDTP": { "quantity_multiplier": 0.001 }
  }
}
```

## Rules

- One entry per instrument ID (`VENUE.SYMBOL`). Add one when adding a market
  to a venue config; keep delisted instruments so their archives still
  replay.
- Unknown instruments and nonpositive multipliers fail explicitly.
- One value applies to all history; effective-dated multipliers are not
  implemented.
- `quantity_multiplier` converts the adapter's **decoded venue quantity** into
  underlying units. Apply it after integer/decimal decoding, not to the wire
  integer. Prices are unchanged, so quote notional is
  `decoded_quantity * quantity_multiplier * price`.
- Wire encodings (Perpl's `size_decimals`, Drake's `size_scale`, and others)
  stay in their venue configs; this factor does not replace them.

## Catalog values

- Every non-OKX entry, and OKX spot, uses 1: the adapters already decode to
  underlying or share units. This is the adapter convention, not an audit of
  every venue's contract specification.
- OKX linear swaps use these contract values, from
  [OKX's public instruments API](https://www.okx.com/api/v5/public/instruments?instType=SWAP):

| Underlying | Units per contract |
| --- | ---: |
| BTC | 0.01 |
| ETH | 0.1 |
| HYPE | 0.1 |
| MON | 10 |
| SOL | 1 |
| XAU | 0.001 |

An inverse contract would need a price-dependent conversion, not a constant
multiplier.

## Check values

The checker compares configured values with venue APIs where supported. It
does not edit the catalog.

```sh
PYTHONPATH=src python3 scripts/market_data/check_instrument_metadata.py --exchanges OKX LIGHTER
```

- Omit `--exchanges` to check all configured markets.
- `OK`: the API agrees with the catalog.
- `FIXED`: a fixed unit convention was used without an API check.
  `--require-api` rejects these.
- `CHANGED`: the observed multiplier differs.
- `ERROR`: the check could not complete.

## Application

- Replay and live NATS consumers apply the same conversion to snapshots,
  level deltas, order quantities, trades, and venue-specific decoded
  quantities and notionals; raw fields, prices, and identifiers are kept.
- Segments (Avro) and NATS publisher envelopes keep decoded venue units, so
  nothing is converted twice.
- The catalog is embedded in the binaries: rebuild to pick up edits, or set
  `INSTRUMENT_METADATA_PATH` to a full replacement JSON file. It is loaded
  once per process, so changing it needs a restart.

## Recompute derived data

When a multiplier changes:

- Recompute and reload statistics that used the old value: volume, buy/sell
  notionals, and notional-depth spreads.
- Refit valuation configs with absolute size or notional thresholds on OKX
  swaps (for example `scripts/research/kuru_xaut0usdc/`).
