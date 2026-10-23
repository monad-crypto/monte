# Instrument metadata

`crates/market_data/config/instrument-metadata.json` records one metadata entry
per instrument ID (`VENUE.SYMBOL`).

```json
{
  "schema_version": 1,
  "instruments": {
    "OKX.XAUUSDTP": { "quantity_multiplier": 0.001 }
  }
}
```

A single value applies to all history.
Contract changes require an effective-dated schema and a book-state conversion at the boundary.
Neither behavior is implemented.
Unknown instruments and nonpositive multipliers fail explicitly. Add metadata
when adding a market to a venue config, and keep delisted instruments so their
archives still replay.

`quantity_multiplier` converts the adapter's **decoded venue quantity** into
underlying units. Apply it after integer/decimal decoding, not to the original
wire integer. Prices are unchanged. Thus quote notional is
`decoded_quantity * quantity_multiplier * price`. Perpl's `size_decimals`, Drake's
`size_scale`, and other wire encodings remain in their venue configs; this factor
does not replace those encodings.

## Catalog values

The catalog includes configured spot, perpetual, and equity instruments, including
the Crystal example config. Non-OKX entries use 1, preserving existing adapters'
underlying/share units; these entries encode the current adapter convention, not
an independent audit of every exchange contract specification. OKX spot also uses
1. OKX linear swaps use these contract values, checked against
[OKX's public instruments API](https://www.okx.com/api/v5/public/instruments?instType=SWAP)
on 2026-09-24:

| Underlying | Units per contract |
| --- | ---: |
| BTC | 0.01 |
| ETH | 0.1 |
| HYPE | 0.1 |
| MON | 10 |
| SOL | 1 |
| XAU | 0.001 |

Lighter’s [order-book metadata API](https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails)
also reports multiplier 1 for all five configured perp markets as of that date.

These are linear-contract conversions. Adding an inverse contract requires its
price-dependent conversion, not just assigning it a constant base multiplier.

## Check values

The metadata checker compares configured values with venue APIs where supported.
It does not edit the catalog.

```sh
PYTHONPATH=src python3 scripts/market_data/check_instrument_metadata.py --exchanges OKX LIGHTER
```

Omit `--exchanges` to check all configured markets.
`OK` means the API agrees with the catalog.
`FIXED` means the checker used a fixed unit convention without an API check.
`CHANGED` means the observed multiplier differs.
`ERROR` means the check could not complete.
Use `--require-api` to reject fixed-convention checks.

## Application

Historical replay and live NATS consumers use the same conversion for snapshots,
level deltas, order quantities and trades. Venue-specific decoded quantity fields
and notionals are converted too; raw fields, prices and identifiers are preserved.
Avro archives and NATS publisher envelopes retain decoded venue units, so existing
archives work without rewriting and quantities are not converted twice. Replay
resolves the multiplier once per instrument load; a multiplier of 1 passes packets
through untouched.

The catalog is embedded in the binaries. Rebuild to pick up edits, or set
`INSTRUMENT_METADATA_PATH` to a full replacement JSON file before starting a
process. The catalog is loaded once per process; changing an override requires a
restart. No API access is needed during replay or live consumption.

## Recompute derived data

When a multiplier changes, recompute statistics that used the old value.
This corrects volume, buy/sell notionals and notional-depth spreads. Trade counts
and prices do not change. Stats already stored in a deployed database are not
updated automatically.
Fitted valuation configs with absolute size or notional thresholds on OKX swaps
(for example `scripts/research/kuru_xaut0usdc/`) need refitting for the same reason.
