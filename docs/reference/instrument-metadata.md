# Instrument metadata

`crates/market_data/config/instrument-metadata.json` records one metadata entry
per canonical `EXCHANGE.INSTRUMENT` id.

```json
{
  "schema_version": 1,
  "instruments": {
    "OKX.XAUUSDTP": { "quantity_multiplier": 0.001 }
  }
}
```

A single value applies to all of history. If a venue ever changes a contract
value, this file needs an effective-dated schema and replay needs to rebase
in-flight book state at the boundary; that is deliberately not built yet.
Unknown instruments and nonpositive multipliers fail explicitly. Add metadata
when adding a market to a venue config, and keep delisted instruments so their
archives still replay.

`quantity_multiplier` converts the adapter's **decoded venue quantity** into
underlying units. Apply it after integer/decimal decoding, not to the original
wire integer. Prices are unchanged. Thus quote notional is
`decoded_quantity * quantity_multiplier * price`. Perpl's `size_decimals`, Drake's
`size_scale`, and other wire encodings remain in their venue configs; this factor
does not replace those encodings.

The catalog includes all configured spot, perp and equity instruments, including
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

`scripts/market_data/check_instrument_metadata.py` re-checks the catalog against
the venues' public APIs. It is read-only and never edits the file.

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

Previously computed hourly/daily stats must be regenerated from the archives.
This corrects volume, buy/sell notionals and notional-depth spreads. Trade counts
and prices do not change. This code change does not backfill a deployed database.
Fitted valuation configs with absolute size or notional thresholds on OKX swaps
(for example `scripts/research/kuru_xaut0usdc/`) need refitting for the same reason.
