# Hyperliquid Recording

Recording Hyperliquid perpetuals, builder-dex perpetuals, and spot pairs.
Shared settings are in [Live Recording Setup](README.md).

The recorder subscribes to `l2Book`, `bbo`, and `trades`.

## Recorded instruments

The file lists coins as Hyperliquid spells them, and nothing else:

```json
{
  "instruments": [
    { "coin": "MON" },
    { "coin": "xyz:ANT" },
    { "coin": "@107" }
  ]
}
```

- **Lookup:** at startup and whenever the file changes, the recorder looks
  each coin up on the info API (`HYPERLIQUID_INFO_URL`, default
  `https://api.hyperliquid.xyz/info`) and refuses a coin the venue does not
  list.
- **Instrument ID:** from the naming rule in
  `crates/venues/src/hyperliquid/mod.rs`, never from the host, so every
  installation names a market the same way. The rule has no exceptions:

| Market | Name | Example |
| --- | --- | --- |
| Main-dex perp | `<BASE><COLLATERAL>P` | `MONUSDCP` |
| Builder-dex perp | under its dex | `XYZ.TSLAUSDCP`, so `HYPERLIQUID.XYZ.TSLAUSDCP` |
| Spot pair | `<BASE><QUOTE>` | `@107` is `HYPEUSDC` |

- **Renamed markets:** `xyz:ANT` and `xyz:GOLD`, recorded before the rule as
  `ANTUSDCP` and `GOLDUSDCP`, are now `XYZ.ANTUSDCP` and `XYZ.GOLDUSDCP`;
  their older segments' sidecars name them the same way.
- **Market definition:** each segment's header carries instrument, coin,
  kind, dex, base, quote, and size and price decimals under
  `market_definition`. Older segments name their market through their market
  directory's sidecar.
- **Units:** quantities are base units, so no `instrument-metadata.json`
  entry is needed.

## Environment

| Variable | Default |
| --- | --- |
| `HYPERLIQUID_WS_URL` | `wss://api.hyperliquid.xyz/ws` |
| `HYPERLIQUID_INFO_URL` | `https://api.hyperliquid.xyz/info` |

## Output

```text
MARKET_DATA_ROOT/hyperliquid/events/<coin>/YYYY/MM/DD/START_STOP.avro
```
