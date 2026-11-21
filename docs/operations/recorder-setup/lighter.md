# Lighter Recording

Recording Lighter perpetual and spot markets. Shared settings are in
[Live Recording Setup](README.md).

The recorder subscribes to `order_book/{market_index}` and
`trade/{market_index}`. The order book channel sends an initial full snapshot,
then changed aggregate levels.

## Recorded instruments

The file lists market indexes, and nothing else:

```json
{ "instruments": [{ "market_index": 91 }, { "market_index": 1 }] }
```

- **Finding an index:** `https://explorer.elliot.ai/api/markets`, or the
  documented endpoint at `https://apidocs.lighter.xyz/reference/get_markets`.
- **Lookup:** at startup and whenever the file changes, the recorder looks
  each index up on `orderBooks` (`LIGHTER_REST_URL`, default
  `https://mainnet.zklighter.elliot.ai`, path `/api/v1/orderBooks`).
- **Refused:** an index the venue does not list, or a market whose size
  `multiplier` is not 1. So quantities are always base units and no
  `instrument-metadata.json` entry is needed.
- **Instrument ID:** a perp is `<SYMBOL>USDCP` (`91`, MON, is
  `LIGHTER.MONUSDCP`), a spot market `<BASE><QUOTE>` (`weETH/USDC` is
  `LIGHTER.WEETHUSDC`), from `crates/venues/src/lighter.rs`.
- **Market definition:** each segment's header carries instrument, market
  index, kind, the venue's symbol, base, quote, and size and price decimals
  under `market_definition`, so a market any installation recorded replays
  and registers.

## Environment

| Variable | Default |
| --- | --- |
| `LIGHTER_WS_URL` | `wss://mainnet.zklighter.elliot.ai/stream?readonly=true` |
| `LIGHTER_REST_URL` | `https://mainnet.zklighter.elliot.ai` |

## Output

```text
MARKET_DATA_ROOT/lighter/<market_type>/events/<symbol>/YYYY/MM/DD/START_STOP.avro
```

`<symbol>` is a perp's base (`MON`) or a spot market's instrument symbol
(`WEETHUSDC`).
