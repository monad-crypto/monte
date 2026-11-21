# Kraken Recording

Recording Kraken spot pairs over websocket v2. Shared settings are in
[Live Recording Setup](README.md). Kraken's wire format is in
[the market data spec](../../reference/market-data-spec/public-feeds.md#kraken-spot-public-market-data).

The recorder subscribes to:

- **`book`** at `KRAKEN_BOOK_DEPTH`, with a snapshot.
- **`trade`** without its snapshot of recent trades, so a reconnect does not
  archive trades twice.

## Recorded instruments

The file lists websocket v2 pairs, and nothing else:

```json
{ "instruments": [{ "pair": "BTC/USD" }, { "pair": "USDC/USD" }] }
```

- **`pair` is the v2 symbol**, which the subscribe must carry: v2 spells
  Bitcoin `BTC`, and `XBT/USD` is rejected with `Currency pair not
  supported`. REST `AssetPairs` still reports the old spelling in `altname`
  and `wsname`, but accepts the v2 pair as its `pair` query and keys its
  answer by it.
- **Lookup:** at startup and whenever the file changes, the recorder looks
  each pair up on `AssetPairs` (`KRAKEN_REST_URL`, default
  `https://api.kraken.com`). It refuses a pair the venue does not list, or
  one whose volume is not in base units (`lot` other than `unit`), so no
  `instrument-metadata.json` entry is needed.
- **Precisions come from the venue**, never the host: `pair_decimals` and
  `lot_decimals` from that answer. The recorder computes Kraken's book
  checksum at them, so a wrong value would fail every book message rather
  than mis-scale one.
- **Instrument ID:** the v2 pair's base then quote, `BTC/USD` as
  `KRAKEN.BTCUSD`, from `crates/venues/src/kraken.rs`.
- **Market definition:** each segment's header carries instrument, pair,
  kind, base, quote, and the two precisions under `market_definition`, so a
  pair any installation recorded replays and registers.

## Environment

| Variable | Default |
| --- | --- |
| `KRAKEN_WS_URL` | `wss://ws.kraken.com/v2` |
| `KRAKEN_REST_URL` | `https://api.kraken.com` |
| `KRAKEN_BOOK_DEPTH` | `1000` (one of 10, 25, 100, 500, 1000) |

## When it exits

The recorder exits with an error, for supervision to restart it:

- on a Close frame;
- on a request Kraken rejects;
- after 15 seconds with no message (Kraken sends a heartbeat every second);
- after three book checksum mismatches with no verified update between them.

A single mismatch is recovered by resubscribing the pair for a new snapshot.

## Output

```text
MARKET_DATA_ROOT/kraken/events/<pair>/YYYY/MM/DD/START_STOP.avro
```

`<pair>` is the websocket symbol with `-` for `/`, so `USDC/USD` writes under
`USDC-USD`.
