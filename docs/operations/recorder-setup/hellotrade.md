# HelloTrade Recording

Recording HelloTrade from its unauthenticated public WebSocket. Shared
settings are in [Live Recording Setup](README.md); HelloTrade differs from the
[recording contract](README.md#recording-contract) in its own archive writer.

Sources: [books](https://docs.hello.trade/developer-tools/websocket-api/market-data/partial-order-book),
[trades](https://docs.hello.trade/developer-tools/websocket-api/market-data/live-trades).

## Recorded instruments

The file lists HelloTrade symbols, the `native_id` order entry trades, and
nothing else:

```json
{ "instruments": [{ "native_id": "BTC" }, { "native_id": "NVDA" }] }
```

- **Lookup:** at startup the recorder reads the `instruments` channel's
  listing on a connection of its own. It refuses a symbol the venue does not
  list, or one carrying a contract size, so quantities are always in the
  underlying and no `instrument-metadata.json` entry is needed.
- **Instrument ID:** symbol, quote currency, `P`, so `BTC` is
  `HELLOTRADE.BTCUSDCP`, from `crates/venues/src/hellotrade/market.rs`.
- **Market definition:** each segment's header carries instrument, symbol,
  numeric ID, kind, base, quote, and price and quantity precisions under
  `market_definition`. Older segments name their market through their market
  directory's sidecar.

## Running it

- **Required:** `MARKET_DATA_RECORDED_INSTRUMENTS`, `MARKET_DATA_ROOT`, and
  `SEGMENT_SECONDS=900`. No API key.
- **Optional:** `RUN_SECONDS` bounds a diagnostic run; `AVRO_CODEC` and
  `AVRO_ZSTD_LEVEL` work as for the other recorders.
- **Restarts:** the production service restarts on disconnect or a stale
  feed. SIGINT flushes and finalizes files.
- **Reconnects** skip the initial recent-trade snapshot until each symbol's
  zero-quantity boundary arrives, avoiding duplicate prints.

| Variable | Default | Values |
| --- | --- | --- |
| `HELLOTRADE_WS_URL` | `wss://marketdata.app.hello.trade/ws` | |
| `HELLOTRADE_LEVELS` | `20` | 1, 5, 10, 20, 100 |
| `HELLOTRADE_ORDERBOOK_INTERVAL_MS` | `100` | 100, 1000, 2000 |

## What it records

Order-book snapshots at the configured depth and interval, live trades,
snapshot boundaries, corrections, and instrument metadata.

- **Location:** `hellotrade/events/<raw_symbol>/YYYY/MM/DD/`, using
  [schemas/hellotrade_market_event.avsc](../../../crates/market_data/schemas/hellotrade_market_event.avsc).
- **Each record** has typed receive and source timestamps, session ID,
  sequence, symbol, and checkpoint flag.
- **A typed Avro union** holds book levels (with order counts), trades with
  inferred side and snapshot flag, snapshot-end markers, trade corrections,
  or instrument metadata. No JSON event body is stored or parsed in replay.
- **Replay runs on receive time**, preserving cross-channel causality.
- **A book checkpoint seeds each new segment;** checkpoint rows are marked.
- **The finalized-file spool** registers canonical symbols in Postgres for
  upload and dashboard coverage.

## Trades and corrections

- **No aggressor side or trade ID.** Direction is inferred from the BBO and
  tick rule and stored in the archive. A trade with no inferable direction is
  archived but omitted from signals.
- **Identical prints are kept**, not deduplicated by price and time.
- **Negative quantities are trade cancellations**, never sell prints. They
  are kept as typed correction records and reported as live status events.
- **Replay skips corrections** and reports their count per instrument and
  requested interval. It does not retract canceled trades or subtract their
  volume, because the engine cannot undo earlier trades.
- **Corrections never** generate trade signals or modify the snapshot book.

This feed suits snapshot-based research, not exact order-level queue
reconstruction. There is no historical order-book backfill adapter.

## Fixture generation

For deterministic fixtures, set `HELLOTRADE_INPUT_JSONL` to a recording with
`received_ns` and `message` per line.

- **Offline mode** disables live publication and resolves the recorded
  symbols from the instrument listing the recording opens with.
- **Use an isolated data root** and no segment spool when generating test
  archives.
