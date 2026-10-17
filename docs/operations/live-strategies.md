# Running Live Strategies

`algo_mm_bot` runs a strategy against the live market-data bus in one of two
modes:

| Mode | Flag | Orders |
| --- | --- | --- |
| Shadow | `--shadow-live` | Never sent. A local client acknowledges them. |
| Kuru live | `--kuru-live` | Signed and sent to Kuru on chain. |

Both modes use the same runtime config, signal graph, actor logic, post-trade
action records, and `VenueEventLoop::process_live_packet` path. Only the
execution client differs. Both load with the strategy stopped unless
`--start-running` is passed.

This page covers running the bot. For how the live runner works, including
order sending, order events, rejects, and shutdown, see
[Prod Strategy Architecture](../architecture/prod-strategy-architecture.md).

## Contents

- [Shadow Mode](#shadow-mode)
  - [Run](#run)
  - [Smoke Test](#smoke-test)
  - [Records](#records)
- [Kuru Live](#kuru-live)
- [Strategy Log File](#strategy-log-file)

## Shadow Mode

Shadow mode runs a strategy on live feed-publisher data without sending real
orders. Its client generates local accepted, cancel-accepted, and
modify-accepted order events and never talks to Kuru. It does not invent fills.

Run shadow mode before enabling real execution for a strategy config.

### Run

Start the feed publishers with live NATS enabled:

```sh
export MARKET_DATA_NATS_URL=nats://127.0.0.1:4222
```

Then run the bot on the same host:

```sh
target/release/algo_mm_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --prod-strategy-id 0 \
  --shadow-live \
  --nats-url nats://127.0.0.1:4222
```

If no `--subject` is supplied, `algo_mm_bot` derives subjects from
`strategy.feeds`. For the XAUT strategy this subscribes to:

```text
md.binance.xautusdtp.default
md.kuru.xaut0usdc.default
md.okx.xauusdtp.default
```

Pass `--subject` one or more times to override the derived subjects.

### Smoke Test

Use `--max-messages 0` to validate config loading, post-trade sink opening,
strategy assembly, and NATS subject derivation without connecting to NATS:

```sh
target/release/algo_mm_bot \
  --config /path/to/runtime.json \
  --strategy /path/to/strategy.json \
  --shadow-live \
  --max-messages 0
```

For a finite live smoke test, pass a positive `--max-messages`. The process
prints a summary with packet counts, order requests, action records, fills, and
last event timestamps by instrument before exiting.

### Records

Shadow live writes action records to the configured `post_trade.jsonl_path`.
Because it never creates fills, fill records should remain empty unless a later
shadow execution model explicitly adds simulated fills.

## Kuru Live

Real Kuru execution uses the same market-data loop as shadow mode, but swaps in
the on-chain Kuru client. Keep each strategy's runtime config and secrets in a
dedicated host-local directory:

```text
/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/
  strategy.json
  runtime.json
  secrets.env
```

`strategy.json` is the behavior-only strategy definition shared by simulation
and prod. It contains Actors, Signals, feeds, PnL valuation, and PnL monitor
parameters. Its canonical JSON hash is the strategy identity to compare across
simulation and live runs.

`runtime.json` is the non-secret prod wrapper. It contains prod/runtime concerns
such as venue address, post-trade output paths, tick size, and live order
guardrails. It does not embed or point at `strategy.json`; pass the strategy file
to `algo_mm_bot` with `--strategy`.

`secrets.env` is host-local and should be owned by the strategy service user
with restrictive permissions, for example `0600`. It should contain the private
execution settings for that strategy:

```text
KURU_PRIVATE_KEY=...
KURU_RPC_URL=https://...
KURU_CHAIN_ID=...
```

Run live mode with the strategy secret file explicitly:

```sh
target/release/algo_mm_bot \
  --config /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/runtime.json \
  --strategy /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/strategy.json \
  --secrets-env /data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/secrets.env \
  --prod-strategy-id 0 \
  --kuru-live \
  --nats-url nats://127.0.0.1:4222
```

Use `--max-messages 0` as a no-NATS assembly check. In Kuru live mode this still
loads the secret file, connects to RPC, and fetches Kuru market parameters, so it
is a useful credentials/config smoke test before sending orders.

After any stop other than a clean graceful shutdown, check the account's resting
orders on the book and cancel any the bot does not know about. A new process
does not learn about orders from an earlier run. See
[Risk And Shutdown Behavior](../architecture/prod-strategy-architecture.md#9-risk-and-shutdown-behavior).

## Strategy Log File

Both live modes write a strategy log file: every order action, fill, reject, and
runtime error, the same batches published on `strategy.<id>.log` for the
viewer. The viewer only holds what it saw live, so this file is the durable
copy.

By default it goes beside the post-trade output, one file per run:

```text
<dir of post_trade.jsonl_path>/strategy_log/<session_id>.jsonl
```

The session id is the one the status payload carries and the viewer shows when
it notes a restart, so a file lines up with a run without guesswork. The bot
prints the path at startup. Pass `--strategy-log-dir DIR` to put the files
elsewhere, or `--strategy-log-dir none` to write none.

Each line is one entry, tagged with the sequence of the batch it arrived in:

```json
{"sequence":2,"timestamp_ns":1792269268122029568,"kind":"cancel","client_order_id":"Strategy:test|Quoter:q|buy|1","instrument":"KURU.XAUT0USDC","side":"buy","price":3300.84,"quantity":0.05,"message":null,"transaction_hash":null}
```

A full telemetry queue drops a whole batch, from the file as well as the bus, so
a jump in `sequence` means entries are missing. The file is written by the
status-publisher thread and flushed after each batch, never by the trading loop:
a slow or full disk costs telemetry, not trading. A write that fails is reported
once and the run continues without the file.
