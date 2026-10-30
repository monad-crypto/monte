# Run Feed Replay

`feed_replay` prints the book for one instrument, update by update, from
segments, through the same `MarketDataEngine` path as signal sampling and
strategy simulation. Use it to check whether a packet, trade, or order is in
the data, whether a parser produced a locked, crossed, or stale book, and
whether a surprising signal value is already visible in the feed.

## Quick Start

From the repo root:

```sh
cargo run -q -p algo-mm-market-data --bin feed_replay -- \
  --instrument KURU.MONUSDC \
  --date 2026-05-26 \
  --start-time 00:00:00 \
  --stop-time 00:01:00 \
  --type bbo \
  --market-data-root tests/fixtures/market_data
```

- Times are UTC. `--start-time` is inclusive, `--stop-time` exclusive, and
  both must be on `--date`.
- Without `--type`, every update in the window is printed.

## Event Filters

`--type` controls which updates are printed, not which are applied: every
update is still replayed so the book stays correct.

| Value | Prints |
| --- | --- |
| `trade`, `trades` | Trade updates |
| `bbo`, `bbo_quantity` | Updates that change best bid or ask price or aggregate quantity |
| `bbo_price` | Updates that change best bid or ask price |
| `all` | Every update in the range |

- Repeat `--type` or comma-separate values (`--type trade,bbo_price`); they
  combine with OR.

## Reading Output

The first line shows the instrument and replay window. Packets then look like:

```text
----------------------------------------- packet 0 ------------------------------------------
  timestamp:               1782068416994000000 [2026-06-21T19:00:16.994000000Z]
  updates:                 15

update 0
  update_type:             LevelUpdate
  instrument:              KURU.MONUSDC
  timestamp:               1782068416994000000 [2026-06-21T19:00:16.994000000Z]
  source_event_type:       ...
  side:                    Buy
  price:                   0.123456
  qty_before:              1.000000
  qty_after:               2.000000
  level:                   -
book instrument=KURU.MONUSDC top_10:
  asks:
     1 price=0.124000 total=       10.000000
     0 price=0.123900 total=        4.000000
  bids:
     0 price=0.123456 total=        2.000000
     1 price=0.123400 total=        9.000000
```

- `packet N`: display-local number, counting only packets with a printed
  update.
- `updates`: all updates in the packet, not just those matching the filter.
- `update N`: display-local index among printed updates in the packet.
- `timestamp`: nanoseconds and ISO-8601 UTC.
- The book is printed after the update is applied.
- Level `0` is the innermost level on both sides. Asks print from farther
  levels toward the best ask; bids from the best bid outward.
- Aggregate venues usually show price and total only. Order-book venues can
  also show `orders=[order_id:quantity, ...]`.
- On-chain venues also print venue fields (owner, maker, account, raw prices
  and sizes) and `block_number`, `transaction_index`, `log_index`, and
  `transaction_hash` where present.

## Data And Config

- `--market-data-root`: the local market-data tree. Defaults to
  `MARKET_DATA_ROOT`, then legacy `DATA_DIR`, then `data`.
- `--market-data-config`: a venue config such as
  `crates/market_data/config/kuru-market-data.json`, when it is not
  discoverable from the default environment.

- A window with no updates for the instrument exits with an error. A window
  with data but no filter match exits successfully after the replay header.

## Choosing A Tool

| Need | Tool |
| --- | --- |
| Normalized updates and the resulting book | `feed_replay` |
| A table of sampled signal values, lookaheads, or model-fitting data | [Signal sampling](signal-sampling.md) |
| Step through a signal graph, books, and optional simulation actions/fills in a browser | [Signal Viewer](signal-viewer.md) |
| Actor decisions, exchange simulator responses, and PnL | Strategy simulation |

## Troubleshooting

- **No market data**: check the instrument ID, date, data root, and
  market-data config.
- **Too noisy**: start with `--type bbo_price`, then widen to `--type bbo` or
  `--type all` around the suspicious timestamp.
- **A signal sampling row looks wrong but feed replay looks right**: inspect
  the same window in Signal Viewer; the issue is likely signal timing,
  validity, sampling, or lookahead.
