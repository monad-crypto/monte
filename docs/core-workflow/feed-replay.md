# Run Feed Replay

`feed_replay` is the quickest way to inspect normalized historical market data
for one instrument at the book-update level. It replays the same historical
packet stream used by signal sampling and strategy simulation, applies every
update to `MarketDataEngine`, and prints the feed-owned book after selected
updates.

Use it when you want to answer questions like:

- did the normalized file contain this packet, update, trade, or order id?
- did a book update move the best bid or ask the way the signal saw it?
- did a venue parser produce a locked, crossed, or stale-looking book?
- is a surprising signal sampling or simulation value already visible in raw feed
  state?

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

Times are UTC. `--start-time` is inclusive and `--stop-time` is exclusive, and
both must be on the `--date` provided.

If no `--type` is provided, the command prints every update in the requested
window:

```sh
cargo run -q -p algo-mm-market-data --bin feed_replay -- \
  --instrument PERPL.MONAUSDP \
  --date 2026-06-03 \
  --start-time 12:00:00 \
  --stop-time 12:00:10
```

## Event Filters

`--type` controls which updates are printed, not which updates are applied. The
tool still replays all updates needed to keep the book state correct.

Valid filter values:

- `trade` or `trades`: print trade updates.
- `bbo` or `bbo_quantity`: print updates where best bid or ask price or
  aggregate quantity changes.
- `bbo_price`: print updates where best bid or ask price changes.
- `all`: print every update in the requested range.

Filters can be repeated or comma-separated. They are combined with OR
semantics:

```sh
cargo run -q -p algo-mm-market-data --bin feed_replay -- \
  --instrument KURU.MONUSDC \
  --date 2026-05-26 \
  --start-time 00:00:00 \
  --stop-time 00:05:00 \
  --type trade,bbo_price \
  --market-data-root tests/fixtures/market_data
```

Use `bbo_price` when you only care about spread or midpoint changes. Use `bbo`
when a signal depends on best-level quantity, queue depth, or notional at the
top of book.

## Reading Output

The first line shows the instrument and replay window. Printed packets then
look like this:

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

Important details:

- `packet N` is the display-local packet number for packets that had at least
  one printed update.
- `updates` is the total number of updates in that market-data packet, not just
  the number that matched your filter.
- `update N` is the display-local index among printed updates within that
  packet.
- `timestamp` is printed as nanoseconds and ISO-8601 UTC.
- The book is printed after the update has been applied.
- Level index `0` is the innermost level on both sides. Asks are printed from
  farther levels toward the best ask; bids are printed from the best bid
  outward.
- Aggregate venues usually show only price and total quantity. Order-book
  venues can also show `orders=[order_id:quantity, ...]` for real order ids.

Kuru and Drake order updates, and Kuru, KURU2, Perpl, Drake, and Crystal
trades, also print venue-specific fields such as owner, maker, account id, or
portfolio, and raw prices and sizes. KURU2 trades also print `trade_id` and
`maker_fee_quote`. Level updates that carry on-chain attributes print
`block_number`, `transaction_index`, `log_index`, and `transaction_hash`.

## Data And Config

`--market-data-root` points at the local normalized market-data tree. If the
flag is omitted, `feed_replay` uses `MARKET_DATA_ROOT`, then legacy `DATA_DIR`,
then `data`.

Use `--market-data-config` when the desired venue layout or source config is
not discoverable from the default environment:

```sh
cargo run -q -p algo-mm-market-data --bin feed_replay -- \
  --instrument KURU.MONUSDC \
  --date 2026-06-29 \
  --start-time 01:00:00 \
  --stop-time 01:01:00 \
  --market-data-root /data/market_data \
  --market-data-config crates/market_data/config/kuru-market-data.json
```

If the requested window contains no updates for the instrument under the data
root, the command exits with an error. If the window has data but your filter
matches nothing, the command exits successfully after printing the replay
header.

## Choosing A Tool

Use `feed_replay` when you want to inspect normalized feed events and the
resulting book state directly.

Use [signal sampling](signal-sampling.md) when you need a matrix of sampled signal
values, lookaheads, or model-fitting data.

Use [Signal Viewer](signal-viewer.md) when you want to step through a signal
graph, displayed books, and optional simulation actions/fills in a browser.

Use strategy simulation when you need actor decisions, exchange simulator
responses, and PnL.

## Troubleshooting

If the command reports no market data, check the instrument spelling, date,
data root, and market-data config. The instrument must match the normalized id,
for example `KURU.MONUSDC` or `OKX.XAUUSDTP`.

If the output is too noisy, start with `--type bbo_price`, then broaden to
`--type bbo` or `--type all` around the suspicious timestamp.

If a signal sampling row looks wrong but feed replay looks right, inspect the same
window in Signal Viewer. The issue is more likely in signal callback timing,
validity propagation, sampling, or lookahead behavior than in raw feed parsing.
