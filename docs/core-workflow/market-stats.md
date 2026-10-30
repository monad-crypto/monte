# Market Stats

The market stats job computes one row per instrument per UTC hour from
replayed market data, for daily operational reporting and the dashboard
`/stats` page.

Entry points:

- `scripts/market_data/hourly_market_stats.py`: compute hourly stats from
  segments.
- `scripts/market_data/hourly_market_stats_db.py`: load the generated CSV into
  Postgres or Neon.
- `market_stats_job` in `deploy/production-services.json.example`: configure
  the generated systemd job and timer.
- `data-dashboard/stats.html`: dashboard view backed by the stats table.

## Contents

- [What It Measures](#what-it-measures)
- [How It Works](#how-it-works)
- [Local Usage](#local-usage)
- [Remote Usage](#remote-usage)
- [Database Load](#database-load)
- [Deployment](#deployment)
- [Dashboard](#dashboard)
- [Troubleshooting](#troubleshooting)
- [Known Data Gaps](#known-data-gaps)

## What It Measures

For each selected instrument and each hour of the requested UTC date:

| Column | Meaning |
| --- | --- |
| `trade_count` | Number of trade samples in the hour. |
| `base_volume` | Sum of trade quantities. |
| `notional` | Sum of `trade_quantity * trade_price`. |
| `buy_notional`, `sell_notional` | Notional from buy-side and sell-side aggressor trades. |
| `avg_bbo_spread_bps` | Average best-bid/best-ask spread in basis points, sampled by `ClockSampler`. |
| `spread_bps_100`, `spread_bps_1000`, `spread_bps_10000`, `spread_bps_25000`, `spread_bps_50000`, `spread_bps_100000` | Average fixed-notional depth spread in basis points for those quote-notional sizes. |
| `start_price` | First sampled BBO midpoint in the hour. |
| `min_trade_price`, `max_trade_price` | Trade price range in the hour. |
| `packet_count` | Market-data packet count in the hour. |
| `update_count` | Market-data update count in the hour. |

Rows are keyed by `instrument,date,hour`, followed by the columns above in
that order.

Trades with zero quantity or no price never reach the statistics (the
normalizer drops them, `level_events::is_print`). Hours computed before
2026-10-26 still include them, so a zero `min_trade_price` there needs
regenerating.

## How It Works

For each instrument, `hourly_market_stats.py` builds a signal sampling spec
with:

- trade impulse signals for side, quantity, and price.
- book-field signals for best bid and best ask.
- expression signals for BBO midpoint and spread.
- `PriceForNotional` bid/ask pairs for target notionals `100`, `1000`,
  `10000`, `25000`, `50000`, and `100000`.
- `MarketDataCounter` signals for packet and update counts.
- a `BookSampler`, `TradeSampler(intra_packet=True)`, and `ClockSampler`.

Then:

- Signal sampling writes a sample table for the full day, which the job
  aggregates into 24 hourly rows.
- Trade sampling runs on every trade within a packet, because
  `TradeAttrImpulse` holds only the latest trade.
- A depth spread sample needs enough displayed notional on both sides;
  invalid samples are left out, and an hour with none is NULL.
- Spreads are sampled every 60 seconds; change it with `--sample-interval-ms`.

## Local Usage

Compute one UTC date for one or more instruments:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --date 2026-06-22 \
  --instrument KURU.MONUSDC \
  --instrument BINANCE.MONUSDTP \
  --market-data-root /data/market_data \
  --format csv \
  --output /tmp/hourly-market-stats-2026-06-22.csv
```

Without `--instrument`, the job selects every instrument with a catalog
manifest for that UTC date under `--catalog-root`.

To prefetch the needed files from object storage first:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --date 2026-06-22 \
  --remote hetzner:team-market-data \
  --market-data-root /data/market_data \
  --catalog-root /data/algo-mm-catalog \
  --fetch \
  --refresh-manifest \
  --format csv \
  --output /tmp/hourly-market-stats-2026-06-22.csv
```

## Remote Usage

To run the job over SSH on a host that has the market data on disk:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --date 2026-06-22 \
  --instrument KURU.MONUSDC \
  --remote-host hetzner \
  --remote-repo-path /srv/algo-mm \
  --remote-market-data-root /data/market_data \
  --remote-catalog-root /data/algo-mm-catalog \
  --remote-signal-sampling-binary target/release/signal_sampling \
  --format csv \
  --output /tmp/hourly-market-stats-2026-06-22.csv
```

## Database Load

Load a generated CSV into Postgres or Neon:

```sh
MARKET_STATS_DATABASE_URL=postgresql://... \
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats_db.py upsert \
  --csv /tmp/hourly-market-stats-2026-06-22.csv \
  --table-name hourly_market_stats
```

- The loader creates the table if missing and upserts by primary key
  `(instrument, date, hour)`.
- For an intentional schema reset, add `--replace-table`.

## Deployment

Configure `market_stats_job` in `deploy/production-services.json`, then
[generate the services](../operations/deployment.md#generate-services):

```json
{
  "market_stats_job": {
    "enabled": true,
    "output_root": "/data/hourly-market-stats",
    "on_calendar": "*-*-* 01:15:00 UTC",
    "sample_interval_ms": 60000,
    "output_format": "csv",
    "signal_sampling_binary": "target/release/signal_sampling",
    "database_upload": true,
    "database_url_env": "MARKET_STATS_DATABASE_URL",
    "database_table": "hourly_market_stats",
    "psql_bin": "psql"
  }
}
```

Instrument selection:

- Omit `market_stats_job.instruments` (or set `[]`) to compute every
  instrument cataloged for the date. Set a list only to restrict the job on
  purpose.
- Without `fetch` the job replays files already on the host. With no
  `instruments` list either, it first exports that date's manifests, including
  `closed_local` and `upload_pending` segments, into
  `market_stats_job.catalog_root` (default `/data/algo-mm-stats-catalog`) and
  discovers instruments there. The export needs
  `MARKET_DATA_SEGMENTS_DATABASE_URL`; without it the job falls back to the
  shared catalog, which lists only uploaded segments.

Runs and failures:

- `algo-mm-hourly-market-stats.timer` runs yesterday's UTC date by default.
- The job passes `--keep-going`: a failed instrument is skipped and logged,
  the others are still written and loaded, and the service exits nonzero.
- Rerun a date (safe, since rows upsert by `(instrument, date, hour)`):

  ```sh
  sudo systemctl set-environment ALGO_MM_STATS_DATE=2026-10-15
  sudo systemctl start algo-mm-hourly-market-stats.service
  sudo systemctl unset-environment ALGO_MM_STATS_DATE
  ```

- Leave `signal_sampling_binary` at `target/release/signal_sampling`, which
  the deploy builds from the same checkout; a pinned older binary misses
  replay fixes.

## Dashboard

The Data Dashboard serves the stats table at `/stats` (API
`/api/hourly-stats`). See [Dashboard](../operations/dashboard.md) for its
environment (`DATABASE_URL`, `MARKET_STATS_TABLE`).

## Troubleshooting

- No instruments found: pass `--instrument` explicitly or make sure the
  catalog manifests exist under `--catalog-root`.
- Signal sampling cannot find data: prefetch with `--fetch --refresh-manifest`
  or run on a host with local market data.
- Service failed: look for `hourly-market-stats: skipped` lines in its
  journal; each names the instrument and quotes `signal_sampling`'s error.
- Database upload failed: rerun `hourly_market_stats_db.py upsert` against the
  CSV left in the configured `output_root`.

## Known Data Gaps

- PERPL.MONAUSDP on 2026-06-20 begins at 00:01 UTC: its midnight book
  snapshot needs incremental history from before the archive starts, so the
  first minute is not in that day's stats.
- Quiet days can have valid book samples with zero new packets or trades.
