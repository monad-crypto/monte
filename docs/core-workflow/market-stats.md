# Market Stats

The market stats job computes one row per instrument per UTC hour from replayed
market data. It is intended for daily operational reporting and the dashboard
stats view.

The main entry points are:

- `scripts/market_data/hourly_market_stats.py`: compute hourly stats from market-data files.
- `scripts/market_data/hourly_market_stats_db.py`: load the generated CSV into Postgres or
  Neon.
- `market_stats_job` in `deploy/production-services.json.example`: configure the
  generated systemd job and timer.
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
- [September 2026 Rebuild](#september-2026-rebuild)

## What It Measures

For each selected instrument and each hour of the requested UTC date, the job
emits:

- `trade_count`: number of trade samples in the hour.
- `base_volume`: sum of trade quantities.
- `notional`: sum of `trade_quantity * trade_price`.
- `buy_notional`: notional from buy-side aggressor trades.
- `sell_notional`: notional from sell-side aggressor trades.
- `avg_bbo_spread_bps`: average best-bid/best-ask spread in basis points,
  sampled by `ClockSampler`.
- `spread_bps_100`, `spread_bps_1000`, `spread_bps_10000`,
  `spread_bps_25000`, `spread_bps_50000`, `spread_bps_100000`: average fixed-notional depth spread in basis points for
  those quote-notional sizes.
- `start_price`: first sampled BBO midpoint in the hour.
- `min_trade_price` and `max_trade_price`: trade price range in the hour.
- `packet_count`: market-data packet count in the hour.
- `update_count`: market-data update count in the hour.

Zero-quantity trade observations are ignored when computing trade statistics.
Trades with no price or size never reach the sampler at all: the normalizer
drops them on every level venue (`level_events::is_print`), so Binance's USD-M
`X: NA` trades and Lighter's zero-price deleveraging records count towards no
statistic. Price ranges otherwise retain source-reported prices. Hours computed
before 2026-10-26 include those records, so a zero `min_trade_price` on Lighter,
or a trade count above what the venue printed, dates from before the filter.

The output schema is:

```text
instrument,date,hour,trade_count,base_volume,notional,buy_notional,sell_notional,avg_bbo_spread_bps,spread_bps_100,spread_bps_1000,spread_bps_10000,spread_bps_25000,spread_bps_50000,spread_bps_100000,start_price,min_trade_price,max_trade_price,packet_count,update_count
```

## How It Works

For each instrument, `hourly_market_stats.py` builds a signal sampling spec with:

- trade impulse signals for side, quantity, and price.
- book-field signals for best bid and best ask.
- expression signals for BBO midpoint and spread.
- `PriceForNotional` bid/ask pairs for target notionals `100`, `1000`,
  `10000`, `25000`, `50000`, and `100000`.
- `MarketDataCounter` signals for packet and update counts.
- a `BookSampler`, `TradeSampler(intra_packet=True)`, and `ClockSampler`.

Trade sampling runs on every trade within a packet because `TradeAttrImpulse`
contains only the latest trade. Sampling at packet end would omit earlier
trades, understating counts and volumes and potentially missing price extrema.
Historical rows generated with packet-end trade sampling require regeneration.

Signal sampling writes a temporary sample table for the full day. The Python job then
aggregates that sample table into 24 hourly rows.

Each depth spread requires enough displayed notional on both sides. Invalid
samples are omitted from the average; an hour with no valid samples is NULL.
The database loader adds the $25k and $50k columns to existing tables.

The default spread sampling interval is 60 seconds. Change it with
`--sample-interval-ms`.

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

If no `--instrument` is provided, the job discovers all instruments with catalog
manifests for the requested UTC date under `--catalog-root`. This is the default
for the production service template, so newly recorded instruments are included
once their daily manifests are available. Instruments without a manifest for
that date are not selected.

To prefetch required files from object storage before computing stats:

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

The command can also SSH to a host and run the stats job there. This is useful
when the host has local market data on disk.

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

The loader creates the target table if it does not exist and upserts by primary
key `(instrument, date, hour)`. The database URL is passed to `psql` through the
environment, not as a command-line argument.

For intentional schema resets:

```sh
MARKET_STATS_DATABASE_URL=postgresql://... \
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats_db.py upsert \
  --csv /tmp/hourly-market-stats-2026-06-22.csv \
  --table-name hourly_market_stats \
  --replace-table
```

## Deployment

The generated production service bundle can include a daily market stats job.
Configure `market_stats_job` in `deploy/production-services.json`:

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

Generate service files:

```sh
PYTHONPATH=src python3 scripts/deployment/services.py generate \
  --config deploy/production-services.json \
  --output-dir /tmp/algo-mm-production-services
```

Omit `market_stats_job.instruments` (or set it to `[]`) to compute stats for
every instrument cataloged for the requested date. Set an explicit list only
when intentionally restricting the job. For an existing deployment, remove any
instrument allowlist from its service configuration, regenerate the bundle, and
install the updated stats script. Updating the template alone does not change an
installed job.

Without `fetch`, the job replays files already on the host. When it also has
no `instruments` list, it first exports
that date's manifests into `market_stats_job.catalog_root` (default
`/data/algo-mm-stats-catalog`) and discovers instruments there. That export
includes `closed_local` and `upload_pending` segments, which the shared catalog
leaves out. The shared catalog lists only uploaded segments, so an upload backlog
would otherwise drop instruments whose data is on disk. The export needs
`MARKET_DATA_SEGMENTS_DATABASE_URL`. Without it, the job falls back to the
shared catalog.

The job passes `--keep-going`. If one instrument's replay fails, it is skipped,
and the error, including `signal_sampling`'s stderr, goes to the journal. The other
instruments' rows are still written and loaded. The service then exits nonzero
so the day shows as incomplete. To rerun a date:

```sh
sudo systemctl set-environment ALGO_MM_STATS_DATE=2026-10-15
sudo systemctl start algo-mm-hourly-market-stats.service
sudo systemctl unset-environment ALGO_MM_STATS_DATE
```

Rerunning the whole date is safe because rows upsert by
`(instrument, date, hour)`.

Leave `signal_sampling_binary` at `target/release/signal_sampling`, which the deploy
builds from the same checkout. A binary pinned to an older commit loses later
replay fixes. Before 2026-09-23 (#50), replay loaded a whole day of input at
once, and Crystal replay needs #66 or later.

When enabled, the generated `algo-mm-hourly-market-stats.timer` runs yesterday's
UTC date by default. Set `ALGO_MM_STATS_DATE=YYYY-MM-DD` in the service
environment for a manual one-day rerun.

## Dashboard

The data dashboard reads the stats table through `/api/hourly-stats` and serves
the page at `/stats`. Configure the dashboard environment with:

```text
DATABASE_URL=postgresql://...
MARKET_STATS_TABLE=hourly_market_stats
```

## Troubleshooting

- If the job finds no instruments, pass `--instrument` explicitly or ensure the
  catalog manifests exist under `--catalog-root`.
- If signal sampling cannot find data, prefetch with `--fetch --refresh-manifest` or
  run on a host with local market data.
- If the service fails, look for `hourly-market-stats: skipped` lines in its
  journal. Each one names the instrument and quotes `signal_sampling`'s error, which
  usually names the file it rejected.
- If database upload fails, rerun `hourly_market_stats_db.py upsert` against the
  CSV left in the configured `output_root`.
- If the dashboard is empty, confirm the target table exists and contains rows
  for the requested date and instrument.

The daily job discovers instruments from the catalog rather than maintaining a
separate instrument allowlist. Dashboard instruments appear when stored rows
are available. Enabling discovery does not backfill historical rows; run the
stats command for the required UTC dates and load its output.

## September 2026 Rebuild

This section records the 2026-09-20 operation.
It does not describe the current database contents or host configuration.
Later parser and quantity-conversion changes require new statistics.

The 2026-09-20 rebuild replaced the stats table with 21,000 verified rows for
875 instrument-days across the 14 configured instruments, through 2026-09-19.
It includes the $25k and $50k depth spreads. The plan used available archive
dates, including records cataloged under raw exchange IDs.

PERPL.MONAUSDP on 2026-06-20 begins at 00:01 UTC. Its midnight snapshot requires
incremental history from before the archive starts. The first minute is not
included in that day's stats. Other partial archive days retain their available
samples. Quiet days can have valid book samples with zero new packets or trades.

The replay inputs included valid unfinished archive files and excluded an
incomplete Coinbase Avro file. Where earlier initialization was needed, its
packet and update counters were subtracted before hourly aggregation. Existing
PERPL crossed-book values were not changed by this work.

Run files, CSVs, logs, and partial-day details are on Hetzner under
`/data/hourly-market-stats/depth-20260920/`. At the time of the rebuild, the deployed stats job used
`/opt/algo-mm/bin/signal_dump-market-stats`, the tested replay binary used for
this rebuild, and the `DATABASE_URL` setting.
