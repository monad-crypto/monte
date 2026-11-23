# Market Stats

- **The job writes one row per instrument per UTC hour,** by replaying each
  instrument-hour through signal sampling on its own, which computes the
  hour's statistics as one row. The Data Dashboard's `/stats` page reads
  those rows.
- **The timer computes yesterday's UTC date.** Rerunning a date is safe:
  rows upsert by `(instrument, date, hour)`. Discovery does not backfill
  older dates; run them explicitly.
- **Omit `market_stats_job.instruments` to cover every instrument cataloged
  for the date;** a list restricts the job.
- **One failing instrument-hour does not stop the rest.** It is skipped and
  logged to the journal, and the service exits nonzero so the day shows
  incomplete.
- **A depth spread needs enough displayed notional on both sides;** an hour
  with no valid sample is NULL. Hours computed before 2026-10-26 still count
  trades that never printed.
- **Keep `signal_sampling_binary` at the binary the deploy builds.** One
  pinned to an older commit loses later replay fixes.

Deploying the job: [Deployment](deployment.md). The page it feeds:
[Dashboard](dashboard.md).

## Contents

- [Entry Points](#entry-points)
- [What It Measures](#what-it-measures)
- [How It Works](#how-it-works)
- [Local Usage](#local-usage)
- [Remote Usage](#remote-usage)
- [Database Load](#database-load)
- [Deployment](#deployment)
- [Dashboard](#dashboard)
- [Troubleshooting](#troubleshooting)
- [Known Data Gaps](#known-data-gaps)

## Entry Points

- `scripts/market_data/hourly_market_stats.py`: compute hourly stats from
  segments.
- `scripts/market_data/hourly_market_stats_db.py`: load the generated CSV into
  Postgres or Neon.
- `market_stats_job` in `deploy/production-services.json.example`: configure
  the generated systemd job and timer.
- `data-dashboard/stats.html`: dashboard view backed by the stats table.

## What It Measures

For each selected instrument and each hour of the requested UTC date:

| Column | Meaning |
| --- | --- |
| `trade_count` | Number of trades in the hour. |
| `base_volume` | Sum of trade quantities. |
| `notional` | Sum of `trade_quantity * trade_price`. |
| `buy_notional`, `sell_notional` | Notional from buy-side and sell-side aggressor trades. |
| `avg_bbo_spread_bps` | Average best-bid/best-ask spread in basis points, sampled on a `TimeClock`. |
| `spread_bps_100`, `spread_bps_1000`, `spread_bps_10000`, `spread_bps_25000`, `spread_bps_50000`, `spread_bps_100000` | Average fixed-notional depth spread in basis points for those quote-notional sizes. |
| `start_price` | First sampled BBO midpoint in the hour. |
| `min_trade_price`, `max_trade_price` | Trade price range in the hour. |
| `packet_count` | Market-data packet count in the hour. |
| `update_count` | Market-data update count in the hour. |

Output schema:

```text
instrument,date,hour,trade_count,base_volume,notional,buy_notional,sell_notional,avg_bbo_spread_bps,spread_bps_100,spread_bps_1000,spread_bps_10000,spread_bps_25000,spread_bps_50000,spread_bps_100000,start_price,min_trade_price,max_trade_price,packet_count,update_count
```

Trade filtering:

- Every trade the normalizer emits counts, including one of zero quantity:
  it adds to `trade_count` and the price range, but not to volume or
  notional. Hours computed before the job replayed each hour on its own
  skipped zero-quantity trades.
- Trades with no price or size never reach signal sampling: the normalizer
  drops them on every level venue (`level_events::is_print`). So Binance's
  USD-M `X: NA` trades and Lighter's zero-price deleveraging records count
  towards no statistic. Price ranges otherwise keep the venue-reported prices.
- Hours computed before 2026-10-26 include those records, so a zero
  `min_trade_price` on Lighter, or a trade count above what the venue
  printed, dates from before the filter.

## How It Works

For each instrument and UTC hour, `hourly_market_stats.py` runs one signal
sampling job whose only row, from an `EndSampler` at the end of the hour,
holds that hour's statistics. Each statistic is an `Aggregate` Signal:

| Column | `Aggregate` |
| --- | --- |
| `trade_count`, `base_volume`, `notional`, `buy_notional`, `sell_notional` | `sum` of each packet's `TradePacketAccumulatorImpulse` `count`, `quantity`, `notional`, `buy_notional`, `sell_notional` |
| `min_trade_price`, `max_trade_price` | `min` of each packet's `min_price`, `max` of its `max_price` |
| `avg_bbo_spread_bps`, `spread_bps_<notional>` | `mean` of the BBO spread, and of the `PriceForNotional` bid/ask spread at each target notional, sampled on a 60-second `TimeClock` |
| `start_price` | `first` BBO midpoint on that clock |
| `packet_count`, `update_count` | `delta` of `MarketDataCounter` `packets` and `updates` |

- Replay starts 15 minutes before the hour (`--warmup-seconds`), so the book
  is built by the hour's first clock sample. Every `Aggregate` counts from the
  hour's start, so warmup, and replay's book seeding before it, never count.
- The hours run four at a time (`--jobs`). Each writes a one-line file, which
  the job deletes once it is read.
- Each depth spread needs enough displayed notional on both sides. Invalid
  samples are left out of the average; an hour with no valid samples is NULL.
- Spreads are averaged in basis points. Signal sampling writes six decimals,
  which for a spread as a fraction would round it to 0.01 bps before
  averaging.
- The default spread sampling interval is 60 seconds; change it with
  `--sample-interval-ms`.
- With `--fetch`, the job fetches each date's files once, from the warmup
  before midnight to the end of the day.

## Local Usage

Compute one UTC date for one or more instruments:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --date 2026-11-10 \
  --instrument KURU2.MONUSDC \
  --instrument BINANCE.MONUSDTP \
  --market-data-root /data/market_data \
  --format csv \
  --output /tmp/hourly-market-stats-2026-11-10.csv
```

Without `--instrument`, the job selects every instrument with a catalog
manifest for that UTC date under `--catalog-root`. The production service
template relies on this, so newly recorded instruments are included once
their daily manifests exist.

To prefetch the needed files from object storage first:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --date 2026-11-10 \
  --remote hetzner:team-market-data \
  --market-data-root /data/market_data \
  --catalog-root /data/algo-mm-catalog \
  --fetch \
  --refresh-manifest \
  --format csv \
  --output /tmp/hourly-market-stats-2026-11-10.csv
```

## Remote Usage

To run the job over SSH on a host that has the market data on disk:

```sh
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py \
  --date 2026-11-10 \
  --instrument KURU2.MONUSDC \
  --remote-host hetzner \
  --remote-repo-path /srv/algo-mm \
  --remote-market-data-root /data/market_data \
  --remote-catalog-root /data/algo-mm-catalog \
  --remote-signal-sampling-binary target/release/signal_sampling \
  --format csv \
  --output /tmp/hourly-market-stats-2026-11-10.csv
```

## Database Load

Load a generated CSV into Postgres or Neon:

```sh
MARKET_STATS_DATABASE_URL=postgresql://... \
PYTHONPATH=src python3 scripts/market_data/hourly_market_stats_db.py upsert \
  --csv /tmp/hourly-market-stats-2026-11-10.csv \
  --table-name hourly_market_stats
```

- The loader creates the table if missing and upserts by primary key
  `(instrument, date, hour)`.
- It adds the $25k and $50k columns to existing tables.
- The database URL reaches `psql` through the environment, not the command
  line.
- For an intentional schema reset, add `--replace-table` to the command
  above.

## Deployment

Configure `market_stats_job` in `deploy/production-services.json`, then
[generate the services](deployment.md#generate-services):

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
- For an existing deployment, remove any instrument allowlist from its service
  config, regenerate the bundle, and install the updated stats script.
  Updating the template alone does not change an installed job.
- Without `fetch` the job replays files already on the host. With no
  `instruments` list either, it first exports that date's manifests into
  `market_stats_job.catalog_root` (default `/data/algo-mm-stats-catalog`) and
  discovers instruments there.
- That export includes `closed_local` and `upload_pending` segments. The
  shared catalog lists only uploaded segments, so an upload backlog would
  otherwise drop instruments whose data is on disk. The export needs
  `MARKET_DATA_SEGMENTS_DATABASE_URL`; without it the job falls back to the
  shared catalog.
- Discovery does not backfill historical rows. Run the stats command for the
  needed UTC dates and load its output.

Which host runs it:

- **Run the job on the research host, not on the host that trades.** A day's
  replays take most of a host's CPUs for an hour and up to 17 GB of memory,
  which slows the strategies' loops on a shared host.
- **A host runs the job where it installs services, unless its host config
  sets `market_stats_job`.** Set `"market_stats_job": false` in
  `deploy/production-host.json` and `"market_stats_job": true` in
  `deploy/research-host.json`, then run the
  [host helper](deployment.md#research-host) for each. On the recording
  host, the helper stops and removes the installed timer, unit, and script.
- **On a host with `install_services: false`, the job fetches each day from
  object storage** (`fetch`), whatever the services config says. It needs
  `rclone_remote` and the rclone config.
- **A fetching job waits for the day's uploads.** It checks the segment index
  every 5 minutes, for up to 2 hours, until none of the date's segments is
  `closed_local`, `upload_pending`, or `uploading`, and fails if some still
  are. A failed copy stays `uploading`, so a failing upload holds the job
  too. Uploads usually finish a few minutes after midnight UTC.
- **It lists the day from the segment index, then fetches into a scratch
  directory under `output_root`** that it deletes when it exits, so days of
  about 10 GB never pile up on the host.
- **Its env file holds only what the job needs.** The helper installs
  `/etc/algo-mm/algo-mm.env` from `algo-mm-market-stats.env.example`, if
  missing. Fill in `MARKET_DATA_SEGMENTS_DATABASE_URL` and the
  `database_url_env` the stats table is loaded through. The job stops before
  fetching anything while either is empty.

Runs and failures:

- `algo-mm-hourly-market-stats.timer` runs yesterday's UTC date by default.
- The job passes `--keep-going`: if one instrument's replay fails, it is
  skipped and the error, including `signal_sampling`'s stderr, goes to the
  journal. The other instruments' rows are still written and loaded, then the
  service exits nonzero so the day shows as incomplete.
- Rerun a date (safe, since rows upsert by `(instrument, date, hour)`):

  ```sh
  sudo systemctl set-environment ALGO_MM_STATS_DATE=2026-10-15
  sudo systemctl start algo-mm-hourly-market-stats.service
  sudo systemctl unset-environment ALGO_MM_STATS_DATE
  ```

- Leave `signal_sampling_binary` at `target/release/signal_sampling`, which
  the deploy builds from the same checkout. A binary pinned to an older commit
  loses later replay fixes: before 2026-09-23 (#50) replay loaded a whole day
  of input at once, and Crystal replay needs #66 or later.

## Dashboard

The Data Dashboard reads the stats table through `/api/hourly-stats` and
serves it at `/stats`. See [Dashboard](dashboard.md) for its
environment (`DATABASE_URL`, `MARKET_STATS_TABLE`). Instruments appear there
once stored rows exist.

## Troubleshooting

- No instruments found: pass `--instrument` explicitly or make sure the
  catalog manifests exist under `--catalog-root`.
- Signal sampling cannot find data: prefetch with `--fetch --refresh-manifest`
  or run on a host with local market data.
- A fetching job gave up waiting for uploads: the journal names how many of
  the date's segments were never uploaded. Check
  `algo-mm-catalog-upload.service` on the recording host, then rerun the date.
- Service failed: look for `hourly-market-stats: skipped` lines in its
  journal. Each names the instrument and hour and quotes `signal_sampling`'s
  error, which usually names the file it rejected.
- Database upload failed: rerun `hourly_market_stats_db.py upsert` against the
  CSV left in the configured `output_root`.
- Dashboard empty: confirm the table exists and has rows for the requested
  date and instrument.

## Known Data Gaps

- Hours computed before the job replayed each hour on its own came from one
  replay of the whole day, sampled into a table. Recomputing them changes
  three things:
  - `trade_count` counts trades too small to show in that table's six
    decimals, such as 459 COINBASE.ETHUSD trades in 2026-11-21's hour 14,
    which the old job read as zero quantity and dropped.
  - Hour 0's spreads and start price gain the 00:00 sample: the old clock
    started at midnight and first sampled at 00:01.
  - Spreads shift by up to 0.01 bps: the old job rounded each sample to
    that before averaging.

- PERPL.MONAUSDP on 2026-06-20 begins at 00:01 UTC: its midnight book
  snapshot needs incremental history from before the archive starts, so the
  first minute is not in that day's stats.
- Other partial archive days keep their available samples. Quiet days can
  have valid book samples with zero new packets or trades.
- The 2026-09-20 full rebuild's run files, CSVs, logs, and partial-day details
  are on Hetzner under `/data/hourly-market-stats/depth-20260920/`. Later
  parser and quantity-conversion changes mean its numbers need regenerating.
