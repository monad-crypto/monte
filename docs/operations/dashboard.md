# Dashboard

The dashboard lives under `data-dashboard/`.

## Pages

Pages:

- `/` and `/coverage`: market-data availability.
- `/stats`: hourly market stats.

## Data Sources

Both APIs use Postgres/Neon through `DATABASE_URL`. Availability reads
`market_data_segments`; Stats reads `hourly_market_stats`. The availability API
has no object-storage fallback. Spool ingestion populates the segment index;
the separate market stats job populates the hourly table.

## Environment

Set this in the repository `.env` for local use, or in Vercel for deployment:

```dotenv
DATABASE_URL=postgresql://user:password@host/db?sslmode=require
# Optional table overrides:
MARKET_DATA_SEGMENTS_TABLE=market_data_segments
MARKET_STATS_TABLE=hourly_market_stats
```

The dashboard does not need S3 credentials. Recording and upload services keep
their own environment settings. Use the same database for those services and
the dashboard. For Vercel, set the Root Directory to `data-dashboard` and
redeploy after changing environment variables.

## References

For local dashboard details, see [data-dashboard/README.md](../../data-dashboard/README.md).
For stats generation, see [Market Stats](../core-workflow/market-stats.md).
