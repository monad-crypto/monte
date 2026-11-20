# Market Sidecar Migration

The per-venue market configs, `crates/market_data/config/<venue>-market-data.json`,
are deleted. Segments recorded before their venue wrote a `market_definition`
header named their market only through those configs, so before the code that
stops reading them reaches a host, every market directory those configs
described needs its sidecar, `legacy-market.json`. The format and the order
readers look in are in
[market definitions](../architecture/market-definitions.md#older-segments-sidecars).

`scripts/market_data/write_market_sidecars.py` writes them. It is a one-time
migration, safe to rerun:

- It reads the retired configs from git (`--config-rev`) or a directory
  (`--config-dir`), and names each market as the catalog did from them.
- It writes a sidecar only where none exists. One that exists with the same
  content is left alone; one with different content is never overwritten, is
  reported under `conflicts`, and makes the script exit 1.
- It reports, under `unmapped`, every market directory it cannot name: no
  config entry, no `market_definition` in its oldest segment, and no
  `market_symbol` header. Those stay unresolved for replay and the catalog.
- `--dry-run` reports without writing.

Its JSON report lists every market directory under `written`, `unchanged`,
`conflicts`, `defined_by_header` (needs no sidecar), and `unmapped`.

## Where the old configs come from

They are gone from the tree. The revision just before the commit that
deleted them still has them:

```bash
cd /srv/algo-mm
REV=$(git log -1 --format=%H --diff-filter=D -- crates/market_data/config/perpl-market-data.json)~1
git show "$REV:crates/market_data/config/perpl-market-data.json" | head
```

`--config-rev "$REV" --repo /srv/algo-mm` reads each venue's config with
`git show "$REV:crates/market_data/config/<venue>-market-data.json"`. To use a
directory instead, export them first and pass `--config-dir`:

```bash
mkdir -p /tmp/retired-market-configs
for venue in binance bybit coinbase crystal databento drake hellotrade \
    hyperliquid kraken kuru kuru2 lighter okx perpl; do
  git show "$REV:crates/market_data/config/$venue-market-data.json" \
    > "/tmp/retired-market-configs/$venue-market-data.json"
done
```

## Production steps

Run these before deploying the code that reads sidecars: until then, nothing
reads a sidecar, so writing them early changes nothing. Run each step with
`--dry-run` first and read the report.

### 1. The Hetzner archive

On the recording host, as the user that owns `/data/market_data`, from a
checkout that has the script:

```bash
cd /srv/algo-mm
export PYTHONPATH=src
python3 scripts/market_data/write_market_sidecars.py \
  --config-rev "$REV" --repo /srv/algo-mm \
  --market-data-root /data/market_data --dry-run > /tmp/sidecars-dry-run.json
jq .summary /tmp/sidecars-dry-run.json
jq '.unmapped, .conflicts' /tmp/sidecars-dry-run.json
```

Look into every `unmapped` and `conflicts` entry before going on. Then write
them:

```bash
python3 scripts/market_data/write_market_sidecars.py \
  --config-rev "$REV" --repo /srv/algo-mm \
  --market-data-root /data/market_data > /tmp/sidecars.json
jq .summary /tmp/sidecars.json
```

A rerun should report everything under `unchanged`.

### 2. The bucket, from the archive

The segment uploader copies segments, not sidecars, so copy the archive's
sidecars to the bucket `hetzner:algo-trading/market-data/v1` by hand.
`--ignore-existing` never replaces a sidecar already there:

```bash
rclone copy /data/market_data hetzner:algo-trading/market-data/v1 \
  --include '*/legacy-market.json' --ignore-existing --dry-run
rclone copy /data/market_data hetzner:algo-trading/market-data/v1 \
  --include '*/legacy-market.json' --ignore-existing
```

### 3. The bucket's other market directories

The bucket can hold market directories the archive does not, such as ones
another installation uploaded or the archive has since pruned. List the
bucket's directories, write sidecars for them into a scratch tree, and copy
that up the same way:

```bash
rclone lsf -R --dirs-only --max-depth 4 hetzner:algo-trading/market-data/v1 \
  > /tmp/bucket-dirs.txt
python3 scripts/market_data/write_market_sidecars.py \
  --config-rev "$REV" --repo /srv/algo-mm \
  --listing /tmp/bucket-dirs.txt --output-root /tmp/bucket-sidecars
rclone copy /tmp/bucket-sidecars hetzner:algo-trading/market-data/v1 \
  --include '*/legacy-market.json' --ignore-existing --dry-run
rclone copy /tmp/bucket-sidecars hetzner:algo-trading/market-data/v1 \
  --include '*/legacy-market.json' --ignore-existing
```

With only a listing, the script cannot read headers, so `unmapped` here also
lists market directories whose segments name themselves, and ones the archive
mapped from a `market_symbol` header in step 1 (step 2 already uploaded
those). Check any that remain against the archive.

Then confirm the bucket's sidecars match what the script would write; a
difference is a sidecar that was already there:

```bash
rclone check /tmp/bucket-sidecars hetzner:algo-trading/market-data/v1 \
  --one-way --include '*/legacy-market.json'
```

### 4. Deploy

Deploy the reader change as usual ([Deployment](deployment.md)). Then check
that the catalog build and spool ingestion resolve every market directory:
the catalog build logs `Skipping segments of an unresolved market` once per
market directory it cannot name, and spool ingestion logs `Leaving spool
event ... pending`.

## Local copies

Prefetch copies a market directory's sidecar with the segments it downloads.
A local market-data root fetched before the migration already has its
segments, so prefetch fetches no sidecar for them: run the script over it
with step 1's command and your own `--market-data-root`.
