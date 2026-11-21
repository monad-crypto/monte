# Finalizer And Repair

How to repair recording trees with `finalize_market_data_files`. Read the
[recording contract](README.md#recording-contract) first: a healthy recorder
never needs this.

New recordings need no separate finalizer job. On rotation, on exit
(including a `RUN_SECONDS` smoke test), and on SIGINT or SIGTERM, the
recorder finalizes its active files itself, and on start it finalizes files
an earlier run of its markets left open.

Use the finalizer only as a maintenance tool:

- **Audit** a recording tree with `--dry-run`.
- **Repair** files left open by a crash, host restart, or external kill.
- **Migrate** older live files whose start timestamp did not come from the
  first recorded event.

## Files left open

A kill, crash, or host restart can leave active files as `STARTNS.avro`. The
recorder finalizes its own on its next start. To repair them without
restarting it, or for a venue that is not running, use `--unfinalized-only`:

- **It touches only files named for their start alone**, so segments already
  registered and uploaded are never renamed.
- **It keeps the readable rows** of a file with a torn last block and removes
  files with none.
- **Check with `--dry-run` first**, then apply:

```sh
cargo run -q -p algo-mm-market-data-backfill --bin finalize_market_data_files -- \
  --apply \
  --unfinalized-only \
  --root "$MARKET_DATA_ROOT/<venue>"
```

Without `--unfinalized-only`, the finalizer renames every file whose stop does
not match its last row, including finalized files already registered and
uploaded. Use that mode only on a tree that is not registered yet, such as a
backfill staging root.

## Recorders still running

Build a skip list of open Avro files and pass it to the finalizer:

```sh
lsof -Fn -c hyperliquid_recorder \
  | awk '/^n.*\.avro$/ {print substr($0,2)}' \
  > /tmp/open-avro.txt

cargo run -q -p algo-mm-market-data-backfill --bin finalize_market_data_files -- \
  --apply \
  --unfinalized-only \
  --root "$MARKET_DATA_ROOT/hyperliquid" \
  --skip-open-list /tmp/open-avro.txt
```

## Older files with rounded starts

For older live files whose filename start was rounded to a window boundary,
repair the start from the first Avro row while preserving the stop. Do not
run it on current recordings: their rotated files are meant to start on the
window boundary.

```sh
cargo run -q -p algo-mm-market-data-backfill --bin finalize_market_data_files -- \
  --apply \
  --start-from-first-record \
  --root "$MARKET_DATA_ROOT/hyperliquid"
```
