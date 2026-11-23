"""Wait until the segment index shows none of a date's segments left to upload.

A job that fetches a day from object storage sees only uploaded segments. If
the recording host has a backlog, the job would silently compute the day
without the segments still on that host, so it waits here first.
"""

from __future__ import annotations

import argparse
from datetime import date
import sys
import time
from typing import Callable

from algo_trading.market_data.metadata_db import (
    DEFAULT_DATABASE_URL_ENV,
    DEFAULT_TABLE_NAME,
)
from algo_trading.market_data.psql import (
    PsqlRunner,
    psql_env,
    quote_table_name,
    require_database_url,
    run_psql_checked,
    sql_literal,
)
# Every status catalog upload still has to copy, including `uploading`: a
# batch is marked that before its copies start, and a failed copy keeps it.
from algo_trading.market_data.sync import DEFAULT_UPLOAD_STATUSES

DEFAULT_ATTEMPTS = 24
DEFAULT_INTERVAL_SECONDS = 300


def count_not_uploaded(
    *,
    database_url: str,
    day: date,
    table_name: str = DEFAULT_TABLE_NAME,
    psql_bin: str = "psql",
    runner: PsqlRunner | None = None,
) -> int:
    """How many of `day`'s segments are closed but not yet uploaded."""
    runner = runner or run_psql_checked
    statuses = ", ".join(sql_literal(status) for status in DEFAULT_UPLOAD_STATUSES)
    query = (
        f"SELECT count(*) FROM {quote_table_name(table_name)} "
        f"WHERE date = {sql_literal(day.isoformat())} AND status IN ({statuses})"
    )
    result = runner(
        [psql_bin, "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-c", query],
        env=psql_env(database_url),
    )
    return int(result.stdout.strip())


def await_uploads(
    *,
    database_url: str,
    day: date,
    attempts: int = DEFAULT_ATTEMPTS,
    interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
    table_name: str = DEFAULT_TABLE_NAME,
    psql_bin: str = "psql",
    runner: PsqlRunner | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Check up to `attempts` times, `interval_seconds` apart, until nothing is
    left to upload. Returns the count from the last check: 0 once done."""
    if attempts <= 0:
        raise ValueError("attempts must be positive")
    remaining = -1
    for attempt in range(1, attempts + 1):
        remaining = count_not_uploaded(
            database_url=database_url,
            day=day,
            table_name=table_name,
            psql_bin=psql_bin,
            runner=runner,
        )
        if remaining == 0:
            return 0
        print(
            f"await-uploads: {remaining} segments for {day} not uploaded yet "
            f"(check {attempt} of {attempts})",
            file=sys.stderr,
        )
        if attempt < attempts:
            sleep(interval_seconds)
    return remaining


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="await-uploads",
        description="Wait until none of a date's segments is left to upload.",
    )
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--database-url-env", default=DEFAULT_DATABASE_URL_ENV)
    parser.add_argument("--table-name", default=DEFAULT_TABLE_NAME)
    parser.add_argument("--psql-bin", default="psql")
    parser.add_argument("--attempts", type=int, default=DEFAULT_ATTEMPTS)
    parser.add_argument("--interval-seconds", type=float, default=DEFAULT_INTERVAL_SECONDS)
    args = parser.parse_args(argv)
    remaining = await_uploads(
        database_url=require_database_url(parser, args.database_url_env),
        day=args.date,
        attempts=args.attempts,
        interval_seconds=args.interval_seconds,
        table_name=args.table_name,
        psql_bin=args.psql_bin,
    )
    if remaining:
        print(
            f"await-uploads: giving up; {remaining} segments for {args.date} "
            "were never uploaded",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
