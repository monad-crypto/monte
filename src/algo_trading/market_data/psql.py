"""Helpers for running psql scripts against a Postgres URL without putting the
URL in argv."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import subprocess
from typing import Callable
from urllib.parse import parse_qsl
from urllib.parse import unquote
from urllib.parse import urlsplit

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
PsqlRunner = Callable[..., subprocess.CompletedProcess[str]]
LIBPQ_QUERY_ENV = {
    "application_name": "PGAPPNAME",
    "channel_binding": "PGCHANNELBINDING",
    "connect_timeout": "PGCONNECT_TIMEOUT",
    "gssencmode": "PGGSSENCMODE",
    "krbsrvname": "PGKRBSRVNAME",
    "requirepeer": "PGREQUIREPEER",
    "sslcert": "PGSSLCERT",
    "sslcompression": "PGSSLCOMPRESSION",
    "sslcrl": "PGSSLCRL",
    "sslkey": "PGSSLKEY",
    "sslmode": "PGSSLMODE",
    "sslrootcert": "PGSSLROOTCERT",
    "target_session_attrs": "PGTARGETSESSIONATTRS",
}


def libpq_env_from_database_url(database_url: str) -> dict[str, str]:
    """Translate a Postgres URL into libpq env vars without exposing it in argv."""
    parsed = urlsplit(database_url)
    if parsed.scheme not in {"postgres", "postgresql"}:
        return {"PGDATABASE": database_url}

    env: dict[str, str] = {}
    if parsed.hostname:
        env["PGHOST"] = parsed.hostname
    if parsed.port is not None:
        env["PGPORT"] = str(parsed.port)
    if parsed.username is not None:
        env["PGUSER"] = unquote(parsed.username)
    if parsed.password is not None:
        env["PGPASSWORD"] = unquote(parsed.password)

    database = parsed.path[1:] if parsed.path.startswith("/") else parsed.path
    if database:
        env["PGDATABASE"] = unquote(database)

    for key, value in parse_qsl(parsed.query, keep_blank_values=True):
        env_name = LIBPQ_QUERY_ENV.get(key)
        if env_name:
            env[env_name] = value
    return env


def psql_env(database_url: str) -> dict[str, str]:
    """The process environment with `database_url`'s libpq variables applied."""
    env = os.environ.copy()
    env.update(libpq_env_from_database_url(database_url))
    return env


def run_psql_file(
    runner: PsqlRunner,
    *,
    psql_bin: str,
    script_path: str | Path,
    env: dict[str, str],
) -> subprocess.CompletedProcess[str]:
    """Run one SQL file through psql, stopping at its first error."""
    return runner([psql_bin, "-v", "ON_ERROR_STOP=1", "-f", str(script_path)], env=env)


def run_psql_checked(
    argv: list[str],
    *,
    env: dict[str, str],
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, text=True, capture_output=True, check=True, env=env)


def require_database_url(parser: argparse.ArgumentParser, env_name: str) -> str:
    """Read the database URL from `env_name`, or exit through `parser.error`."""
    database_url = os.environ.get(env_name)
    if not database_url:
        parser.error(f"{env_name} is not set")
    return database_url


def quote_table_name(table_name: str) -> str:
    parts = table_name.split(".")
    if len(parts) not in {1, 2}:
        raise ValueError("table name must be TABLE or SCHEMA.TABLE")
    return ".".join(quote_ident(part) for part in parts)


def quote_ident(value: str) -> str:
    if not IDENT_RE.fullmatch(value):
        raise ValueError(f"invalid SQL identifier: {value!r}")
    return f'"{value}"'


def psql_copy_path(path: str | Path) -> str:
    return str(path).replace("'", "''")


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"
