"""The daily hourly market stats job: its config, script, unit, and timer."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import shlex
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .services import DeploymentConfig

DEFAULT_MARKET_STATS_OUTPUT_ROOT = "/data/hourly-market-stats"
DEFAULT_MARKET_STATS_ON_CALENDAR = "*-*-* 01:15:00 UTC"
DEFAULT_MARKET_STATS_DATABASE_URL_ENV = "MARKET_STATS_DATABASE_URL"
DEFAULT_MARKET_STATS_TABLE = "hourly_market_stats"
DEFAULT_MARKET_STATS_CATALOG_ROOT = "/data/algo-mm-stats-catalog"
DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV = "MARKET_DATA_SEGMENTS_DATABASE_URL"
DEFAULT_MARKET_DATA_SEGMENTS_TABLE = "market_data_segments"


@dataclass(frozen=True)
class MarketStatsJob:
    enabled: bool = False
    output_root: str = DEFAULT_MARKET_STATS_OUTPUT_ROOT
    on_calendar: str = DEFAULT_MARKET_STATS_ON_CALENDAR
    instruments: tuple[str, ...] = ()
    sample_interval_ms: int = 60_000
    fetch: bool = False
    refresh_manifest: bool = False
    output_format: str = "csv"
    signal_sampling_binary: str = "target/release/signal_sampling"
    database_upload: bool = False
    database_url_env: str = DEFAULT_MARKET_STATS_DATABASE_URL_ENV
    database_table: str = DEFAULT_MARKET_STATS_TABLE
    psql_bin: str = "psql"
    # Manifests for instrument discovery, including segments not yet uploaded.
    catalog_root: str = DEFAULT_MARKET_STATS_CATALOG_ROOT


def market_stats_job_errors(config: DeploymentConfig) -> list[str]:
    errors: list[str] = []
    if not config.market_stats_job.enabled:
        return errors
    job = config.market_stats_job
    if job.output_format not in {"csv", "json"}:
        errors.append("market_stats_job.output_format must be csv or json")
    if job.database_upload and job.output_format != "csv":
        errors.append("market_stats_job.database_upload requires output_format csv")
    if job.database_upload and not _valid_table_name(job.database_table):
        errors.append("market_stats_job.database_table must be TABLE or SCHEMA.TABLE")
    if job.database_upload and not job.database_url_env:
        errors.append("market_stats_job.database_url_env is required")
    if job.sample_interval_ms <= 0:
        errors.append("market_stats_job.sample_interval_ms must be positive")
    if job.fetch and not config.rclone_remote:
        errors.append("market_stats_job.fetch requires rclone_remote")
    return errors


def write_market_stats_job(
    config: DeploymentConfig, *, bin_dir: Path, systemd_dir: Path
) -> list[Path]:
    """Write the job's script, unit, and timer, when it is enabled."""
    written: list[Path] = []
    if not config.market_stats_job.enabled:
        return written
    stats_script = bin_dir / "algo-mm-hourly-market-stats.sh"
    stats_script.write_text(hourly_market_stats_script(config), encoding="utf-8")
    stats_script.chmod(0o755)
    written.append(stats_script)

    stats_service = systemd_dir / "algo-mm-hourly-market-stats.service"
    stats_service.write_text(hourly_market_stats_unit(config), encoding="utf-8")
    written.append(stats_service)

    stats_timer = systemd_dir / "algo-mm-hourly-market-stats.timer"
    stats_timer.write_text(hourly_market_stats_timer(config), encoding="utf-8")
    written.append(stats_timer)
    return written


def hourly_market_stats_script(config: DeploymentConfig) -> str:
    job = config.market_stats_job
    remote_setup: list[str] = []
    fetch_args: list[str] = []
    if job.fetch:
        if config.rclone_remote:
            remote_setup.append(f"REMOTE={shlex.quote(config.rclone_remote)}")
        else:
            remote_setup.append(
                "REMOTE=${ALGO_MM_RCLONE_REMOTE:?set ALGO_MM_RCLONE_REMOTE}"
            )
        fetch_args.extend(['  --remote "$REMOTE" \\', "  --fetch \\"])
        if job.refresh_manifest:
            fetch_args.append("  --refresh-manifest \\")

    instrument_args = [
        f"  --instrument {shlex.quote(instrument)} \\"
        for instrument in job.instruments
    ]
    optional_args = [
        *fetch_args,
        *instrument_args,
    ]

    # Discovery reads manifests. The shared catalog lists only uploaded
    # segments, so an upload backlog hides instruments whose files are already
    # on this host. Without fetch the job replays local files, so discover from
    # a stats-only catalog that also lists the local segments.
    discovery_lines: list[str] = []
    discovery_root = '"$CATALOG_ROOT"'
    if not job.fetch and not job.instruments:
        segments_env = DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV
        discovery_root = '"$DISCOVERY_ROOT"'
        discovery_lines = [
            'DISCOVERY_ROOT="$CATALOG_ROOT"',
            f'if [ -n "${{{segments_env}:-}}" ]; then',
            f"  {shlex.quote(config.python_bin)} scripts/market_data/metadata_db.py export-manifests \\",
            '    --market-data-root "$MARKET_DATA_ROOT" \\',
            '    --catalog-root "$STATS_CATALOG_ROOT" \\',
            '    --date "$DATE" \\',
            f"    --data-prefix {shlex.quote(config.data_prefix)} \\",
            f"    --table-name {shlex.quote(DEFAULT_MARKET_DATA_SEGMENTS_TABLE)} \\",
            "    --status closed_local \\",
            "    --status upload_pending",
            '  DISCOVERY_ROOT="$STATS_CATALOG_ROOT"',
            "fi",
            "",
        ]

    command_lines = [
        # One instrument's failed replay must not cost every other
        # instrument its day; the rows that computed are still loaded below.
        "set +e",
        f"{shlex.quote(config.python_bin)} scripts/market_data/hourly_market_stats.py \\",
        '  --date "$DATE" \\',
        '  --market-data-root "$MARKET_DATA_ROOT" \\',
        f"  --catalog-root {discovery_root} \\",
        f"  --signal-sampling-binary {shlex.quote(job.signal_sampling_binary)} \\",
        f"  --format {shlex.quote(job.output_format)} \\",
        f"  --sample-interval-ms {job.sample_interval_ms} \\",
        "  --keep-going \\",
        *optional_args,
        '  --output "$OUTPUT_PATH"',
        "STATS_STATUS=$?",
        "set -e",
        'if [ ! -s "$OUTPUT_PATH" ]; then',
        '  exit "$STATS_STATUS"',
        "fi",
    ]
    database_lines: list[str] = []
    if job.database_upload:
        database_lines = [
            "",
            f"{shlex.quote(config.python_bin)} scripts/market_data/hourly_market_stats_db.py upsert \\",
            '  --csv "$OUTPUT_PATH" \\',
            f"  --database-url-env {shlex.quote(job.database_url_env)} \\",
            f"  --table-name {shlex.quote(job.database_table)} \\",
            f"  --psql-bin {shlex.quote(job.psql_bin)}",
        ]
    return "\n".join(
        [
            "#!/usr/bin/env bash",
            "set -euo pipefail",
            f"cd {shlex.quote(config.repo_path)}",
            f"export PYTHONPATH={shlex.quote(config.repo_path + '/src')}",
            f"MARKET_DATA_ROOT={shlex.quote(config.market_data_root)}",
            f"CATALOG_ROOT={shlex.quote(config.catalog_root)}",
            f"STATS_CATALOG_ROOT={shlex.quote(job.catalog_root)}",
            f"OUTPUT_ROOT={shlex.quote(job.output_root)}",
            *remote_setup,
            'DATE="${ALGO_MM_STATS_DATE:-$(date -u -d yesterday +%F)}"',
            'mkdir -p "$OUTPUT_ROOT"',
            'OUTPUT_PATH="$OUTPUT_ROOT/hourly-market-stats-$DATE.'
            + job.output_format
            + '"',
            # A stale file from an earlier run must not be uploaded as today's.
            'rm -f "$OUTPUT_PATH"',
            "",
            *discovery_lines,
            *command_lines,
            *database_lines,
            "",
            'exit "$STATS_STATUS"',
            "",
        ]
    )


def hourly_market_stats_unit(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=algo-mm daily hourly market statistics",
            "Wants=network-online.target",
            "After=network-online.target",
            "",
            "[Service]",
            "Type=oneshot",
            f"User={config.user}",
            f"Group={config.group}",
            f"EnvironmentFile={config.env_file}",
            "ExecStart=/opt/algo-mm/bin/algo-mm-hourly-market-stats.sh",
            "TimeoutStartSec=6h",
            "",
        ]
    )


def hourly_market_stats_timer(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=run algo-mm daily hourly market statistics",
            "",
            "[Timer]",
            f"OnCalendar={config.market_stats_job.on_calendar}",
            "Persistent=true",
            "Unit=algo-mm-hourly-market-stats.service",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )


def market_stats_job_from_dict(data: Any) -> MarketStatsJob:
    if data is None:
        return MarketStatsJob()
    if not isinstance(data, dict):
        raise ValueError("market_stats_job must be a JSON object")
    instruments = data.get("instruments", [])
    if not isinstance(instruments, list):
        raise ValueError("market_stats_job.instruments must be an array")
    return MarketStatsJob(
        enabled=bool(data.get("enabled", False)),
        output_root=str(data.get("output_root", DEFAULT_MARKET_STATS_OUTPUT_ROOT)),
        on_calendar=str(data.get("on_calendar", DEFAULT_MARKET_STATS_ON_CALENDAR)),
        instruments=tuple(str(instrument) for instrument in instruments),
        sample_interval_ms=int(data.get("sample_interval_ms", 60_000)),
        fetch=bool(data.get("fetch", False)),
        refresh_manifest=bool(data.get("refresh_manifest", False)),
        output_format=str(data.get("output_format", "csv")),
        signal_sampling_binary=str(
            data.get("signal_sampling_binary", "target/release/signal_sampling")
        ),
        database_upload=bool(data.get("database_upload", False)),
        database_url_env=str(
            data.get("database_url_env", DEFAULT_MARKET_STATS_DATABASE_URL_ENV)
        ),
        database_table=str(data.get("database_table", DEFAULT_MARKET_STATS_TABLE)),
        psql_bin=str(data.get("psql_bin", "psql")),
        catalog_root=str(data.get("catalog_root", DEFAULT_MARKET_STATS_CATALOG_ROOT)),
    )


def _valid_table_name(table_name: str) -> bool:
    parts = table_name.split(".")
    return len(parts) in {1, 2} and all(_valid_identifier(part) for part in parts)


def _valid_identifier(value: str) -> bool:
    if not value:
        return False
    if not (value[0].isalpha() or value[0] == "_"):
        return False
    return all(character.isalnum() or character == "_" for character in value)
