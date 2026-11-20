from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
from pathlib import PurePosixPath
import shlex
from typing import Any

from . import recorded_instruments
from .recorded_instruments import (
    DEFAULT_RECORDED_INSTRUMENTS_DIR,
    RECORDED_INSTRUMENTS_ENV,
    native_category_errors,
    parse_instruments,
)
from .spool_ingest import generate_spool_ingest

JsonObject = dict[str, Any]
DEFAULT_USER = "algo"
DEFAULT_GROUP = "algo"
DEFAULT_ENV_FILE = "/etc/algo-mm/algo-mm.env"
DEFAULT_MARKET_DATA_ROOT = "/data/market_data"
DEFAULT_CATALOG_ROOT = "/data/algo-mm-catalog"
DEFAULT_SEGMENT_SPOOL_ROOT = "/data/algo-mm-segment-spool"
DEFAULT_DIAGNOSTIC_SPOOL_ROOT = "/data/algo-mm-diagnostic-spool"
DEFAULT_SYNC_INTERVAL = "5min"
DEFAULT_MANIFEST_EXPORT_ON_CALENDAR = "*-*-* 00:45:00 UTC"
DEFAULT_AVRO_CODEC = "zstandard"
DEFAULT_DATA_PREFIX = "market-data/v1"
DEFAULT_CATALOG_PREFIX = "catalog/v1"
DEFAULT_MARKET_STATS_OUTPUT_ROOT = "/data/hourly-market-stats"
DEFAULT_MARKET_STATS_ON_CALENDAR = "*-*-* 01:15:00 UTC"
DEFAULT_MARKET_STATS_DATABASE_URL_ENV = "MARKET_STATS_DATABASE_URL"
DEFAULT_MARKET_STATS_TABLE = "hourly_market_stats"
DEFAULT_MARKET_STATS_CATALOG_ROOT = "/data/algo-mm-stats-catalog"
DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV = "MARKET_DATA_SEGMENTS_DATABASE_URL"
DEFAULT_MARKET_DATA_SEGMENTS_TABLE = "market_data_segments"
DEFAULT_VIEWER_BIND = "127.0.0.1:8787"
DEFAULT_VIEWER_NATS_URL = "nats://127.0.0.1:4222"
DEFAULT_VIEWER_SUBJECTS = ("md.*.*.*",)


@dataclass(frozen=True)
class RecorderService:
    name: str
    binary: str
    extra_env: dict[str, str] | None = None
    # Recorded instruments: instrument IDs, or native-ID objects for a
    # recorder that resolves its own markets. Never empty once parsed.
    instruments: tuple[Any, ...] = ()

    @property
    def unit_name(self) -> str:
        return f"algo-mm-recorder-{self.name}.service"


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


VIEWER_MEMORY_MAX = "2G"


@dataclass(frozen=True)
class ViewerService:
    """The browser viewer. Reads NATS and serves HTTP; it never trades, so it
    is safe to restart on its own."""

    enabled: bool = False
    bind: str = DEFAULT_VIEWER_BIND
    nats_url: str = DEFAULT_VIEWER_NATS_URL
    subjects: tuple[str, ...] = DEFAULT_VIEWER_SUBJECTS
    # Empty leaves `LIVE_VIEWER_STRATEGY_SUBJECTS` unset, so the binary's
    # own defaults apply. Pinning the list here means a subject added in a later
    # release is silently not subscribed.
    strategy_subjects: tuple[str, ...] = ()
    book_depth: int | None = None
    allowed_origins: tuple[str, ...] = ()

    @property
    def unit_name(self) -> str:
        return "algo-mm-live-viewer.service"


@dataclass(frozen=True)
class DeploymentConfig:
    repo_path: str
    user: str = DEFAULT_USER
    group: str = DEFAULT_GROUP
    env_file: str = DEFAULT_ENV_FILE
    market_data_root: str = DEFAULT_MARKET_DATA_ROOT
    catalog_root: str = DEFAULT_CATALOG_ROOT
    segment_spool_root: str = DEFAULT_SEGMENT_SPOOL_ROOT
    diagnostic_spool_root: str = DEFAULT_DIAGNOSTIC_SPOOL_ROOT
    recorded_instruments_dir: str = DEFAULT_RECORDED_INSTRUMENTS_DIR
    avro_codec: str = DEFAULT_AVRO_CODEC
    rclone_remote: str | None = None
    rclone_config_path: str | None = None
    data_prefix: str = DEFAULT_DATA_PREFIX
    catalog_prefix: str = DEFAULT_CATALOG_PREFIX
    sync_interval: str = DEFAULT_SYNC_INTERVAL
    manifest_export_on_calendar: str = DEFAULT_MANIFEST_EXPORT_ON_CALENDAR
    python_bin: str = "python3"
    rclone_bin: str = "rclone"
    recorders: tuple[RecorderService, ...] = ()
    market_stats_job: MarketStatsJob = MarketStatsJob()
    viewer_service: ViewerService = ViewerService()

    @classmethod
    def from_file(cls, path: str | Path) -> "DeploymentConfig":
        with Path(path).open(encoding="utf-8") as handle:
            return cls.from_dict(json.load(handle))

    @classmethod
    def from_dict(cls, data: JsonObject) -> "DeploymentConfig":
        if not isinstance(data, dict):
            raise ValueError("deployment config must be a JSON object")
        repo_path = data.get("repo_path")
        if not isinstance(repo_path, str) or not repo_path:
            raise ValueError("repo_path is required")
        if "capture_services" in data:
            raise ValueError("capture_services was renamed to recorders")
        return cls(
            repo_path=repo_path,
            user=str(data.get("user", DEFAULT_USER)),
            group=str(data.get("group", DEFAULT_GROUP)),
            env_file=str(data.get("env_file", DEFAULT_ENV_FILE)),
            market_data_root=str(data.get("market_data_root", DEFAULT_MARKET_DATA_ROOT)),
            catalog_root=str(data.get("catalog_root", DEFAULT_CATALOG_ROOT)),
            diagnostic_spool_root=str(
                data.get("diagnostic_spool_root", DEFAULT_DIAGNOSTIC_SPOOL_ROOT)
            ),
            segment_spool_root=str(
                data.get("segment_spool_root", DEFAULT_SEGMENT_SPOOL_ROOT)
            ),
            recorded_instruments_dir=str(
                data.get("recorded_instruments_dir", DEFAULT_RECORDED_INSTRUMENTS_DIR)
            ),
            avro_codec=str(data.get("avro_codec", DEFAULT_AVRO_CODEC)),
            rclone_remote=_optional_str(data.get("rclone_remote")),
            rclone_config_path=_optional_str(data.get("rclone_config_path")),
            data_prefix=str(data.get("data_prefix", DEFAULT_DATA_PREFIX)),
            catalog_prefix=str(data.get("catalog_prefix", DEFAULT_CATALOG_PREFIX)),
            sync_interval=str(data.get("sync_interval", DEFAULT_SYNC_INTERVAL)),
            manifest_export_on_calendar=str(
                data.get(
                    "manifest_export_on_calendar",
                    DEFAULT_MANIFEST_EXPORT_ON_CALENDAR,
                )
            ),
            python_bin=str(data.get("python_bin", "python3")),
            rclone_bin=str(data.get("rclone_bin", "rclone")),
            recorders=tuple(
                _recorder_service_from_dict(item)
                for item in data.get("recorders", [])
            ),
            market_stats_job=_market_stats_job_from_dict(data.get("market_stats_job")),
            viewer_service=_viewer_service_from_dict(data.get("viewer_service")),
        )


def generate_deployment(config: DeploymentConfig, output_dir: str | Path) -> list[Path]:
    output_dir = Path(output_dir)
    systemd_dir = output_dir / "systemd"
    bin_dir = output_dir / "bin"
    env_dir = output_dir / "etc"
    systemd_dir.mkdir(parents=True, exist_ok=True)
    bin_dir.mkdir(parents=True, exist_ok=True)
    env_dir.mkdir(parents=True, exist_ok=True)

    written: list[Path] = []
    for service in config.recorders:
        path = systemd_dir / service.unit_name
        path.write_text(recorder_unit(config, service), encoding="utf-8")
        written.append(path)
        instruments_dir = output_dir / recorded_instruments.BUNDLE_DIR
        instruments_dir.mkdir(parents=True, exist_ok=True)
        instruments_path = instruments_dir / recorded_instruments.file_name(service.name)
        instruments_path.write_text(
            recorded_instruments.file_contents(service.instruments), encoding="utf-8"
        )
        written.append(instruments_path)

    written.extend(generate_spool_ingest(config, output_dir))

    upload_script = bin_dir / "algo-mm-catalog-upload.sh"
    upload_script.write_text(catalog_upload_script(config), encoding="utf-8")
    upload_script.chmod(0o755)
    written.append(upload_script)

    service_path = systemd_dir / "algo-mm-catalog-upload.service"
    service_path.write_text(catalog_upload_unit(config), encoding="utf-8")
    written.append(service_path)

    timer_path = systemd_dir / "algo-mm-catalog-upload.timer"
    timer_path.write_text(catalog_upload_timer(config), encoding="utf-8")
    written.append(timer_path)

    manifest_script = bin_dir / "algo-mm-manifest-export.sh"
    manifest_script.write_text(manifest_export_script(config), encoding="utf-8")
    manifest_script.chmod(0o755)
    written.append(manifest_script)

    manifest_service = systemd_dir / "algo-mm-manifest-export.service"
    manifest_service.write_text(manifest_export_unit(config), encoding="utf-8")
    written.append(manifest_service)

    manifest_timer = systemd_dir / "algo-mm-manifest-export.timer"
    manifest_timer.write_text(manifest_export_timer(config), encoding="utf-8")
    written.append(manifest_timer)

    if config.market_stats_job.enabled:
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

    if config.viewer_service.enabled:
        viewer_path = systemd_dir / config.viewer_service.unit_name
        viewer_path.write_text(viewer_unit(config), encoding="utf-8")
        written.append(viewer_path)

    env_path = env_dir / "algo-mm.env.example"
    env_path.write_text(env_example(config), encoding="utf-8")
    written.append(env_path)

    readme_path = output_dir / "README.md"
    readme_path.write_text(bundle_readme(config), encoding="utf-8")
    written.append(readme_path)

    return written


def validate_deployment(
    config: DeploymentConfig,
    *,
    repo_root: str | Path,
) -> list[str]:
    repo_root = Path(repo_root)
    errors: list[str] = []

    if config.rclone_remote is not None and ":" not in config.rclone_remote:
        errors.append("rclone_remote should have shape REMOTE:BUCKET_OR_PATH")
    if not PurePosixPath(config.recorded_instruments_dir).is_absolute():
        errors.append("recorded_instruments_dir must be absolute")
    if config.rclone_config_path is not None and not Path(config.rclone_config_path).is_absolute():
        errors.append("rclone_config_path must be absolute when set")
    if config.market_stats_job.enabled:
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

    if config.viewer_service.enabled:
        viewer = config.viewer_service
        if not viewer.subjects:
            errors.append("viewer_service.subjects must list at least one subject")
        if ":" not in viewer.bind:
            errors.append("viewer_service.bind should have shape HOST:PORT")
        # Setting this replaces the binary's defaults outright, so a list that
        # omits the log subject silently disables the per-strategy log.
        if viewer.strategy_subjects and not any(
            subject.endswith(".log") for subject in viewer.strategy_subjects
        ):
            errors.append(
                "viewer_service.strategy_subjects overrides the defaults and must "
                "include a strategy log subject such as strategy.*.log"
            )
        if viewer.book_depth is not None and viewer.book_depth <= 0:
            errors.append("viewer_service.book_depth must be positive")

    seen_units: set[str] = set()
    seen_categories: dict[tuple[str, str], str] = {}
    for service in config.recorders:
        if service.unit_name in seen_units:
            errors.append(f"duplicate recorder unit {service.unit_name}")
        seen_units.add(service.unit_name)

        category_env = CATEGORY_RECORDERS.get(service.binary)
        if category_env is not None:
            category = (service.extra_env or {})[category_env]
            other = seen_categories.setdefault((service.binary, category), service.name)
            if other != service.name:
                errors.append(
                    f"{service.name} and {other} both record {service.binary} {category}"
                )
            errors.extend(
                native_category_errors(
                    service.name, service.binary, service.instruments, category
                )
            )

        bin_paths = [
            repo_root
            / "crates"
            / crate
            / "src"
            / "bin"
            / f"{service.binary}.rs"
            for crate in ("market_data_recorder", "market_data_backfill")
        ]
        if not any(path.exists() for path in bin_paths):
            errors.append(
                f"missing Rust writer binary source for {service.binary}: {bin_paths[0]}"
            )

    return errors


def recorder_unit(config: DeploymentConfig, service: RecorderService) -> str:
    lines = [
        "[Unit]",
        f"Description=algo-mm market data recording ({service.name})",
        "Wants=network-online.target",
        "After=network-online.target",
        "",
        "[Service]",
        f"User={config.user}",
        f"Group={config.group}",
        f"WorkingDirectory={config.repo_path}",
        f"EnvironmentFile={config.env_file}",
        f"Environment=MARKET_DATA_ROOT={config.market_data_root}",
        f"Environment=MARKET_DATA_SEGMENT_SPOOL={config.segment_spool_root}",
        f"Environment=MARKET_DATA_DIAGNOSTIC_SPOOL={config.diagnostic_spool_root}",
        f"Environment=AVRO_CODEC={config.avro_codec}",
    ]
    lines.append(
        f"Environment={RECORDED_INSTRUMENTS_ENV}="
        + recorded_instruments.env_value(config.recorded_instruments_dir, service.name)
    )
    for key, value in sorted((service.extra_env or {}).items()):
        lines.append(f"Environment={key}={value}")
    lines.extend(
        [
            f"ExecStart={config.repo_path}/target/release/{service.binary}",
            "Restart=always",
            "RestartSec=5",
            "KillSignal=SIGINT",
            "TimeoutStopSec=60",
            "LimitNOFILE=1048576",
            "",
            "[Install]",
            "WantedBy=multi-user.target",
            "",
        ]
    )
    return "\n".join(lines)


def viewer_unit(config: DeploymentConfig) -> str:
    viewer = config.viewer_service
    lines = [
        "[Unit]",
        "Description=algo-mm realtime LiveViewer",
        "Wants=network-online.target nats-server.service",
        "After=network-online.target nats-server.service",
        "",
        "[Service]",
        f"User={config.user}",
        f"Group={config.group}",
        f"WorkingDirectory={config.repo_path}",
        f"EnvironmentFile={config.env_file}",
        f"Environment=NATS_URL={viewer.nats_url}",
        f"Environment=LIVE_VIEWER_BIND={viewer.bind}",
        f"Environment=LIVE_VIEWER_SUBJECTS={','.join(viewer.subjects)}",
    ]
    if viewer.strategy_subjects:
        lines.append(
            "Environment=LIVE_VIEWER_STRATEGY_SUBJECTS="
            f"{','.join(viewer.strategy_subjects)}"
        )
    if viewer.book_depth is not None:
        lines.append(f"Environment=LIVE_VIEWER_BOOK_DEPTH={viewer.book_depth}")
    if viewer.allowed_origins:
        lines.append(
            "Environment=LIVE_VIEWER_ALLOWED_ORIGINS="
            f"{','.join(viewer.allowed_origins)}"
        )
    lines.extend(
        [
            f"ExecStart={config.repo_path}/target/release/live_viewer",
            "Restart=always",
            "RestartSec=5",
            "KillSignal=SIGINT",
            "TimeoutStopSec=30",
            "LimitNOFILE=1048576",
            # The viewer shares a host with the recorders. Past this it is
            # restarted on its own rather than pushing the host into a global
            # OOM that could kill a recorder.
            f"MemoryMax={VIEWER_MEMORY_MAX}",
            "",
            "[Install]",
            "WantedBy=multi-user.target",
            "",
        ]
    )
    return "\n".join(lines)


def catalog_upload_script(config: DeploymentConfig) -> str:
    if not config.rclone_remote:
        remote_note = "REMOTE=${ALGO_MM_RCLONE_REMOTE:?set ALGO_MM_RCLONE_REMOTE}"
    else:
        remote_note = f"REMOTE={shlex.quote(config.rclone_remote)}"
    return "\n".join(
        [
            "#!/usr/bin/env bash",
            "set -euo pipefail",
            f"cd {shlex.quote(config.repo_path)}",
            f"export PYTHONPATH={shlex.quote(config.repo_path + '/src')}",
            f"MARKET_DATA_ROOT={shlex.quote(config.market_data_root)}",
            f"CATALOG_ROOT={shlex.quote(config.catalog_root)}",
            remote_note,
            "",
            f'if [ -n "${{{DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV}:-}}" ]; then',
            f"  {shlex.quote(config.python_bin)} scripts/market_data/sync.py upload-db \\",
            '    --remote "$REMOTE" \\',
            f"    --data-prefix {shlex.quote(config.data_prefix)} \\",
            f"    --catalog-prefix {shlex.quote(config.catalog_prefix)} \\",
            f"    --table-name {shlex.quote(DEFAULT_MARKET_DATA_SEGMENTS_TABLE)} \\",
            f"    --rclone-bin {shlex.quote(config.rclone_bin)} \\",
            "    --execute",
            "else",
            f"  {shlex.quote(config.python_bin)} scripts/market_data/catalog.py build \\",
            '    --market-data-root "$MARKET_DATA_ROOT" \\',
            '    --catalog-root "$CATALOG_ROOT" \\',
            "    --closed-only",
            "",
            f"  {shlex.quote(config.python_bin)} scripts/market_data/sync.py upload \\",
            '    --market-data-root "$MARKET_DATA_ROOT" \\',
            '    --catalog-root "$CATALOG_ROOT" \\',
            '    --remote "$REMOTE" \\',
            f"    --data-prefix {shlex.quote(config.data_prefix)} \\",
            f"    --catalog-prefix {shlex.quote(config.catalog_prefix)} \\",
            f"    --rclone-bin {shlex.quote(config.rclone_bin)} \\",
            "    --manifest-first \\",
            "    --execute",
            "fi",
            "",
        ]
    )


def catalog_upload_unit(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=algo-mm market data catalog and object-storage upload",
            "Wants=network-online.target",
            "After=network-online.target",
            "",
            "[Service]",
            "Type=oneshot",
            f"User={config.user}",
            f"Group={config.group}",
            f"EnvironmentFile={config.env_file}",
            f"ExecStart=/opt/algo-mm/bin/algo-mm-catalog-upload.sh",
            "TimeoutStartSec=6h",
            "",
        ]
    )


def manifest_export_script(config: DeploymentConfig) -> str:
    if not config.rclone_remote:
        remote_note = "REMOTE=${ALGO_MM_RCLONE_REMOTE:?set ALGO_MM_RCLONE_REMOTE}"
    else:
        remote_note = f"REMOTE={shlex.quote(config.rclone_remote)}"
    return "\n".join(
        [
            "#!/usr/bin/env bash",
            "set -euo pipefail",
            f"cd {shlex.quote(config.repo_path)}",
            f"export PYTHONPATH={shlex.quote(config.repo_path + '/src')}",
            f"MARKET_DATA_ROOT={shlex.quote(config.market_data_root)}",
            f"CATALOG_ROOT={shlex.quote(config.catalog_root)}",
            remote_note,
            'DATE="${ALGO_MM_MANIFEST_DATE:-$(date -u -d yesterday +%F)}"',
            "",
            f'if [ -z "${{{DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV}:-}}" ]; then',
            f"  echo {shlex.quote(DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV + ' is not set; skipping manifest export')}",
            "  exit 0",
            "fi",
            "",
            f"{shlex.quote(config.python_bin)} scripts/market_data/metadata_db.py export-manifests \\",
            '  --market-data-root "$MARKET_DATA_ROOT" \\',
            '  --catalog-root "$CATALOG_ROOT" \\',
            '  --date "$DATE" \\',
            f"  --data-prefix {shlex.quote(config.data_prefix)} \\",
            f"  --table-name {shlex.quote(DEFAULT_MARKET_DATA_SEGMENTS_TABLE)}",
            "",
            f"{shlex.quote(config.python_bin)} scripts/market_data/sync.py upload-manifests \\",
            '  --catalog-root "$CATALOG_ROOT" \\',
            '  --remote "$REMOTE" \\',
            f"  --data-prefix {shlex.quote(config.data_prefix)} \\",
            f"  --catalog-prefix {shlex.quote(config.catalog_prefix)} \\",
            f"  --rclone-bin {shlex.quote(config.rclone_bin)} \\",
            "  --execute",
            "",
        ]
    )


def manifest_export_unit(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=algo-mm daily market data manifest export",
            "Wants=network-online.target",
            "After=network-online.target",
            "",
            "[Service]",
            "Type=oneshot",
            f"User={config.user}",
            f"Group={config.group}",
            f"EnvironmentFile={config.env_file}",
            "ExecStart=/opt/algo-mm/bin/algo-mm-manifest-export.sh",
            "TimeoutStartSec=6h",
            "",
        ]
    )


def manifest_export_timer(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=run algo-mm daily manifest export",
            "",
            "[Timer]",
            f"OnCalendar={config.manifest_export_on_calendar}",
            "Persistent=true",
            "Unit=algo-mm-manifest-export.service",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )


def catalog_upload_timer(config: DeploymentConfig) -> str:
    return "\n".join(
        [
            "[Unit]",
            "Description=run algo-mm catalog upload periodically",
            "",
            "[Timer]",
            "OnBootSec=2min",
            f"OnUnitActiveSec={config.sync_interval}",
            "Unit=algo-mm-catalog-upload.service",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )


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


def env_example(config: DeploymentConfig) -> str:
    lines = [
        f"MARKET_DATA_ROOT={config.market_data_root}",
        f"AVRO_CODEC={config.avro_codec}",
        "MARKET_DATA_NATS_URL=nats://127.0.0.1:4222",
        f"ALGO_MM_CATALOG_ROOT={config.catalog_root}",
        f"ALGO_MM_RCLONE_REMOTE={config.rclone_remote or 'hetzner:your-bucket-name'}",
        f"MARKET_DATA_SEGMENT_SPOOL={config.segment_spool_root}",
        f"MARKET_DATA_DIAGNOSTIC_SPOOL={config.diagnostic_spool_root}",
        "# Postgres/Neon URL used to publish market-data segment metadata.",
        f"# {DEFAULT_MARKET_DATA_SEGMENTS_DATABASE_URL_ENV}=postgresql://user:password@host/db?sslmode=require",
        "# Postgres/Neon URL used when market_stats_job.database_upload is true.",
        f"# {DEFAULT_MARKET_STATS_DATABASE_URL_ENV}=postgresql://user:password@host/db?sslmode=require",
        "# Optional: set to YYYY-MM-DD when rerunning the daily hourly stats job.",
        "# ALGO_MM_STATS_DATE=2026-06-21",
        "# Optional: set to YYYY-MM-DD when rerunning the daily manifest export job.",
        "# ALGO_MM_MANIFEST_DATE=2026-06-21",
        "# Databento live client key. Required only for Databento recorders.",
        "# DATABENTO_API_KEY=replace-me",
    ]
    if config.rclone_config_path:
        lines.append(f"RCLONE_CONFIG={config.rclone_config_path}")
    for service in config.recorders:
        for key, value in sorted((service.extra_env or {}).items()):
            # The category a recorder records differs per unit, and this file
            # is shared by all of them: systemd lets EnvironmentFile= override
            # Environment=, so a second unit's line here would decide the
            # category for both. The unit carries it instead.
            if key in CATEGORY_RECORDER_ENV:
                continue
            lines.append(f"{key}={value}")
    return "\n".join(lines) + "\n"


def bundle_readme(config: DeploymentConfig) -> str:
    unit_names = "\n".join(f"- `{service.unit_name}`" for service in config.recorders)
    stats_timer = (
        "\nEnable `algo-mm-hourly-market-stats.timer` to compute yesterday's "
        f"hourly statistics daily into `{config.market_stats_job.output_root}`.\n"
        if config.market_stats_job.enabled
        else ""
    )
    viewer_note = (
        f"\nEnable `{config.viewer_service.unit_name}` to serve the browser viewer "
        f"on `{config.viewer_service.bind}`. It only reads NATS and serves HTTP, so "
        "it can be restarted without affecting recording or trading.\n"
        if config.viewer_service.enabled
        else ""
    )
    return f"""# algo-mm Deployment Bundle

Generated files for installing algo-mm recorders on a host.

## Install Sketch

```sh
sudo mkdir -p /opt/algo-mm/bin /etc/algo-mm
sudo cp bin/algo-mm-spool-ingest.sh bin/algo-mm-catalog-upload.sh bin/algo-mm-manifest-export.sh /opt/algo-mm/bin/
sudo cp etc/algo-mm.env.example {config.env_file}
sudo cp systemd/*.service systemd/*.timer /etc/systemd/system/
sudo install -d {config.recorded_instruments_dir}
sudo cp etc/recorded-instruments/*.json {config.recorded_instruments_dir}/  # if any unit lists its instruments
sudo systemctl daemon-reload
sudo systemctl enable --now algo-mm-spool-ingest.timer
sudo systemctl enable --now algo-mm-catalog-upload.timer
sudo systemctl enable --now algo-mm-manifest-export.timer
```

Enable recorder units after reviewing `{config.env_file}` and building release binaries in
`{config.repo_path}/target/release`.
{stats_timer}{viewer_note}

## Recorder Units

{unit_names if unit_names else "- none configured"}
"""


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    if args.command == "generate":
        config = DeploymentConfig.from_file(args.config)
        written = generate_deployment(config, args.output_dir)
        print(json.dumps({"written": [str(path) for path in written]}, indent=2))
        return 0
    if args.command == "validate":
        config = DeploymentConfig.from_file(args.config)
        errors = validate_deployment(config, repo_root=args.repo_root)
        print(json.dumps({"ok": not errors, "errors": errors}, indent=2))
        return 0 if not errors else 1
    parser.error("a command is required")
    return 2


_RENAMED_RECORDER_BINARIES = {
    "kuru_historical_market_data_writer": "kuru_recorder",
    "perpl_backfill": "perpl_recorder",
    "drake_backfill": "drake_recorder",
}


# Recorders that record spot and perp markets over separate connections, and
# the variable that picks the one category a process records. Each category
# runs as its own unit: in one process, a connection that ended in one
# category left the other keeping the process alive, so systemd never
# restarted it and the first category went unrecorded for days.
CATEGORY_RECORDERS = {
    "binance_recorder": "BINANCE_CATEGORY",
    "bybit_recorder": "BYBIT_CATEGORY",
    "okx_recorder": "OKX_CATEGORY",
}

CATEGORY_RECORDER_ENV = frozenset(CATEGORY_RECORDERS.values())


def _recorder_service_from_dict(data: JsonObject) -> RecorderService:
    if not isinstance(data, dict):
        raise ValueError("recorders entries must be JSON objects")
    name = data.get("name")
    binary = data.get("binary")
    if not isinstance(name, str) or not name:
        raise ValueError("recorder name is required")
    if not isinstance(binary, str) or not binary:
        raise ValueError("recorder binary is required")
    renamed = _RENAMED_RECORDER_BINARIES.get(binary)
    if renamed is None and binary.endswith("_market_data_writer"):
        renamed = binary.removesuffix("_market_data_writer") + "_recorder"
    if renamed is not None:
        # A stale build of the old name can still sit in target/release, so
        # running it would not fail; it would run old code.
        raise ValueError(f"recorder {name}: binary {binary} was renamed to {renamed}")
    extra_env = data.get("extra_env")
    if extra_env is not None and not isinstance(extra_env, dict):
        raise ValueError("recorder extra_env must be an object")
    category_env = CATEGORY_RECORDERS.get(binary)
    if category_env is not None and (extra_env or {}).get(category_env) not in ("spot", "perp"):
        raise ValueError(
            f"recorder {name}: {binary} records one category per unit; "
            f"set extra_env.{category_env} to spot or perp"
        )
    stale = [key for key in ("config_env", "config_path") if key in data]
    if stale:
        raise ValueError(
            f"recorder {name}: remove {' and '.join(stale)}; no recorder reads a market "
            "config, each lists its markets under instruments"
        )
    if RECORDED_INSTRUMENTS_ENV in (extra_env or {}):
        raise ValueError(
            f"recorder {name}: set the recorded instruments with instruments, "
            f"not extra_env.{RECORDED_INSTRUMENTS_ENV}"
        )
    return RecorderService(
        name=name,
        binary=binary,
        extra_env={str(key): str(value) for key, value in (extra_env or {}).items()},
        instruments=parse_instruments(name, binary, data.get("instruments")),
    )


def _market_stats_job_from_dict(data: Any) -> MarketStatsJob:
    if data is None:
        return MarketStatsJob()
    if not isinstance(data, dict):
        raise ValueError("market_stats_job must be a JSON object")
    instruments = data.get("instruments", [])
    if not isinstance(instruments, list):
        raise ValueError("market_stats_job.instruments must be an array")
    if "signal_dump_binary" in data:
        raise ValueError("market_stats_job.signal_dump_binary was renamed to signal_sampling_binary")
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


def _viewer_service_from_dict(data: Any) -> ViewerService:
    if data is None:
        return ViewerService()
    if not isinstance(data, dict):
        raise ValueError("viewer_service must be a JSON object")
    book_depth = data.get("book_depth")
    return ViewerService(
        enabled=bool(data.get("enabled", False)),
        bind=str(data.get("bind", DEFAULT_VIEWER_BIND)),
        nats_url=str(data.get("nats_url", DEFAULT_VIEWER_NATS_URL)),
        subjects=_string_tuple(
            data.get("subjects"), "viewer_service.subjects", DEFAULT_VIEWER_SUBJECTS
        ),
        strategy_subjects=_string_tuple(
            data.get("strategy_subjects"), "viewer_service.strategy_subjects", ()
        ),
        book_depth=None if book_depth is None else int(book_depth),
        allowed_origins=_string_tuple(
            data.get("allowed_origins"), "viewer_service.allowed_origins", ()
        ),
    )


def _string_tuple(value: Any, field: str, default: tuple[str, ...]) -> tuple[str, ...]:
    if value is None:
        return default
    if not isinstance(value, list):
        raise ValueError(f"{field} must be an array")
    return tuple(str(item) for item in value)


def _valid_table_name(table_name: str) -> bool:
    parts = table_name.split(".")
    return len(parts) in {1, 2} and all(_valid_identifier(part) for part in parts)


def _valid_identifier(value: str) -> bool:
    if not value:
        return False
    if not (value[0].isalpha() or value[0] == "_"):
        return False
    return all(character.isalnum() or character == "_" for character in value)


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="deployment-services",
        description="Generate and validate systemd service scaffolding for algo-mm deployments.",
    )
    subparsers = parser.add_subparsers(dest="command")

    generate = subparsers.add_parser(
        "generate",
        help="generate a deployment service bundle",
    )
    generate.add_argument("--config", required=True, help="deployment config JSON")
    generate.add_argument("--output-dir", required=True, help="directory to write bundle")

    validate = subparsers.add_parser(
        "validate",
        help="validate a deployment service config against a repo checkout",
    )
    validate.add_argument("--config", required=True, help="deployment config JSON")
    validate.add_argument("--repo-root", default=".", help="local repo root")
    return parser


if __name__ == "__main__":
    raise SystemExit(main())
