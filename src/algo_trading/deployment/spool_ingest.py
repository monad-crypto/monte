"""Independent PostgreSQL ingestion for finalized segment spool events."""
from __future__ import annotations

from pathlib import Path
import shlex
from typing import TYPE_CHECKING

from .cpu_weights import BACKGROUND_CPU_WEIGHT, cpu_weight_line

if TYPE_CHECKING:
    from .services import DeploymentConfig


def generate_spool_ingest(config: DeploymentConfig, output_dir: Path) -> list[Path]:
    script = output_dir / "bin" / "algo-mm-spool-ingest.sh"
    service = output_dir / "systemd" / "algo-mm-spool-ingest.service"
    timer = output_dir / "systemd" / "algo-mm-spool-ingest.timer"
    script.write_text("\n".join([
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        f"cd {shlex.quote(config.repo_path)}",
        f"export PYTHONPATH={shlex.quote(config.repo_path + '/src')}",
        'if [ -z "${MARKET_DATA_SEGMENTS_DATABASE_URL:-}" ]; then',
        '  echo "MARKET_DATA_SEGMENTS_DATABASE_URL is not set; skipping spool ingestion"',
        "  exit 0",
        "fi",
        f"SEGMENT_SPOOL_ROOT={shlex.quote(config.segment_spool_root)}",
        'mkdir -p "$SEGMENT_SPOOL_ROOT"',
        'exec 9>"$SEGMENT_SPOOL_ROOT/.ingest.lock"',
        "flock -n 9 || exit 0",
        f"{shlex.quote(config.python_bin)} scripts/market_data/metadata_db.py ingest-spool \\",
        f"  --market-data-root {shlex.quote(config.market_data_root)} \\",
        '  --spool-root "$SEGMENT_SPOOL_ROOT" \\',
        f"  --data-prefix {shlex.quote(config.data_prefix)} \\",
        "  --table-name market_data_segments",
        "# Recorder diagnostics are advisory: never fail the segment run for them.",
        f"DIAGNOSTIC_SPOOL_ROOT={shlex.quote(config.diagnostic_spool_root)}",
        'mkdir -p "$DIAGNOSTIC_SPOOL_ROOT"',
        f"{shlex.quote(config.python_bin)} scripts/market_data/metadata_db.py ingest-diagnostics \\",
        '  --spool-root "$DIAGNOSTIC_SPOOL_ROOT" \\',
        "  --table-name market_data_diagnostics || echo \"diagnostic ingestion failed; segments already committed\"",
        "",
    ]), encoding="utf-8")
    script.chmod(0o755)
    service.write_text("\n".join([
        "[Unit]",
        "Description=algo-mm segment spool ingestion into PostgreSQL",
        "Wants=network-online.target",
        "After=network-online.target",
        "",
        "[Service]",
        "Type=oneshot",
        f"User={config.user}",
        f"Group={config.group}",
        f"EnvironmentFile={config.env_file}",
        "ExecStart=/opt/algo-mm/bin/algo-mm-spool-ingest.sh",
        "TimeoutStartSec=15min",
        cpu_weight_line(BACKGROUND_CPU_WEIGHT),
        "",
    ]), encoding="utf-8")
    timer.write_text("\n".join([
        "[Unit]",
        "Description=ingest new segment metadata independently of uploads",
        "",
        "[Timer]",
        "OnBootSec=30s",
        "OnUnitInactiveSec=1min",
        "AccuracySec=5s",
        "Unit=algo-mm-spool-ingest.service",
        "",
        "[Install]",
        "WantedBy=timers.target",
        "",
    ]), encoding="utf-8")
    return [script, service, timer]
