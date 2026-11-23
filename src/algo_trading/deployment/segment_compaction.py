"""Compressing finalized segments in their own process, off the recorders.

With `segment_compaction.enabled`, recorders write at a fast zstd level and
announce finalized segments to a compaction spool. `algo-mm-segment-compactor`
rewrites each at the archive level, then forwards its event to the segment
spool that ingestion reads, so what is registered and uploaded is the final
file. The compactor runs at the lowest priority on the host: nothing waits on
it but the upload. See `crates/market_data/src/segment_compaction.rs`.
"""
from __future__ import annotations

from dataclasses import dataclass
import shlex
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .cpu_weights import BACKGROUND_CPU_WEIGHT, cpu_weight_line

if TYPE_CHECKING:
    from .services import DeploymentConfig

UNIT_NAME = "algo-mm-segment-compactor.service"
DEFAULT_SPOOL_ROOT = "/data/algo-mm-compaction-spool"
# Settings compaction owns on every recorder, which a recorder must not set.
OWNED_RECORDER_ENV = ("AVRO_ZSTD_LEVEL", "MARKET_DATA_SEGMENT_SPOOL")


@dataclass(frozen=True)
class SegmentCompaction:
    enabled: bool = False
    spool_root: str = DEFAULT_SPOOL_ROOT
    # What recorders write at: cheap enough that closing every segment at
    # once costs little.
    recording_zstd_level: int = 3
    # What the archive keeps. 19 is about 12% smaller still, for about seven
    # times the compactor's CPU: on the busiest window measured, 702 CPU
    # seconds against 99, and 2.2 against 16 times the window's length in
    # headroom with two workers.
    archive_zstd_level: int = 9
    workers: int = 2

    @classmethod
    def from_dict(cls, data: Any) -> "SegmentCompaction":
        if data is None:
            return cls()
        if not isinstance(data, dict):
            raise ValueError("segment_compaction must be an object")
        defaults = cls()
        return cls(
            enabled=bool(data.get("enabled", defaults.enabled)),
            spool_root=str(data.get("spool_root", defaults.spool_root)),
            recording_zstd_level=int(
                data.get("recording_zstd_level", defaults.recording_zstd_level)
            ),
            archive_zstd_level=int(
                data.get("archive_zstd_level", defaults.archive_zstd_level)
            ),
            workers=int(data.get("workers", defaults.workers)),
        )


def errors(config: "DeploymentConfig") -> list[str]:
    compaction = config.segment_compaction
    if not compaction.enabled:
        return []
    found = []
    for name, level in (
        ("recording_zstd_level", compaction.recording_zstd_level),
        ("archive_zstd_level", compaction.archive_zstd_level),
    ):
        if not 1 <= level <= 22:
            found.append(f"segment_compaction.{name} must be 1 to 22")
    if compaction.workers < 1:
        found.append("segment_compaction.workers must be positive")
    if compaction.spool_root == config.segment_spool_root:
        found.append("segment_compaction.spool_root must differ from segment_spool_root")
    if config.avro_codec != "zstandard":
        found.append("segment_compaction needs avro_codec zstandard")
    for service in config.recorders:
        for key in OWNED_RECORDER_ENV:
            if key in (service.extra_env or {}):
                found.append(
                    f"recorder {service.name} sets {key}, which segment_compaction sets "
                    "for every recorder; remove it from extra_env"
                )
    return found


def recorder_env(config: "DeploymentConfig") -> list[str]:
    """A recorder unit's spool, and with compaction its zstd level."""
    compaction = config.segment_compaction
    if not compaction.enabled:
        return [f"Environment=MARKET_DATA_SEGMENT_SPOOL={config.segment_spool_root}"]
    return [
        f"Environment=MARKET_DATA_SEGMENT_SPOOL={compaction.spool_root}",
        f"Environment=AVRO_ZSTD_LEVEL={compaction.recording_zstd_level}",
    ]


def compactor_unit(config: "DeploymentConfig") -> str:
    compaction = config.segment_compaction
    return "\n".join(
        [
            "[Unit]",
            "Description=algo-mm segment compaction to the archive zstd level",
            "",
            "[Service]",
            f"User={config.user}",
            f"Group={config.group}",
            f"WorkingDirectory={config.repo_path}",
            f"EnvironmentFile={config.env_file}",
            f"Environment=MARKET_DATA_ROOT={config.market_data_root}",
            f"Environment=MARKET_DATA_COMPACTION_SPOOL={compaction.spool_root}",
            f"Environment=MARKET_DATA_SEGMENT_SPOOL={config.segment_spool_root}",
            f"Environment=ARCHIVE_ZSTD_LEVEL={compaction.archive_zstd_level}",
            f"Environment=COMPACTION_WORKERS={compaction.workers}",
            f"ExecStart={config.repo_path}/target/release/segment_compactor",
            "Restart=always",
            "RestartSec=5",
            # Only the upload waits on it, so it runs on what is left over.
            "Nice=19",
            cpu_weight_line(BACKGROUND_CPU_WEIGHT),
            "IOSchedulingClass=idle",
            "",
            "[Install]",
            "WantedBy=multi-user.target",
            "",
        ]
    )


def write_compactor_unit(config: "DeploymentConfig", systemd_dir: Path) -> list[Path]:
    if not config.segment_compaction.enabled:
        return []
    path = systemd_dir / UNIT_NAME
    path.write_text(compactor_unit(config), encoding="utf-8")
    return [path]


def install_commands(config: "DeploymentConfig", become: str) -> list[str]:
    """Start the compactor before recorders restart into its spool, so no
    segment waits on a compactor that is not there."""
    if not config.segment_compaction.enabled:
        return []
    spool = shlex.quote(config.segment_compaction.spool_root)
    owner = f"-o {shlex.quote(config.user)} -g {shlex.quote(config.group)}"
    return [
        f"{become}install -d -m 0755 {owner} {spool}",
        f"{become}systemctl enable {UNIT_NAME}",
        f"{become}systemctl restart {UNIT_NAME}",
    ]
