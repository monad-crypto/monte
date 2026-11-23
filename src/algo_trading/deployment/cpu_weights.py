"""How the trading host shares its CPUs when they run short.

Strategies and recorders share a host. When something else wants every core
at once (recorders closing their 15-minute segments together, or a release
build), a strategy waiting for a core sees its market data late. A cgroup's
`CPUWeight` only matters then: a busier sibling gets more of a contended CPU,
and an idle one costs nothing.

- **Strategies and NATS: 1000.** Market data reaches a strategy through NATS,
  and both use little CPU, so a high weight takes almost nothing from the
  recorders.
- **Recorders: 100, systemd's default.** They publish the live stream too, so
  starving them would delay what strategies read.
- **Background jobs and the viewer: 20.** Nothing waits on them in real time.
- **`user.slice`: 20.** Weights compare siblings only. A build run from an SSH
  session is in `user.slice`, beside `system.slice`, so without this it gets
  half the host whatever the units under `system.slice` are weighted.

Strategy units are written by hand, so theirs comes from a drop-in for every
unit named `algo-mm-strategy-*` (systemd 246 or later).
"""
from __future__ import annotations

from pathlib import Path

STRATEGY_CPU_WEIGHT = 1000
NATS_CPU_WEIGHT = 1000
RECORDER_CPU_WEIGHT = 100
BACKGROUND_CPU_WEIGHT = 20
USER_SLICE_CPU_WEIGHT = 20

DROPIN_FILE_NAME = "cpu-weight.conf"

# Drop-in directory under /etc/systemd/system, its section, and its weight.
DROPINS: tuple[tuple[str, str, int], ...] = (
    ("algo-mm-strategy-.service.d", "Service", STRATEGY_CPU_WEIGHT),
    ("nats-server.service.d", "Service", NATS_CPU_WEIGHT),
    ("user.slice.d", "Slice", USER_SLICE_CPU_WEIGHT),
)


def cpu_weight_line(weight: int) -> str:
    return f"CPUWeight={weight}"


def dropin_contents(section: str, weight: int) -> str:
    return f"[{section}]\n{cpu_weight_line(weight)}\n"


def write_cpu_weight_dropins(systemd_dir: Path) -> list[Path]:
    """Write each drop-in under `systemd_dir`, as it goes under
    /etc/systemd/system."""
    written: list[Path] = []
    for directory, section, weight in DROPINS:
        path = systemd_dir / directory / DROPIN_FILE_NAME
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dropin_contents(section, weight), encoding="utf-8")
        written.append(path)
    return written
