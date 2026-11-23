"""How the trading host shares its CPUs when they run short.

Strategies and recorders share a host. When something else wants every core
at once (a release build, segment compaction, or compression when every
segment closes together), whatever waits for a core delays the market data a
strategy acts on. A cgroup's `CPUWeight` only matters then: a busier sibling
gets more of a contended CPU, and an idle one costs nothing.

Two tiers: the market-data path first, everything else after.

- **Recorders, NATS, and strategies: 1000.** Data reaches a strategy from a
  recorder through NATS, so each is as urgent as the next; a strategy ahead of
  the recorder it reads would only wait for its data sooner. Recorders'
  compression stays out of the way without a lower weight: their writer
  threads run at nice 10 below their publishing, and with segment compaction
  on they write at a fast level and leave the archive level to the compactor.
- **Background jobs, the compactor, and the viewer: 20.** Nothing waits on
  them in real time.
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
RECORDER_CPU_WEIGHT = 1000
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
