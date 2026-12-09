"""Run the published Composer scoreboard through the economic gate.

The harness checks recorded classes and recomputes the README figures.
It returns the controllers that come out as findings. The 2026-10-19
ledger is clean when the tuple is empty.
"""

from __future__ import annotations

from monte.composer.gate import RouteClass
from monte.composer.scoreboard import AUDITS, README_CASES, case_class


def findings() -> tuple[str, ...]:
    """Controllers whose recorded or recomputed class is a finding."""

    names: list[str] = []
    for row in AUDITS:
        if row.recorded is RouteClass.FINDING:
            names.append(row.controller)
    for case in README_CASES:
        if case_class(case) is RouteClass.FINDING or case_class(case) is not case.expected:
            names.append(case.controller)
    return tuple(names)
