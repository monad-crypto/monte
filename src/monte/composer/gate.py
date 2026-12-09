"""Decision procedure for a Composer audit run.

A run is a finding only when all five bars are present and the accounting
shows an outsider gain taken from a vault. An authority rejection or a
rolled-back transaction is gated. A caller gain that leaves every vault
conserved is not a finding. A missing bar is incomplete: a quote, a
fork-only state, or a transaction-local abort is not a finding.

This is the bar stated in the 2026-10-19 audit ledger. It does not build
a route.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Iterable


class Bar(Enum):
    """Evidence the ledger requires before a candidate is reportable."""

    PINNED = "pinned"
    OUTSIDER = "outsider"
    VALUE_MOVED = "value_moved"
    ATOMIC = "atomic"
    ACCOUNTED = "accounted"


class RouteClass(Enum):
    FINDING = "finding"
    GATED = "gated"
    CONSERVED_NEGATIVE = "conserved_negative"
    INCOMPLETE = "incomplete"


_REQUIRED = frozenset(Bar)


@dataclass(frozen=True)
class Accounting:
    """Net token movement in one unit. Negative means that side lost tokens.

    ``persisted`` is false when the transaction rolled back or an authority
    check rejected it before any balance changed.
    """

    caller_delta: int
    vault_deltas: tuple[int, ...] = ()
    persisted: bool = True


def classify(bars: Iterable[Bar], accounting: Accounting | None) -> RouteClass:
    present = frozenset(bars)
    if accounting is not None and not accounting.persisted:
        return RouteClass.GATED
    if accounting is None or not _REQUIRED <= present:
        return RouteClass.INCOMPLETE
    vault_lost = any(delta < 0 for delta in accounting.vault_deltas)
    if accounting.caller_delta > 0 and vault_lost:
        return RouteClass.FINDING
    return RouteClass.CONSERVED_NEGATIVE
