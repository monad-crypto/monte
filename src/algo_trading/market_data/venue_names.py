"""Venue IDs renamed after data was recorded under the old name.

The current name is canonical in code, configs, and output. The old name
stays in everything already persisted: archived segments and their sidecars,
on-disk and object-store paths, catalog manifests, and segment index rows.
Mirrors `RENAMED_VENUES` in `crates/core/src/lib.rs`.
"""
from __future__ import annotations

RENAMED_VENUES: dict[str, str] = {"KURU": "KURU1"}
_PERSISTED_VENUES = {new: old for old, new in RENAMED_VENUES.items()}


def canonical_instrument_id(instrument: str) -> str:
    """`instrument` with a renamed venue prefix rewritten to its current name:
    `KURU.MONUSDC` becomes `KURU1.MONUSDC`."""
    venue, dot, symbol = instrument.partition(".")
    if dot and venue in RENAMED_VENUES:
        return f"{RENAMED_VENUES[venue]}.{symbol}"
    return instrument


def persisted_venue(venue: str) -> str:
    """The venue name persisted data is stored under: `KURU` for `KURU1`."""
    return _PERSISTED_VENUES.get(venue, venue)
