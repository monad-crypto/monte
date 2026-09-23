from __future__ import annotations

from collections.abc import Sequence

from algo_trading.fit_signals.book import (
    MidpointFitSignal,
    PriceForNotionalFitSignal,
    PriceForRestingQuantityFitSignal,
    PriceForSizeFitSignal,
)

from ._validation import positive_number_sequence

PFN_NOTIONALS = (100, 1000, 10000, 50000)
PFS_QUANTITIES = (100, 1000, 10000, 50000)
# Book walks ignore levels this far from the best price. Wide enough to leave
# real MON depth at 50k notional alone, which often reaches past 25 bps; stray
# orders on thin books sit far outside it. Pass None to walk the whole book.
BOOK_WALK_MAX_DEPTH_BPS = 100


def get_midpoint_signal(instrument: str) -> list[MidpointFitSignal]:
    """Return the midpoint fit signal for an instrument."""
    return [MidpointFitSignal(instrument)]


def get_pfn_signals(
    instrument: str,
    notionals: Sequence[int | float] = PFN_NOTIONALS,
    max_depth_bps: int | float | None = BOOK_WALK_MAX_DEPTH_BPS,
) -> list[PriceForNotionalFitSignal]:
    """Return PriceForNotional fit signals for the requested notional sizes.

    ``max_depth_bps`` ignores book levels that far from the best price, so stray
    far-away orders on thin books cannot distort the walk. Depth the limit cuts
    off is priced at the limit; a book that ends inside it is priced as without
    a limit. Pass ``None`` to walk the whole book.
    """
    positive_number_sequence("notionals", notionals)
    return [
        PriceForNotionalFitSignal(
            instrument=instrument,
            notional=notional,
            invalid_if_out_of_size=False,
            max_depth_bps=max_depth_bps,
        )
        for notional in notionals
    ]


def get_pfs_signals(
    instrument: str,
    quantities: Sequence[int | float] = PFS_QUANTITIES,
    metric: str = "mean",
    max_depth_bps: int | float | None = BOOK_WALK_MAX_DEPTH_BPS,
) -> list[PriceForSizeFitSignal]:
    """Return PriceForSize fit signals for the requested base quantities.

    ``max_depth_bps`` behaves as in :func:`get_pfn_signals`.
    """
    positive_number_sequence("quantities", quantities)
    return [
        PriceForSizeFitSignal(
            instrument=instrument,
            quantity=quantity,
            metric=metric,
            invalid_if_out_of_size=False,
            max_depth_bps=max_depth_bps,
        )
        for quantity in quantities
    ]


def get_pfrq_signals(
    instrument: str,
    max_depth_bps: int | float,
    max_levels: int = 1,
    metric: str = "mean",
    max_size: int | float | None = None,
) -> list[PriceForRestingQuantityFitSignal]:
    """Return PriceForRestingQuantity fit signals for levels 1 through max_levels."""
    if not isinstance(max_levels, int) or isinstance(max_levels, bool) or max_levels <= 0:
        raise ValueError("max_levels must be a positive integer")
    return [
        PriceForRestingQuantityFitSignal(
            instrument=instrument,
            max_depth_bps=max_depth_bps,
            metric=metric,
            levels=levels,
            max_size=max_size,
        )
        for levels in range(1, max_levels + 1)
    ]
