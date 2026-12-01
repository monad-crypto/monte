from __future__ import annotations

from collections.abc import Sequence

from algo_trading.fit_signals.book import (
    BOOK_WALK_MAX_DEPTH_BPS,
    DepthImbalanceFitSignal,
    MidpointFitSignal,
    PriceForNotionalFitSignal,
    PriceForRestingQuantityFitSignal,
    PriceForSizeFitSignal,
)

from ._validation import positive_number_sequence

PFN_NOTIONALS = (100, 1000, 10000, 50000)
PFS_QUANTITIES = (100, 1000, 10000, 50000)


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


DEPTH_IMBALANCE_DEPTHS_BPS = (10, 25, 50)


def get_depth_imbalance_signals(
    instrument: str,
    depths_bps: Sequence[int | float] = DEPTH_IMBALANCE_DEPTHS_BPS,
    unit: str = "quantity",
) -> list[DepthImbalanceFitSignal]:
    """Return depth imbalance fit signals, one per depth in basis points.

    A depth of 0 counts only the best level on each side, the same as
    ``TopOfBookImbalanceFitSignal``. Pick depths of at least a tick or two in
    bps for the instrument, or the wider ones just repeat the narrow ones.
    """
    if isinstance(depths_bps, str) or not depths_bps:
        raise ValueError("depths_bps must be a non-empty sequence")
    for depth in depths_bps:
        if not isinstance(depth, int | float) or isinstance(depth, bool) or depth < 0:
            raise ValueError("depths_bps must contain non-negative numbers")
    if unit not in {"quantity", "notional"}:
        raise ValueError("unit must be 'quantity' or 'notional'")
    return [
        DepthImbalanceFitSignal(instrument=instrument, max_depth_bps=depth, unit=unit)
        for depth in depths_bps
    ]
