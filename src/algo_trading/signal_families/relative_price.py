from __future__ import annotations

from collections.abc import Sequence

from algo_trading.fit_signals.book import BOOK_WALK_MAX_DEPTH_BPS
from algo_trading.fit_signals.relative_price import (
    AutoRatioRelativePriceFitSignal,
    StaticRatioRelativePriceFitSignal,
)

from ._validation import (
    positive_number_sequence,
    validate_number,
    validate_positive_number,
)


def get_relative_price_signals_static_ratio(
    instrument: str,
    ref_instrument: str,
    traded_size: Sequence[int | float],
    ref_size: Sequence[int | float],
    ema_length: Sequence[int | float],
    ratio: int | float = 1,
    clock_interval_seconds: int | float = 0.5,
    max_depth_bps: int | float | None = BOOK_WALK_MAX_DEPTH_BPS,
) -> list[StaticRatioRelativePriceFitSignal]:
    """Return relative-price fit signals adjusted by a static reference ratio.

    ``max_depth_bps`` limits both book walks, as in
    :func:`algo_trading.signal_families.book.get_pfn_signals`.
    """
    traded_sizes = positive_number_sequence("traded_size", traded_size)
    ref_sizes = positive_number_sequence("ref_size", ref_size)
    ema_lengths = positive_number_sequence("ema_length", ema_length)
    validate_number("ratio", ratio)
    validate_positive_number("clock_interval_seconds", clock_interval_seconds)

    return [
        StaticRatioRelativePriceFitSignal(
            instrument=instrument,
            ref_instrument=ref_instrument,
            traded_size=traded_size_value,
            ref_size=ref_size_value,
            ema_length=ema_length_value,
            ratio=ratio,
            clock_interval_seconds=clock_interval_seconds,
            max_depth_bps=max_depth_bps,
        )
        for traded_size_value in traded_sizes
        for ref_size_value in ref_sizes
        for ema_length_value in ema_lengths
    ]


def get_relative_price_signals_auto_ratio(
    instrument: str,
    ref_instrument: str,
    traded_size: Sequence[int | float],
    ref_size: Sequence[int | float],
    ema_length: Sequence[int | float],
    ema_length_benchmark: int | float = 20,
    tol: int | float = 0.00001,
    clock_interval_seconds: int | float = 0.5,
    max_depth_bps: int | float | None = BOOK_WALK_MAX_DEPTH_BPS,
) -> list[AutoRatioRelativePriceFitSignal]:
    """Return relative-price fit signals adjusted by the observed reference trend.

    ``max_depth_bps`` limits both book walks, as in
    :func:`algo_trading.signal_families.book.get_pfn_signals`.
    """
    traded_sizes = positive_number_sequence("traded_size", traded_size)
    ref_sizes = positive_number_sequence("ref_size", ref_size)
    ema_lengths = positive_number_sequence("ema_length", ema_length)
    for name, value in [
        ("ema_length_benchmark", ema_length_benchmark),
        ("tol", tol),
        ("clock_interval_seconds", clock_interval_seconds),
    ]:
        validate_positive_number(name, value)

    return [
        AutoRatioRelativePriceFitSignal(
            instrument=instrument,
            ref_instrument=ref_instrument,
            traded_size=traded_size_value,
            ref_size=ref_size_value,
            ema_length=ema_length_value,
            ema_length_benchmark=ema_length_benchmark,
            tol=tol,
            clock_interval_seconds=clock_interval_seconds,
            max_depth_bps=max_depth_bps,
        )
        for traded_size_value in traded_sizes
        for ref_size_value in ref_sizes
        for ema_length_value in ema_lengths
    ]
