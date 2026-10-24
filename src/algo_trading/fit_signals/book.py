from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

from algo_trading.fit_signals.base import FitSignal
from algo_trading.signals import (
    BookField,
    Cond,
    Expression,
    Invalid,
    Midpoint,
    PriceForNotional,
    PriceForRestingQuantity,
    PriceForSize,
)

# Book walks ignore levels this far from the best price, so stray far-away
# orders on thin books cannot distort them. Large walks on deep books can reach
# past it; pass a wider limit, or None to walk the whole book.
BOOK_WALK_MAX_DEPTH_BPS = 25


def _depth_suffix(max_depth_bps: int | float | None) -> str:
    if max_depth_bps is None:
        return ""
    # 100.0 and 100 name the same limit.
    if isinstance(max_depth_bps, float) and max_depth_bps.is_integer():
        max_depth_bps = int(max_depth_bps)
    return f"_d{max_depth_bps}"


@dataclass(frozen=True)
class MidpointFitSignal(FitSignal):
    """Fit signal for the midpoint of one instrument."""

    instrument: str

    price_centered: ClassVar[bool] = True

    @property
    def name(self) -> str:
        return f"midpt_{self.instrument}"

    def get_signal(self) -> Midpoint:
        return Midpoint(self.instrument)


@dataclass(frozen=True)
class SpreadFilteredMidpointFitSignal(FitSignal):
    """Fit signal for midpoint, invalid when relative spread is too wide."""

    instrument: str
    max_relative_spread: int | float = 0.01

    price_centered: ClassVar[bool] = True

    @property
    def name(self) -> str:
        return f"spread_filtered_midpt_{self.max_relative_spread}_{self.instrument}"

    def get_signal(self) -> Cond:
        bid = BookField(self.instrument, "bid", "price")
        ask = BookField(self.instrument, "ask", "price")
        spread_ok = Expression(
            f"(s1 - s0) * 2 / (s1 + s0) <= {self.max_relative_spread}",
            [bid, ask],
        )
        return Cond(spread_ok, Midpoint(self.instrument), Invalid())


@dataclass(frozen=True)
class PriceForNotionalFitSignal(FitSignal):
    """Fit signal for a size-aware book price at a target notional."""

    instrument: str
    notional: int | float
    metric: str = "mean"
    invalid_if_out_of_size: bool = False
    max_depth_bps: int | float | None = BOOK_WALK_MAX_DEPTH_BPS

    price_centered: ClassVar[bool] = True

    @property
    def name(self) -> str:
        depth = _depth_suffix(self.max_depth_bps)
        if self.metric == "mean":
            return f"pfn_{self.notional}{depth}_{self.instrument}"
        return f"pfn_{self.metric}_{self.notional}{depth}_{self.instrument}"

    def get_signal(self) -> PriceForNotional:
        return PriceForNotional(
            self.instrument,
            self.notional,
            self.metric,
            invalid_if_out_of_size=self.invalid_if_out_of_size,
            max_depth_bps=self.max_depth_bps,
        )


@dataclass(frozen=True)
class PriceForSizeFitSignal(FitSignal):
    """Fit signal for a size-aware book price at a target base quantity."""

    instrument: str
    quantity: int | float
    metric: str = "mean"
    invalid_if_out_of_size: bool = False
    max_depth_bps: int | float | None = BOOK_WALK_MAX_DEPTH_BPS

    price_centered: ClassVar[bool] = True

    @property
    def name(self) -> str:
        depth = _depth_suffix(self.max_depth_bps)
        if self.metric == "mean":
            return f"pfs_{self.quantity}{depth}_{self.instrument}"
        return f"pfs_{self.metric}_{self.quantity}{depth}_{self.instrument}"

    def get_signal(self) -> PriceForSize:
        return PriceForSize(
            self.instrument,
            self.quantity,
            self.metric,
            invalid_if_out_of_size=self.invalid_if_out_of_size,
            max_depth_bps=self.max_depth_bps,
        )


@dataclass(frozen=True)
class PriceForRestingQuantityFitSignal(FitSignal):
    """Fit signal for a resting-quantity book price across book levels."""

    instrument: str
    max_depth_bps: int | float
    levels: int = 1
    metric: str = "mean"
    max_size: int | float | None = None

    price_centered: ClassVar[bool] = True

    @property
    def name(self) -> str:
        suffix = "" if self.max_size is None else f"_max{self.max_size}"
        return (
            f"pfrq_{self.metric}_l{self.levels}_d{self.max_depth_bps}"
            f"{suffix}_{self.instrument}"
        )

    def get_signal(self) -> PriceForRestingQuantity:
        return PriceForRestingQuantity(
            self.instrument,
            max_depth_bps=self.max_depth_bps,
            metric=self.metric,
            levels=self.levels,
            max_size=self.max_size,
        )
