from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

from algo_trading.fit_signals.base import FitSignal
from algo_trading.signals import (
    BookDepth,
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


def name_number(value: int | float) -> int | float:
    """`value` as it appears in a fit signal name: 100.0 and 100 name the same."""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _depth_suffix(max_depth_bps: int | float | None) -> str:
    if max_depth_bps is None:
        return ""
    return f"_d{name_number(max_depth_bps)}"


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


class _TopOfBook:
    """Best-level fields of one instrument, and the guard both signals share."""

    def __init__(self, instrument: str) -> None:
        self.bid = BookField(instrument, "bid", "price")
        self.bid_quantity = BookField(instrument, "bid", "quantity")
        self.ask_quantity = BookField(instrument, "ask", "quantity")
        self.ask = BookField(instrument, "ask", "price")

    def usable(self, signal: Expression) -> Cond:
        """`signal`, invalid unless both sides rest and the book is uncrossed.

        Prices follow `Midpoint`: positive, and a locked book (bid == ask)
        stays valid. Quantities must be positive, so the weights never divide
        by zero.
        """
        condition = Expression(
            "(min(s0, s1, s2, s3) > 0) * (s3 >= s0)",
            [self.bid, self.bid_quantity, self.ask_quantity, self.ask],
        )
        return Cond(condition, signal, Invalid())


@dataclass(frozen=True)
class TopOfBookImbalanceFitSignal(FitSignal):
    """Fit signal for best-level quantity imbalance, in [-1, 1].

    Emits `(bid_quantity - ask_quantity) / (bid_quantity + ask_quantity)` at
    the best level. Invalid, like `MicropriceFitSignal`, when either side is
    empty or the book is crossed.
    """

    instrument: str

    price_centered: ClassVar[bool] = False

    @property
    def name(self) -> str:
        return f"top_imbalance_{self.instrument}"

    def get_signal(self) -> Cond:
        book = _TopOfBook(self.instrument)
        return book.usable(
            Expression(
                "(s0 - s1) / (s0 + s1)", [book.bid_quantity, book.ask_quantity]
            )
        )


@dataclass(frozen=True)
class MicropriceFitSignal(FitSignal):
    """Fit signal for the best-level quantity-weighted midpoint.

    Emits `(bid * ask_quantity + ask * bid_quantity) / (bid_quantity +
    ask_quantity)`: the midpoint moved toward the side with less resting
    quantity, which is the side more likely to be traded through. Invalid,
    like `Midpoint`, when either side is empty or the book is crossed; a
    locked book gives the shared price.
    """

    instrument: str

    price_centered: ClassVar[bool] = True

    @property
    def name(self) -> str:
        return f"microprice_{self.instrument}"

    def get_signal(self) -> Cond:
        book = _TopOfBook(self.instrument)
        return book.usable(
            Expression(
                "(s0 * s2 + s3 * s1) / (s1 + s2)",
                [book.bid, book.bid_quantity, book.ask_quantity, book.ask],
            )
        )


@dataclass(frozen=True)
class DepthImbalanceFitSignal(FitSignal):
    """Fit signal for resting-depth imbalance within a depth, in [-1, 1].

    Emits `(bid_depth - ask_depth) / (bid_depth + ask_depth)`, each side's
    depth being its resting quantity (or notional) within `max_depth_bps` of
    that side's best price (`BookDepth`). Unlike summing `BookField` levels,
    it stays valid when a side has few levels. Invalid when either side is
    empty.
    """

    instrument: str
    max_depth_bps: int | float = BOOK_WALK_MAX_DEPTH_BPS
    unit: str = "quantity"

    price_centered: ClassVar[bool] = False

    def __post_init__(self) -> None:
        # `BookDepth` validates the depth and unit; fail here rather than at
        # the first `get_signal()`, after a name was built from bad values.
        self.get_signal()

    @property
    def name(self) -> str:
        unit = "" if self.unit == "quantity" else f"_{self.unit}"
        depth = _depth_suffix(self.max_depth_bps)
        return f"depth_imbalance{unit}{depth}_{self.instrument}"

    def get_signal(self) -> Expression:
        bid = BookDepth(self.instrument, "bid", self.max_depth_bps, self.unit)
        ask = BookDepth(self.instrument, "ask", self.max_depth_bps, self.unit)
        return Expression("(s0 - s1) / (s0 + s1)", [bid, ask])
