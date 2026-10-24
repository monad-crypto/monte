from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

from algo_trading.fit_signals.base import FitSignal
from algo_trading.fit_signals.book import BOOK_WALK_MAX_DEPTH_BPS, _depth_suffix
from algo_trading.signals import (
    Constant,
    EMA,
    Expression,
    Hold,
    PriceForNotional,
    TimeClock,
)


@dataclass(frozen=True)
class StaticRatioRelativePriceFitSignal(FitSignal):
    """Fit signal for relative price adjusted by a static reference ratio."""

    instrument: str
    ref_instrument: str
    traded_size: int | float
    ref_size: int | float
    ema_length: int | float
    ratio: int | float = 1
    clock_interval_seconds: int | float = 0.5
    max_depth_bps: int | float | None = BOOK_WALK_MAX_DEPTH_BPS

    price_centered: ClassVar[bool] = True

    @property
    def name(self) -> str:
        return (
            "rel_px_fixed_%s_%s_vs_%s_%s_ema%s_ratio%s%s"
            % (
                self.instrument,
                self.traded_size,
                self.ref_instrument,
                self.ref_size,
                self.ema_length,
                self.ratio,
                _depth_suffix(self.max_depth_bps),
            )
        )

    def get_signal(self) -> Expression:
        clock = TimeClock(self.clock_interval_seconds)
        short_length = Constant(self.ema_length)
        ref_price = PriceForNotional(
            self.ref_instrument,
            self.ref_size,
            "mean",
            invalid_if_out_of_size=False,
            max_depth_bps=self.max_depth_bps,
        )
        ref_short = EMA(input=ref_price, clock=clock, length=short_length)
        trade_price = PriceForNotional(
            self.instrument,
            self.traded_size,
            "mean",
            invalid_if_out_of_size=False,
            max_depth_bps=self.max_depth_bps,
        )
        trade_short = EMA(input=trade_price, clock=clock, length=short_length)
        return Expression(
            "s0 + s1 * (s2 - s3)",
            [trade_short, Constant(self.ratio), ref_price, ref_short],
        )


@dataclass(frozen=True)
class AutoRatioRelativePriceFitSignal(FitSignal):
    """Fit signal for relative price adjusted by an observed reference ratio."""

    instrument: str
    ref_instrument: str
    traded_size: int | float
    ref_size: int | float
    ema_length: int | float
    ema_length_benchmark: int | float = 20
    tol: int | float = 0.00001
    clock_interval_seconds: int | float = 0.5
    max_depth_bps: int | float | None = BOOK_WALK_MAX_DEPTH_BPS

    price_centered: ClassVar[bool] = True

    @property
    def name(self) -> str:
        return (
            "rel_px_auto_%s_%s_vs_%s_%s_ema%s_b%s%s"
            % (
                self.instrument,
                self.traded_size,
                self.ref_instrument,
                self.ref_size,
                self.ema_length,
                self.ema_length_benchmark,
                _depth_suffix(self.max_depth_bps),
            )
        )

    def get_signal(self) -> Expression:
        clock = TimeClock(self.clock_interval_seconds)
        short_length = Constant(self.ema_length)
        long_length = Constant(self.ema_length + self.ema_length_benchmark)
        ref_price = PriceForNotional(
            self.ref_instrument,
            self.ref_size,
            "mean",
            invalid_if_out_of_size=False,
            max_depth_bps=self.max_depth_bps,
        )
        ref_short = EMA(input=ref_price, clock=clock, length=short_length)
        ref_long = EMA(input=ref_price, clock=clock, length=long_length)
        ref_delta = Expression("s0 - s1", [ref_short, ref_long])
        trade_price = PriceForNotional(
            self.instrument,
            self.traded_size,
            "mean",
            invalid_if_out_of_size=False,
            max_depth_bps=self.max_depth_bps,
        )
        trade_short = EMA(input=trade_price, clock=clock, length=short_length)
        trade_long = EMA(input=trade_price, clock=clock, length=long_length)
        trade_delta = Expression("s0 - s1", [trade_short, trade_long])
        ratio = Expression("s0 / s1", [trade_delta, ref_delta])
        safe_ratio_update = Expression("abs(s0) > s1", [ref_delta, Constant(self.tol)])
        safe_ratio = Hold(ratio, safe_ratio_update)
        return Expression(
            "s0 + s1 * (s2 - s3)",
            [trade_short, safe_ratio, ref_price, ref_short],
        )
