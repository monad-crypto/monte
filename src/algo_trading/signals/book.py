from __future__ import annotations

from dataclasses import dataclass

from .signal import Signal


@dataclass(frozen=True)
class Midpoint(Signal):
    """Best-bid/best-ask midpoint signal for one instrument."""

    def __init__(self, instrument: str) -> None:
        super().__init__(name="Midpoint", params={"instrument": instrument})

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    def _readable_str(self) -> str:
        return f"Midpoint({self.instrument})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class BookField(Signal):
    """Book field signal for a bid or ask price/quantity level."""

    def __init__(
        self,
        instrument: str,
        side: str,
        field: str,
        level: int = 0,
    ) -> None:
        if side not in {"bid", "ask"}:
            raise ValueError("side must be 'bid' or 'ask'")
        # near_price and far_price read the AMM curve range a level drawn
        # from a pool covers; other venues' levels have none.
        if field not in {"price", "quantity", "near_price", "far_price"}:
            raise ValueError(
                "field must be 'price', 'quantity', 'near_price', or 'far_price'"
            )
        if level < 0:
            raise ValueError("level must be non-negative")
        super().__init__(
            name="BookField",
            params={
                "instrument": instrument,
                "side": side,
                "field": field,
                "level": level,
            },
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def side(self) -> str:
        return str(self.params["side"])

    @property
    def field(self) -> str:
        return str(self.params["field"])

    @property
    def level(self) -> int:
        return int(self.params["level"])

    def _readable_str(self) -> str:
        return (
            "BookField("
            f"{self.instrument}, {self.side}.{self.field}[{self.level}]"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


def _validated_depth_bps(max_depth_bps: int | float) -> int | float:
    if (
        not isinstance(max_depth_bps, int | float)
        or isinstance(max_depth_bps, bool)
        or max_depth_bps < 0
    ):
        raise ValueError("max_depth_bps must be a non-negative number")
    # 100.0 and 100 are the same limit, so give them the same signal id.
    if isinstance(max_depth_bps, float) and max_depth_bps.is_integer():
        return int(max_depth_bps)
    return max_depth_bps


@dataclass(frozen=True)
class PriceForSize(Signal):
    """Book-derived price required to execute a target base quantity."""

    def __init__(
        self,
        instrument: str,
        target_qty: int | float,
        metric: str = "mean",
        invalid_if_out_of_size: bool = True,
        max_depth_bps: int | float | None = None,
    ) -> None:
        if metric not in {"bid", "ask", "mean"}:
            raise ValueError("metric must be 'bid', 'ask', or 'mean'")
        if not isinstance(invalid_if_out_of_size, bool):
            raise ValueError("invalid_if_out_of_size must be a bool")
        params = {
            "instrument": instrument,
            "target_qty": target_qty,
            "metric": metric,
            "invalid_if_out_of_size": invalid_if_out_of_size,
        }
        # Omitted when None so existing signal ids are unchanged.
        if max_depth_bps is not None:
            params["max_depth_bps"] = _validated_depth_bps(max_depth_bps)
        super().__init__(name="PriceForSize", params=params)

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def target_qty(self) -> int | float:
        return self.params["target_qty"]

    @property
    def metric(self) -> str:
        return str(self.params["metric"])

    @property
    def invalid_if_out_of_size(self) -> bool:
        return bool(self.params["invalid_if_out_of_size"])

    @property
    def max_depth_bps(self) -> int | float | None:
        return self.params.get("max_depth_bps")

    def _readable_str(self) -> str:
        suffix = "" if self.invalid_if_out_of_size else ", invalid_if_out_of_size=False"
        if self.max_depth_bps is not None:
            suffix += f", max_depth_bps={self.max_depth_bps}"
        return (
            "PriceForSize("
            f"{self.instrument}, qty={self.target_qty}, metric={self.metric}{suffix}"
            ")"
        )

    def _compact_readable_str(self) -> str:
        parts = [self.instrument, f"qty={self.target_qty}"]
        if self.metric != "mean":
            parts.append(f"metric={self.metric}")
        if self.max_depth_bps is not None:
            parts.append(f"max_depth_bps={self.max_depth_bps}")
        return f"PriceForSize({', '.join(parts)})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class PriceForNotional(Signal):
    """Book-derived price required to execute a target quote notional."""

    def __init__(
        self,
        instrument: str,
        target_notional: int | float,
        metric: str = "mean",
        invalid_if_out_of_size: bool = True,
        max_depth_bps: int | float | None = None,
    ) -> None:
        if metric not in {"bid", "ask", "mean"}:
            raise ValueError("metric must be 'bid', 'ask', or 'mean'")
        if not isinstance(invalid_if_out_of_size, bool):
            raise ValueError("invalid_if_out_of_size must be a bool")
        params = {
            "instrument": instrument,
            "target_notional": target_notional,
            "metric": metric,
            "invalid_if_out_of_size": invalid_if_out_of_size,
        }
        # Omitted when None so existing signal ids are unchanged.
        if max_depth_bps is not None:
            params["max_depth_bps"] = _validated_depth_bps(max_depth_bps)
        super().__init__(name="PriceForNotional", params=params)

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def target_notional(self) -> int | float:
        return self.params["target_notional"]

    @property
    def metric(self) -> str:
        return str(self.params["metric"])

    @property
    def invalid_if_out_of_size(self) -> bool:
        return bool(self.params["invalid_if_out_of_size"])

    @property
    def max_depth_bps(self) -> int | float | None:
        return self.params.get("max_depth_bps")

    def _readable_str(self) -> str:
        suffix = "" if self.invalid_if_out_of_size else ", invalid_if_out_of_size=False"
        if self.max_depth_bps is not None:
            suffix += f", max_depth_bps={self.max_depth_bps}"
        return (
            "PriceForNotional("
            f"{self.instrument}, notional={self.target_notional}, "
            f"metric={self.metric}{suffix}"
            ")"
        )

    def _compact_readable_str(self) -> str:
        parts = [self.instrument, f"notional={self.target_notional}"]
        if self.metric != "mean":
            parts.append(f"metric={self.metric}")
        if self.max_depth_bps is not None:
            parts.append(f"max_depth_bps={self.max_depth_bps}")
        return f"PriceForNotional({', '.join(parts)})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class PriceForRestingQuantity(Signal):
    """Book-derived price inferred from resting quantity across book levels."""

    def __init__(
        self,
        instrument: str,
        max_depth_bps: int | float,
        metric: str = "mean",
        levels: int = 1,
        max_size: int | float | None = None,
    ) -> None:
        if metric not in {"bid", "ask", "mean"}:
            raise ValueError("metric must be 'bid', 'ask', or 'mean'")
        if not isinstance(levels, int) or isinstance(levels, bool) or levels <= 0:
            raise ValueError("levels must be a positive integer")
        if (
            not isinstance(max_depth_bps, int | float)
            or isinstance(max_depth_bps, bool)
            or max_depth_bps < 0
        ):
            raise ValueError("max_depth_bps must be a non-negative number")
        if max_size is not None and (
            not isinstance(max_size, int | float)
            or isinstance(max_size, bool)
            or max_size <= 0
        ):
            raise ValueError("max_size must be a positive number")
        params = {
            "instrument": instrument,
            "metric": metric,
            "levels": levels,
            "max_depth_bps": max_depth_bps,
        }
        if max_size is not None:
            params["max_size"] = max_size
        super().__init__(
            name="PriceForRestingQuantity",
            params=params,
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def metric(self) -> str:
        return str(self.params["metric"])

    @property
    def levels(self) -> int:
        return int(self.params["levels"])

    @property
    def max_depth_bps(self) -> int | float:
        return self.params["max_depth_bps"]

    @property
    def max_size(self) -> int | float | None:
        value = self.params.get("max_size")
        return None if value is None else value

    def _readable_str(self) -> str:
        max_size = "" if self.max_size is None else f", max_size={self.max_size}"
        return (
            "PriceForRestingQuantity("
            f"{self.instrument}, metric={self.metric}, levels={self.levels}, "
            f"max_depth_bps={self.max_depth_bps}{max_size}"
            ")"
        )

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class BookDepth(Signal):
    """Resting quantity or notional on one side within a depth of its best price."""

    def __init__(
        self,
        instrument: str,
        side: str,
        max_depth_bps: int | float,
        unit: str = "quantity",
    ) -> None:
        if side not in {"bid", "ask"}:
            raise ValueError("side must be 'bid' or 'ask'")
        if unit not in {"quantity", "notional"}:
            raise ValueError("unit must be 'quantity' or 'notional'")
        super().__init__(
            name="BookDepth",
            params={
                "instrument": instrument,
                "side": side,
                "max_depth_bps": _validated_depth_bps(max_depth_bps),
                "unit": unit,
            },
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def side(self) -> str:
        return str(self.params["side"])

    @property
    def max_depth_bps(self) -> int | float:
        return self.params["max_depth_bps"]

    @property
    def unit(self) -> str:
        return str(self.params["unit"])

    def _readable_str(self) -> str:
        return (
            f"BookDepth({self.instrument}, {self.side}, "
            f"{self.max_depth_bps}bps, {self.unit})"
        )

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


__all__ = [
    "BookDepth",
    "BookField",
    "Midpoint",
    "PriceForNotional",
    "PriceForRestingQuantity",
    "PriceForSize",
]
