from __future__ import annotations

from dataclasses import dataclass

from .signal import Signal


@dataclass(frozen=True)
class BlockchainAttr(Signal):
    """Market-update signal exposing blockchain metadata for one instrument."""

    def __init__(self, instrument: str, attr: str) -> None:
        if attr not in {
            "BlockNumber",
            "TransactionIndex",
            "LogIndex",
            "TransactionHash",
        }:
            raise ValueError(
                "attr must be 'BlockNumber', 'TransactionIndex', 'LogIndex', or 'TransactionHash'"
            )
        super().__init__(
            name="BlockchainAttr",
            params={"instrument": instrument, "attr": attr},
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def attr(self) -> str:
        return str(self.params["attr"])

    def _readable_str(self) -> str:
        return f"BlockchainAttr({self.instrument}, {self.attr})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class MarketDataCounter(Signal):
    """Signal counting packets or updates observed for one instrument."""

    def __init__(self, instrument: str, mode: str) -> None:
        if mode not in {"packets", "updates"}:
            raise ValueError("mode must be 'packets' or 'updates'")
        super().__init__(
            name="MarketDataCounter",
            params={"instrument": instrument, "mode": mode},
        )

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def mode(self) -> str:
        return str(self.params["mode"])

    def _readable_str(self) -> str:
        return f"MarketDataCounter({self.instrument}, {self.mode})"

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


@dataclass(frozen=True)
class MarketDataTimestamp(Signal):
    """Last source book/trade callback time in the native graph's clock; zero until observed."""

    def __init__(self, instrument: str) -> None:
        super().__init__(name="MarketDataTimestamp", params={"instrument": instrument})

    def _readable_str(self) -> str:
        return f"MarketDataTimestamp({self.instrument})"

    @property
    def instrument(self) -> str:
        return str(self.params["instrument"])

    @property
    def required_instruments(self) -> set[str]:
        return {self.instrument}


__all__ = [
    "BlockchainAttr",
    "MarketDataCounter",
    "MarketDataTimestamp",
]
