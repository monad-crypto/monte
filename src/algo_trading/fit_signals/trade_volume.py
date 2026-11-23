from __future__ import annotations

from dataclasses import dataclass
from typing import ClassVar

from algo_trading.fit_signals.base import FitSignal
from algo_trading.signals import (
    Accumulator,
    Constant,
    TradeAttrImpulse,
    TradePacketAccumulatorImpulse,
    VolumeClockedEMA,
)


@dataclass(frozen=True)
class CumulativeTradeVolumeFitSignal(FitSignal):
    """Fit signal for monotonic cumulative traded quantity in one instrument."""

    instrument: str

    price_centered: ClassVar[bool] = False

    @property
    def name(self) -> str:
        return f"trade_cumulative_volume_{self.instrument}"

    def get_signal(self) -> Accumulator:
        packet_quantity = TradePacketAccumulatorImpulse(self.instrument, "quantity")
        return Accumulator(input_signal=packet_quantity, snap_signal=packet_quantity)


@dataclass(frozen=True)
class TradeFlowImbalanceFitSignal(FitSignal):
    """Fit signal for recent net aggressor flow as a fraction of volume, in [-1, 1].

    A volume-clocked average of trade side (+1 buy, -1 sell) weighted by trade
    quantity, so it is signed volume over total volume with decay measured in
    traded quantity: `half_life` units of volume halve the weight of older
    trades. Invalid until the first trade.
    """

    instrument: str
    half_life: int | float

    price_centered: ClassVar[bool] = False

    @property
    def name(self) -> str:
        return f"trade_flow_imbalance_hl{self.half_life}_{self.instrument}"

    def get_signal(self) -> VolumeClockedEMA:
        return VolumeClockedEMA(
            input=TradeAttrImpulse(self.instrument, "side"),
            weight=TradeAttrImpulse(self.instrument, "quantity"),
            half_life=Constant(self.half_life),
        )
