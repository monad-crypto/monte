from __future__ import annotations

from collections.abc import Sequence

from algo_trading.fit_signals.trade_volume import TradeFlowImbalanceFitSignal

from ._validation import positive_number_sequence


def get_trade_flow_imbalance_signals(
    instrument: str,
    half_lives: Sequence[int | float] = (1000,),
) -> list[TradeFlowImbalanceFitSignal]:
    """Return volume-clocked trade flow imbalance fit signals."""
    positive_number_sequence("half_lives", half_lives)
    return [
        TradeFlowImbalanceFitSignal(instrument=instrument, half_life=half_life)
        for half_life in half_lives
    ]
