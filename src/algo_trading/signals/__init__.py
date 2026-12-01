"""Signal specification builders grouped by market-data domain."""

from .book import (
    BookDepth,
    BookField,
    Midpoint,
    PriceForNotional,
    PriceForRestingQuantity,
    PriceForSize,
)
from .component import (
    Accumulator,
    Aggregate,
    BollingerBand,
    Cond,
    Constant,
    EMA,
    Expression,
    Hold,
    Invalid,
    LinearCombination,
    Now,
    PreviousPacket,
    TimeClock,
    VolumeClockedEMA,
    WeightedEMA,
)
from .market_update import BlockchainAttr, MarketDataCounter
from .serde import deserialize_signal, deserialize_signal_closure
from .signal import JsonObject, Signal
from .trade import TradeAttrImpulse, TradePacketAccumulatorImpulse

__all__ = [
    "Accumulator",
    "Aggregate",
    "BlockchainAttr",
    "BollingerBand",
    "BookDepth",
    "BookField",
    "Cond",
    "Constant",
    "EMA",
    "Expression",
    "Hold",
    "Invalid",
    "JsonObject",
    "LinearCombination",
    "MarketDataCounter",
    "Midpoint",
    "Now",
    "PriceForNotional",
    "PriceForRestingQuantity",
    "PriceForSize",
    "PreviousPacket",
    "Signal",
    "TimeClock",
    "TradeAttrImpulse",
    "TradePacketAccumulatorImpulse",
    "VolumeClockedEMA",
    "WeightedEMA",
    "deserialize_signal",
    "deserialize_signal_closure",
]
