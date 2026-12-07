# TradePacketAccumulatorImpulse

Packet-local [impulse](../concepts/signals.md#impulses) Signal that aggregates
all trades for an instrument within a single market-data packet.

- **Feed subscription:** trade updates for `instrument`
- **Impulse:** yes (resets during after-packet cleanup)

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID |
| `attr` | `str` | required | `"count"`, `"quantity"`, `"signed_quantity"`, `"average_price"`, `"notional"`, `"buy_notional"`, `"sell_notional"`, `"min_price"`, or `"max_price"` |

## Behavior And Validity

Aggregates every trade for `instrument` observed within the current packet:

- `count`: number of trades in the packet.
- `quantity`: total base quantity traded.
- `signed_quantity`: sum of `side * quantity` (`+1` for buys, `-1` for sells).
- `average_price`: quantity-weighted average trade price in the packet.
- `notional`: sum of `price * quantity` across all trades in the packet.
- `buy_notional`: sum of `price * quantity` over buyer-initiated trades.
- `sell_notional`: sum of `price * quantity` over seller-initiated trades.
- `min_price`, `max_price`: minimum and maximum trade price in the packet.

**Reset and validity:**

- `min_price` and `max_price` are **invalid** before a packet's first trade and
  after after-packet cleanup, because a packet without a trade has no price
  range.
- Every other `attr` starts valid at `0.0` and resets to `0.0` during
  after-packet cleanup.

## Python Usage

```python
from algo_trading.signals import Accumulator, TradePacketAccumulatorImpulse

packet_qty = TradePacketAccumulatorImpulse("COINBASE.MONUSD", attr="quantity")
cumulative_qty = Accumulator(input_signal=packet_qty, snap_signal=packet_qty)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

`TradePacketAccumulatorImpulse` has no standalone `FitSignal` wrapper, but it
drives:

- [`CumulativeTradeVolumeFitSignal`](fit-signals.md#cumulativetradevolumefitsignal)

## Related Signals

- [`TradeAttrImpulse`](trade-attr-impulse.md): emits each individual trade
  separately instead of aggregating per packet.
- [`Accumulator`](accumulator.md): accumulates packet-local values across
  packets.
- [`Aggregate`](aggregate.md): computes run-wide statistics over a window.
