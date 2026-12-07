# Hold

Latches and holds the most recent `input_signal` value observed whenever
`update_signal` is valid, finite, and nonzero.

- **Dependencies:** `input_signal`, `update_signal`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `input_signal` | `Signal` | required | Signal whose value is latched |
| `update_signal` | `Signal` | required | Must be numeric to trigger an update |

## Behavior And Validity

- Starts invalid.
- Whenever `update_signal` is valid, finite, and nonzero, `Hold` updates its
  stored value from `input_signal`.
- Keeps the prior held value whenever `update_signal` is zero, invalid, or not
  updated.
- **Invalid when:**
  - No triggered update has occurred yet.
  - A triggered update occurs while `input_signal` is invalid (this clears the
    held value to invalid until a subsequent triggered update sees a valid
    `input_signal`).

## Python Usage

```python
from algo_trading.signals import Hold, TradeAttrImpulse

trade_price = TradeAttrImpulse("COINBASE.MONUSD", attr="price")
trade_qty = TradeAttrImpulse("COINBASE.MONUSD", attr="quantity")
last_trade_price = Hold(input_signal=trade_price, update_signal=trade_qty)
```

## FitSignal

See [Fit Signals](fit-signals.md) for what a `FitSignal` is and how it adds
fitting metadata and a stable feature name.

`Hold` has no standalone `FitSignal` wrapper, but it is used in
[`AutoRatioRelativePriceFitSignal`](fit-signals.md#autoratiorelativepricefitsignal)
to latch the estimated ratio only when the reference move exceeds `tol`.

## Related Signals

- [`PreviousPacket`](previous-packet.md): delays a Signal by one packet.
- [`TradeAttrImpulse`](trade-attr-impulse.md): commonly paired with `Hold` to
  retain the most recent trade attribute across packets.
