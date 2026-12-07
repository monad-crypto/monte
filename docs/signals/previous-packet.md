# PreviousPacket

Publishes the value that `input_signal` had at the pre-cleanup end of the
previous packet.

- **Dependencies:** `input_signal`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `input_signal` | `Signal` | required | Signal to delay by one packet |

## Behavior And Validity

- Starts invalid.
- Captures `input_signal`'s value (and validity) during every pre-reset
  end-of-packet phase, then exposes that captured value during after-packet
  cleanup.
- Because publication happens during after-packet cleanup, consumers running at
  the end of packet *N* still observe packet *N − 1*'s value.
- **Invalid when:** no previous packet has completed yet, or `input_signal` was
  invalid at the pre-cleanup end of the previous packet.

## Python Usage

```python
from algo_trading.signals import Expression, Midpoint, PreviousPacket

mid = Midpoint("KURU2.MONUSDC")
prev_mid = PreviousPacket(mid)
mid_change = Expression("s0 - s1", [mid, prev_mid])
```

## Related Signals

- [`Hold`](hold.md): latches a value on an explicit trigger signal rather than
  every packet boundary.
- [`Accumulator`](accumulator.md): accumulates values across packet boundaries.
