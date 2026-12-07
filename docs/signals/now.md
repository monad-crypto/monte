# Now

Emits the graph's `now_ns`—the timestamp in integer nanoseconds of the packet,
time-clock event, or signal sampling `ClockSampler` tick currently being
applied.

- **Feed subscription:** none (updated by the runtime before each event)
- **Impulse:** no

## Parameters

None.

## Behavior And Validity

- Starts invalid until the first event is applied.
- Updates before each event is applied and holds through the event's tail, so
  every callback for a single packet reads the same value.
- Live, a packet's `now_ns` is the time the strategy process received it.
- **Float precision note:** arithmetic in [`Expression`](expression.md) converts
  `Now` to a 64-bit float (`f64`), which rounds a current epoch nanosecond
  timestamp to a multiple of 256 ns.

## Python Usage

```python
from algo_trading.signals import Now

now_ns = Now()
```

## Related Signals

- [`TimeClock`](time-clock.md): fixed-interval periodic clock pulses.
- [`Hold`](hold.md): latch `Now()` on a trigger to record the timestamp of the
  last event (for example, last trade time).
