# Invalid

A Signal that is always invalid.

- **Feed subscription:** none
- **Dependencies:** none
- **Impulse:** no

## Parameters

None.

## Behavior And Validity

- Always invalid; never emits a value.
- Commonly used as a branch of [`Cond`](cond.md) to suppress a Signal outside a
  desired regime (for example, turning a fair value invalid when a reference
  book's spread is too wide).

## Python Usage

```python
from algo_trading.signals import Cond, Invalid, Midpoint

gated_mid = Cond(spread_ok, Midpoint("KURU2.MONUSDC"), Invalid())
```

## Related Signals

- [`Cond`](cond.md): branches between a valid Signal and `Invalid()`.
- [`Constant`](constant.md): always-valid numeric literal.
