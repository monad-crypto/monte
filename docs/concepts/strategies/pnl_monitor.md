# PnL Monitor

The PnL monitor is a Strategy component that detects when the Strategy is losing
money relative to its high-water mark. It accounts for both realized quote
gains/losses and the marked value of open base inventory.

## PnL Calculation

Strategy PnL starts at zero when the process launches. The Strategy tracks
realized quote PnL from fills and marks its position in each instrument to
that instrument's PnL mark signal. The mark comes from `pnl_mark_signal` when
configured, or from the first Actor valuation for each instrument when
`pnl_mark_signal` is omitted.

If starting positions are nonzero, the Strategy records the first valid marks
as the launch marks for those starting positions. This makes PnL equal to zero
at launch while still allowing future mark changes to affect PnL.

```text
InitialPositionValue = sum over instruments of StartingPosition * LaunchMark
PositionValue = sum over instruments of Position * Mark
PnL = RealizedQuotePnL + PositionValue - InitialPositionValue
```

Examples:

- If `starting_position = 0` and no fills have occurred, `PnL = 0`.
- If `starting_position = -50,000 MON`, `LaunchFairValue = 5.00`, and current
  `FairValue = 5.50`, then the marked PnL from the starting short is
  `-25,000 USDC`.
- If the Strategy sells 1,000 MON at 5.60 with zero fee, realized quote PnL
  increases by `5,600 USDC`, and the instrument position decreases by `1,000 MON`.

The high-water mark is the maximum observed Strategy PnL since launch or since
the operator reset the high-water mark.

```text
HighWaterMark = max(HighWaterMark, CurrentPnL)
Drawdown = HighWaterMark - CurrentPnL
```

The human operator can reset the high-water mark from the UI. Resetting the
high-water mark acknowledges the current PnL state as the new reference point
for future drawdown checks.

## Drawdown Modes

The Strategy has two drawdown parameters:

```text
Drawdown_Reduce
Drawdown_Shutdown
```

`Drawdown_Reduce` is the smaller threshold. When drawdown from the high-water
mark is greater than or equal to `Drawdown_Reduce`, the Strategy enters
`ReducePosition`.

`Drawdown_Shutdown` is the larger threshold. When drawdown from the high-water
mark is greater than or equal to `Drawdown_Shutdown`, the Strategy enters
`Stopped`.

Required parameter relationship:

```text
0 <= Drawdown_Reduce <= Drawdown_Shutdown
```

A zero threshold disables that threshold.
If both values are zero, drawdown controls are disabled.
Set explicit thresholds for production.

`ReducePosition` prevents the Strategy from increasing risk while still allowing
it to work back toward flat:

- If long, it may place asks but not bids.
- If short, it may place bids but not asks.
- If flat, it sends no new orders.
- PnL recovery alone does not reset `ReducePosition` to `Normal`.

If the PnL mark is invalid, the Strategy enters `NormalPaused` from
`Normal` or `ReducePositionPaused` from `ReducePosition`. Paused states cancel
resting orders and place no new orders. When the PnL mark becomes
valid again, the Strategy waits for the configured resume delay.
The default delay is 10 seconds.
An invalid PnL mark resets that delay.
At the end of the delay, the Strategy returns to the corresponding active state
and requotes. That happens at the deadline itself, in replay and live alike: if
no packet or clock tick runs a cycle then, one runs for it, with action trigger
`pnl_mark_resume`.

`Stopped` means:

- The Strategy places no new passive orders.
- The Strategy sends no IOC orders.
- Resting orders are canceled.
- Human review is required before resuming.
