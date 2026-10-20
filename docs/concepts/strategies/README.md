# Strategies

## Contents

- [Overview](#overview)
- [Strategy Config](#strategy-config)
- [Behavioral Details](#behavioral-details)
- [Strategy State Machine](#strategy-state-machine)

## Overview

A Strategy is the executable trading unit. It binds Actor decisions, Signal
valuations, position and exposure limits, PnL controls, and runtime state into
one config. Python helpers build immutable config objects, and Rust executes
the generated Strategy JSON in live or historical mode.

A Strategy can trade multiple instruments.
It tracks positions by instrument.
Each actor uses its local instrument position.
An optional projector supplies a global position in that actor's units.

The main Strategy subcomponents are:

- `actors`: trading components such as `Quoter` and `Aggressor`. Actors decide
  what orders to send from a valuation Signal and their own trading parameters.
- `signals`: the valuation graph used by Actors and the optional PnL monitor.
  Python derives this list from referenced Signal dependencies.
- Position and exposure settings: `starting_position` and
  `max_short_position`.
- PnL monitor settings: `pnl_valuation` and `pnl_monitor_params`.
- Runtime state: the mode that determines whether the Strategy may trade
  normally, reduce risk, pause, or stop.

## Strategy Config

The generated Strategy JSON fully specifies the Strategy.

It has these top-level keys:

- `actors`: a list of Actor configs.
- `signals`: a generated list of Signal configs referenced by Actor valuations
  and the optional PnL valuation.
- `starting_position`: optional Strategy starting position in base units.
  Defaults to `0`.
- `max_short_position`: optional absolute maximum short exposure in base units,
  measured across Strategy position and working offer-side orders.
- `starting_positions`: optional instrument-to-position map.
- `feeds`: generated feed subscriptions.
- `global_position_projectors`: optional position conversion definitions.
- `pnl_valuation`: optional signal ID or instrument-to-signal-ID map.
  Without it, the runtime selects the first actor valuation for each instrument.
- `pnl_monitor_params`: PnL monitor parameters.

In the Python helper library, `Strategy` is constructed from Actors and PnL
monitor parameters, plus an optional `pnl_valuation`. It does not take an
explicit `signals` parameter. The top-level `signals` list is derived from the
Signal dependencies referenced by Actor valuations and `pnl_valuation`.

For example:

```python
from algo_trading.fit_signals import SpreadFilteredMidpointFitSignal
from algo_trading.signals import LinearCombination, Midpoint, PriceForSize
from algo_trading.strategy import Quoter, Strategy

instrument = "KURU.MONUSDC"

fair_value = LinearCombination(
    weights=[0.8, 0.2],
    signals=[
        PriceForSize("COINBASE.MONUSD", target_qty=10_000),
        Midpoint("OKX.MONUSDT"),
    ],
)

quoter = Quoter(
    valuation=fair_value,
    instrument=instrument,
    quantity=1_000,
    max_position=100_000,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)

pnl_valuation = SpreadFilteredMidpointFitSignal(
    instrument,
    max_relative_spread=0.01,
).get_signal()

strategy = Strategy(
    actors=[quoter],
    starting_position=0,
    pnl_valuation=pnl_valuation,
    pnl_monitor_params={
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1_500,
        "pnl_valuation_resume_delay_seconds": 10,
    },
)
```

An Actor config has these fields:

- `type`: `Quoter` or `Aggressor`.
- `instrument`: the instrument the Actor trades.
- `quantity`: order size in base units.
- `max_position`: maximum intended long or short position in the Actor's
  instrument, in base units.
- `baseline_edge_bps`: edge required when the Strategy is flat.
- `prop_skew_entry`: skew applied to trades that increase position.
- `prop_skew_exit`: skew applied to trades that reduce position.

If the Actor is a `Quoter`, it also has:

- `prop_maintain`: edge-maintenance threshold for resting orders.

A Signal config has these fields:

- `id`: unique Signal identifier of the form
  `SignalName:<deterministic_identifier>`.
- `type`: name of the Signal family.
- Additional Signal-specific parameters passed to Signal initialization.

`pnl_monitor_params` has these fields:

- `drawdown_reduce`: reduce-position drawdown threshold, in dollars.
- `drawdown_shutdown`: shutdown drawdown threshold, in dollars.
- `pnl_valuation_resume_delay_seconds`: seconds the PnL valuation must remain
  valid before a paused Strategy resumes placing non-cancel orders. Defaults to
  `10`; set to `0` for immediate resume.

See [Actors](../actors.md) for actor behavior and
[Build A Strategy](../../core-workflow/build-a-strategy.md) for the
Python-facing workflow.

## Behavioral Details

- [Position Model And Objective](position_model.md) describes how a Strategy
  tracks inventory and the objective it optimizes.
- [PnL Monitor](pnl_monitor.md) describes drawdown controls and PnL
  calculation.
- [Two-Instrument Strategy Example](two_instrument_strategy.md) shows full
  Python code for constructing a Strategy with one Quoter on Kuru and one
  Quoter on Perpl.

## Strategy State Machine

A Strategy can be in one of these states:

- `Normal`
- `ReducePosition`
- `NormalPaused`
- `ReducePositionPaused`
- `Stopped`

In `Normal`, the Strategy may place orders that increase or decrease positional
risk.

In `ReducePosition`, the Strategy may only place orders that reduce positional
risk. If it is long, it may only sell. If it is short, it may only buy. Orders
should be sized down when needed to avoid overshooting through flat.

In `Stopped`, the Strategy sends only cancels.
An operator must change the mode before it can submit new orders.
Live bot modes start in `Stopped` mode unless `--initial-strategy-mode`
says otherwise.
The state diagram below shows the active-state transitions.

In `NormalPaused` and `ReducePositionPaused`, the Strategy cancels working
orders and does not place new orders. These states are for transient PnL mark
invalidity. When the PnL valuation goes invalid, `Normal` moves to
`NormalPaused`, and `ReducePosition` moves to `ReducePositionPaused`. When the
PnL valuation becomes valid again, the Strategy waits until it has remained
valid for `pnl_monitor_params.pnl_valuation_resume_delay_seconds` before
returning to its prior active state. The delay defaults to 10 seconds and resets
if the PnL valuation becomes invalid again.

```mermaid
stateDiagram-v2
    [*] --> Normal
    Normal --> ReducePosition: drawdown >= drawdown_reduce
    Normal --> Stopped: drawdown >= drawdown_shutdown
    ReducePosition --> Stopped: drawdown >= drawdown_shutdown
    Normal --> NormalPaused: PnL valuation invalid
    NormalPaused --> Normal: PnL valuation valid for resume delay
    ReducePosition --> ReducePositionPaused: PnL valuation invalid
    ReducePositionPaused --> ReducePosition: PnL valuation valid for resume delay
    Stopped --> Normal: manual reset
```
