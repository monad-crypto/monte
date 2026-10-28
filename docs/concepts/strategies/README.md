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
the generated Strategy JSON in live trading or strategy simulation.

A Strategy can trade multiple instruments.
It tracks positions by instrument.
Each actor uses its local instrument position.
An optional projector supplies a global position in that actor's units.

The main Strategy subcomponents are:

- `actors`: trading components such as `Quoter` and `Aggressor`. Actors decide
  what orders to send from a valuation Signal and their own trading parameters.
- `signals`: the signal graph used by Actors and the optional PnL monitor.
  Python derives this list from referenced Signal dependencies.
- Position and exposure settings: `starting_positions` (or the legacy
  `starting_position`) and `max_short_position`.
- PnL monitor settings: `pnl_mark_signal` and `pnl_monitor_params`.
- Runtime state: the mode that determines whether the Strategy may trade
  normally, reduce risk, pause, or stop.

## Strategy Config

The generated Strategy JSON fully specifies the Strategy.

It has these top-level keys:

- `actors`: a list of Actor configs.
- `signals`: a generated list of Signal configs referenced by Actor valuations
  and the optional PnL mark.
- `starting_position`: optional legacy scalar starting position in base units.
  Defaults to `0`. A nonzero value is accepted only when every Actor trades one
  instrument, and cannot be combined with `starting_positions`.
- `max_short_position`: optional absolute maximum short exposure in base units,
  measured per instrument across that instrument position and its working sell
  orders.
- `starting_positions`: optional instrument-to-position map, in each
  instrument's base units.
- `feeds`: generated feed subscriptions.
- `feed_settings`: optional instrument-to-settings map for what those feeds do
  with their market data; see [Feed settings](#feed-settings).
- `global_position_projectors`: optional position conversion definitions.
- `pnl_mark_signal`: optional signal ID or instrument-to-signal-ID map.
  Without it, the runtime selects the first actor valuation for each instrument.
- `pnl_monitor_params`: PnL monitor parameters.

### Feed settings

`feed_settings` maps an instrument to what its feed does with market data,
beyond subscribing to it. The feeds themselves stay generated.

```json
"feed_settings": {
  "COINBASE.ETHUSD": { "max_book_depth_bps": 200 }
}
```

#### `max_book_depth_bps`

A venue that streams absolute level quantities, which is Binance, Bybit,
Coinbase, Lighter and OKX, can send far more book than a strategy prices
against. Holding it is not free: every change near the touch shifts the side,
and every read of the book copies it. A Coinbase ETH-USD book runs to about
19,500 levels, the furthest of them beyond a hundred times the midpoint. A
Binance book from the diff-depth recorder runs to thousands of levels as well;
one recorded from the 20-level partial stream, until 2026-10-28, is too
shallow for the cap to reach.

Levels further than `max_book_depth_bps` from the midpoint are dropped as they
fall out of range. It defaults to 200, and `0` keeps every level.
Order-by-order venues keep every level whatever this says: their levels carry
the venue order ids the simulator queues against.

A side is left whole when it holds 20 levels or fewer, when the book is
one-sided and so has no midpoint, and when the book is crossed, since then
distance from the midpoint does not grow steadily down a side.

**Raise it when the strategy's signals read deeper than it.**
`PriceForNotional`, `PriceForSize` and `PriceForRestingQuantity` walk the book
until they have filled their target, and one with a large `target_notional` and
no `max_depth_bps` walks as far as it needs to, which no venue bounds. Reading
past the kept depth is not an error, it is a different answer.

As a sense of scale, on Coinbase ETH-USD 25 bps of depth was about 170 levels,
while a strategy marking a $250,000 notional on Coinbase MON-USD reaches past
400 bps. Set it wider than the deepest read and confirm against the simulation
fixtures, which will show any price that moved.

In the Python helper library, `Strategy` and `SignalSamplingSpec` both take
`feed_settings` directly:

```python
Strategy(
    actors=[tight_quoter, depth_quoter],
    pnl_monitor_params={...},
    feed_settings={"COINBASE.ETHUSD": {"max_book_depth_bps": 200}},
)
```

A sampling spec takes the same map, so a sample is taken against the same book
depth the strategy prices against.

In the Python helper library, `Strategy` is constructed from Actors and PnL
monitor parameters, plus an optional `pnl_mark_signal`. It does not take an
explicit `signals` parameter. The top-level `signals` list is derived from the
Signal dependencies referenced by Actor valuations and `pnl_mark_signal`.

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

pnl_mark_signal = SpreadFilteredMidpointFitSignal(
    instrument,
    max_relative_spread=0.01,
).get_signal()

strategy = Strategy(
    actors=[quoter],
    starting_position=0,
    pnl_mark_signal=pnl_mark_signal,
    pnl_monitor_params={
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1_500,
        "pnl_mark_resume_delay_seconds": 10,
    },
)
```

An Actor config has these fields:

- `id`: unique Actor identifier, generated by the Python helpers.
- `type`: `Quoter` or `Aggressor`.
- `valuation`: the ID of the Signal the Actor quotes around.
- `instrument`: the instrument the Actor trades.
- `quantity`: order size in base units.
- `max_position`: maximum intended long or short position in the Actor's
  instrument, in base units.
- `baseline_edge_bps`: edge required when the Strategy is flat.
- `prop_skew_entry`: skew applied to trades that increase position.
- `prop_skew_exit`: skew applied to trades that reduce position.

If the Actor is a `Quoter`, it also has:

- `prop_maintain`: edge-maintenance threshold for resting orders.
- `prop_improve`, `price_change_mode`, `post_only`, `num_levels`, and
  `level_spacing`: optional; see [Actors](../actors.md#quoter).

Either Actor type may also set the optional global-position parameters
described in [Actors](../actors.md#global-position).

A Signal config has these fields:

- `id`: unique Signal identifier of the form
  `SignalName:<deterministic_identifier>`.
- `type`: name of the Signal family.
- Additional Signal-specific parameters passed to Signal initialization.

`pnl_monitor_params` has these fields:

- `drawdown_reduce`: reduce-position drawdown threshold, in the quote currency.
- `drawdown_shutdown`: shutdown drawdown threshold, in the quote currency.
- `pnl_mark_resume_delay_seconds`: seconds the PnL mark must remain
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
are sized down when needed to avoid overshooting through flat.

In `Stopped`, the Strategy sends only cancels.
An operator must change the mode before it can submit new orders.
A live strategy process starts in `Stopped` mode unless
`--initial-strategy-mode` says otherwise.
The state diagram below shows the active-state transitions.

In `NormalPaused` and `ReducePositionPaused`, the Strategy cancels working
orders and does not place new orders. These states are for transient PnL mark
invalidity. When the PnL mark goes invalid, `Normal` moves to
`NormalPaused`, and `ReducePosition` moves to `ReducePositionPaused`. When the
PnL mark becomes valid again, the Strategy waits until it has remained
valid for `pnl_monitor_params.pnl_mark_resume_delay_seconds` before
returning to its prior active state. The delay defaults to 10 seconds and resets
if the PnL mark becomes invalid again.

```mermaid
stateDiagram-v2
    [*] --> Normal
    Normal --> ReducePosition: drawdown >= drawdown_reduce
    Normal --> Stopped: drawdown >= drawdown_shutdown
    ReducePosition --> Stopped: drawdown >= drawdown_shutdown
    Normal --> NormalPaused: PnL mark invalid
    NormalPaused --> Normal: PnL mark valid for resume delay
    ReducePosition --> ReducePositionPaused: PnL mark invalid
    ReducePositionPaused --> ReducePosition: PnL mark valid for resume delay
    Stopped --> Normal: manual reset
```
