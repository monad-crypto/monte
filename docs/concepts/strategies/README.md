# Strategies

What a Strategy is, its config, how it tracks position and PnL, and its state
machine (`StrategyMode`). For strategy authors and operators. Actor pricing is
in [Actors](../actors/README.md); the Python workflow in
[Build A Strategy](../../core-workflow/build-a-strategy.md).

## Contents

- [Overview](#overview)
- [Strategy Config](#strategy-config)
  - [Feed settings](#feed-settings)
  - [Actor, Signal, and PnL monitor configs](#actor-signal-and-pnl-monitor-configs)
- [Position Model](#position-model)
- [PnL Monitor](#pnl-monitor)
- [Strategy State Machine](#strategy-state-machine)
- [Example: Two Instruments](#example-two-instruments)

## Overview

A Strategy is the executable trading unit. It binds Actors, their valuation
Signals, position and exposure limits, PnL controls, and runtime state into one
config.

- Python helpers build immutable config objects and generate Strategy JSON;
  Rust executes it in live trading or strategy simulation.
- A Strategy can trade several instruments and tracks a position per
  instrument. Each Actor uses its own instrument's position, plus an optional
  [projected global position](../actors/global-position.md).
- Subcomponents:
  - `actors`: `Quoter` and `Aggressor` components that decide orders from a
    valuation Signal and their parameters.
  - `signals`: the Signal graph used by Actors and the PnL mark.
  - Position and exposure settings.
  - The PnL monitor.
  - Runtime state: the mode that decides whether the Strategy trades normally,
    only reduces risk, pauses, or stops.

## Strategy Config

The generated Strategy JSON fully specifies the Strategy. Top-level keys:

| Key | Meaning |
| --- | --- |
| `actors` | List of Actor configs. |
| `signals` | Generated: every Signal referenced by Actor valuations and the PnL mark. |
| `feeds` | Generated feed subscriptions. |
| `feed_settings` | Optional instrument-to-settings map; see [Feed settings](#feed-settings). |
| `max_short_position` | Optional absolute maximum short exposure in base units, per instrument; see [Position Model](#position-model). |
| `global_position_projectors` | Optional position conversion definitions. |
| `pnl_mark_signal` | Optional Signal ID, or instrument-to-Signal-ID map. Without it, the runtime uses the first Actor valuation for each instrument. |
| `pnl_monitor_params` | [PnL monitor](#pnl-monitor) parameters. |

In Python, `Strategy` takes Actors, `pnl_monitor_params`, and optionally
`pnl_mark_signal`, position settings, and `feed_settings`. It takes no
`signals` parameter: it derives `signals` and `feeds` from the Actors and the
PnL mark. See
[Build A Strategy](../../core-workflow/build-a-strategy.md#configure-actors-and-strategy)
for a full example.

### Feed settings

`feed_settings` maps an instrument to what its feed does with market data,
beyond subscribing to it. The feeds themselves stay generated.

```json
"feed_settings": {
  "COINBASE.ETHUSD": { "max_book_depth_bps": 200 }
}
```

#### `max_book_depth_bps`

Venues that stream absolute level quantities (Binance, Bybit, Coinbase,
Kraken, Lighter, OKX) can send far more book than a Strategy prices against.
Holding it is not free: every change near the touch shifts the side, and every
read of the book copies it.

- A Coinbase ETH-USD book runs to about 19,500 levels, the furthest beyond a
  hundred times the midpoint.
- A Binance book from the diff-depth recorder runs to thousands of levels. One
  recorded from the 20-level partial stream, until 2026-10-28, is too shallow
  for the cap to reach.

Rules:

- Levels further than `max_book_depth_bps` from the midpoint are dropped as
  they fall out of range. Default `200`; `0` keeps every level.
- Order-by-order venues keep every level regardless: their levels carry the
  venue order ids the simulator queues against.
- A side is left whole when it holds 20 levels or fewer, when the book is
  one-sided (no midpoint), or when the book is crossed (distance from the
  midpoint no longer grows steadily down a side).

**Raise it when the Strategy's Signals read deeper than it.**
`PriceForNotional`, `PriceForSize` and `PriceForRestingQuantity` walk the book
until they fill their target; one with a large `target_notional` and no
`max_depth_bps` walks as far as it needs, which no venue bounds. Reading past
the kept depth is not an error, it is a different answer.

For scale: on Coinbase ETH-USD, 25 bps of depth was about 170 levels, while a
Strategy marking a $250,000 notional on Coinbase MON-USD reaches past 400 bps.
Set it wider than the deepest read and confirm against the simulation fixtures,
which will show any price that moved.

`Strategy` and `SignalSamplingSpec` both take `feed_settings`, so a sample is
taken against the same book depth the Strategy prices against:

```python
Strategy(
    actors=[tight_quoter, depth_quoter],
    pnl_monitor_params={...},
    feed_settings={"COINBASE.ETHUSD": {"max_book_depth_bps": 200}},
)
```

### Actor, Signal, and PnL monitor configs

Actor config:

- `id`: unique, generated by the Python helpers.
- `type`: `Quoter` or `Aggressor`.
- `valuation`: ID of the fair-value Signal.
- `instrument`, `quantity`, `iterations_max`, `baseline_edge_bps`,
  `prop_skew_entry`, `prop_skew_exit`: see
  [Actors](../actors/README.md#shared-parameters).
- Quoter only: `iterations_widen` and `prop_maintain` (required), and optional
  `prop_skew_entry_widen`, `prop_improve`,
  `price_change_mode`, `post_only`, `num_levels`, `level_spacing`; see
  [Actors](../actors/quoter.md).
- Aggressor only: optional `iterations_max_with_inflights`; see
  [Actors](../actors/aggressor.md).
- Either type: optional global-position parameters; see
  [Actors](../actors/global-position.md).

Signal config:

- `id`: `SignalName:<deterministic_identifier>`.
- `type`: the Signal family.
- Signal-specific parameters passed to Signal initialization.

`pnl_monitor_params`:

| Field | Meaning |
| --- | --- |
| `drawdown_reduce` | Drawdown, in the quote currency, that moves the Strategy to `ReducePosition`. |
| `drawdown_shutdown` | Drawdown, in the quote currency, that moves it to `Stopped`. |
| `pnl_mark_resume_delay_seconds` | Seconds the PnL mark must stay valid before a paused Strategy resumes placing non-cancel orders. Default `10`; `0` resumes immediately. |

## Position Model

- The Strategy tracks a position in base units per traded instrument,
  independent of account token balances.
- Where it starts belongs to the run, not the Strategy config:
  - Live, it is read from the account: a perpetual's position, or on a spot
    venue the base balance less the venue's `target_base_quantity`. See
    [Position At Startup](../../operations/live-strategies.md#position-at-startup).
  - A simulation starts flat unless its spec's `starting_positions` says
    otherwise, e.g. `{"KURU.MONUSDC": -50_000}` starts short 50,000 MON on
    `KURU.MONUSDC`.
- A spot account must still hold enough base tokens to support selling.

`max_short_position` is the Strategy-level short limit, per instrument,
counting working sell orders:

```text
ShortExposure = max(0, WorkingSellQuantity - Position)
```

A new sell order must not make `ShortExposure > max_short_position`.
`WorkingSellQuantity` is the base quantity across working sell orders in that
instrument; a modify in flight counts once (see
[Order Management](../order-management.md#what-actors-see)).

**Objective.** Grow quote over time while controlling base inventory risk, by
making positive expected value trades:

- Sell base above fair value; buy base below it.
- Skew future orders by inventory so the Strategy leans back toward flat: when
  long it prefers selling, when short buying.
- Never try to maximize base exposure. Base is the risk being managed; quote is
  the asset being accumulated.

## PnL Monitor

The PnL monitor detects when the Strategy is losing money relative to its
high-water mark, counting both realized quote PnL and the marked value of open
base inventory.

### PnL calculation

- PnL starts at zero when the process launches.
- Realized quote PnL comes from fills.
- Each instrument's position is marked to its PnL mark: `pnl_mark_signal` if
  set, else the first Actor valuation for that instrument.
- Nonzero starting positions are valued at the first valid marks (launch
  marks), so PnL is zero at launch and later mark changes still count.

```text
InitialPositionValue = sum over instruments of StartingPosition * LaunchMark
PositionValue        = sum over instruments of Position * Mark
PnL                  = RealizedQuotePnL + PositionValue - InitialPositionValue

HighWaterMark = max(HighWaterMark, CurrentPnL)
Drawdown      = HighWaterMark - CurrentPnL
```

Examples:

- No starting position and no fills: `PnL = 0`.
- Starting short 50,000 MON with launch mark `5.00` and current mark `5.50`:
  the starting short has lost `25,000 USDC`.
- Selling 1,000 MON at 5.60 with zero fee raises realized quote PnL by
  `5,600 USDC` and lowers the position by 1,000 MON.

The high-water mark is the maximum PnL since launch or since the operator last
reset it from the UI. A reset accepts the current PnL as the new reference for
drawdown.

### Drawdown thresholds

- `drawdown >= drawdown_reduce` moves the Strategy to `ReducePosition`.
- `drawdown >= drawdown_shutdown` moves it to `Stopped`.
- Require `0 <= drawdown_reduce <= drawdown_shutdown`.
- A zero threshold disables that threshold; both zero disables drawdown
  controls. Set explicit thresholds for production.

## Strategy State Machine

`StrategyMode` is one of:

| Mode | Orders |
| --- | --- |
| `Normal` | May increase or reduce risk. |
| `ReducePosition` | Only risk-reducing: sells when long, buys when short, nothing when flat. Sized down so it does not overshoot through flat. |
| `NormalPaused`, `ReducePositionPaused` | Cancels working orders; places none. For transient PnL mark invalidity. |
| `Stopped` | Cancels only: no new passive orders, no IOC orders, resting orders canceled. |

Transitions:

- Drawdown: see [Drawdown thresholds](#drawdown-thresholds). PnL recovery
  alone does not return `ReducePosition` to `Normal`.
- PnL mark invalid: `Normal` -> `NormalPaused`, `ReducePosition` ->
  `ReducePositionPaused`.
- PnL mark valid again: the Strategy waits until it has stayed valid for
  `pnl_mark_resume_delay_seconds` (default 10; any invalid mark resets the
  wait), then returns to the prior active state and requotes. This happens at
  the deadline itself, in replay and live alike: if no packet or clock tick
  runs a cycle then, one runs for it, with action trigger `pnl_mark_resume`.
- `Stopped` needs human review: an operator must change the mode before the
  Strategy submits new orders.
- A live strategy process starts in `Stopped` unless `--initial-strategy-mode`
  says otherwise.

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

## Example: Two Instruments

One Quoter per instrument, sharing a reference price and a
[global position projector](../actors/global-position.md).

- Simulate it with one `SimulatorConfig` per instrument.
- It can only be simulated: the live strategy process trades one venue (Kuru,
  KURU2, Crystal, or HelloTrade), and Perpl is not one of them.

```python
from algo_trading.signals import Midpoint
from algo_trading.strategy import LinearProjector, Quoter, Strategy

KURU_INSTRUMENT = "KURU.MONUSDC"
PERPL_INSTRUMENT = "PERPL.MONAUSDP"
FIT_INSTRUMENT = "COINBASE.MONUSD"

fair_value = Midpoint(FIT_INSTRUMENT)

global_position_projector = LinearProjector(
    instruments=[KURU_INSTRUMENT, PERPL_INSTRUMENT],
    weights=[1, 1],
)

common_quoter_params = {
    "valuation": fair_value,
    "quantity": 1_000,
    "iterations_widen": 50,
    "iterations_max": 100,
    "global_iterations_widen": 5,
    "global_iterations_max": 10,
    "prop_skew_global_entry": 0.2,
    "prop_skew_global_exit": 0.1,
    "global_position_projector": global_position_projector,
    "prop_skew_entry": 0.1,
    "prop_skew_exit": 0,
    "prop_maintain": 0.1,
    "price_change_mode": "cancel_and_submit",
}

kuru_quoter = Quoter(
    instrument=KURU_INSTRUMENT,
    baseline_edge_bps=3,
    global_position_projector_output_index=0,
    **common_quoter_params,
)

perpl_quoter = Quoter(
    instrument=PERPL_INSTRUMENT,
    baseline_edge_bps=5,
    global_position_projector_output_index=1,
    **common_quoter_params,
)

strategy = Strategy(
    actors=[kuru_quoter, perpl_quoter],
    pnl_mark_signal={
        KURU_INSTRUMENT: fair_value,
        PERPL_INSTRUMENT: fair_value,
    },
    pnl_monitor_params={
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1_000,
        "pnl_mark_resume_delay_seconds": 0,
    },
    max_short_position=200_000,
)

strategy_json = strategy.to_dict()
```
