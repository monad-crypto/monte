# Strategies

What a Strategy is, its config, how it tracks position and PnL, and its state
machine (`StrategyMode`). For strategy authors and operators. Actor pricing is
in [Actors](../actors.md); the Python workflow in
[Build A Strategy](../../core-workflow/build-a-strategy.md).

## Overview

A Strategy is the executable trading unit: Actors, their valuation Signals,
position limits, the PnL monitor, and a runtime mode, in one config.

- Python helpers build immutable config objects and generate Strategy JSON;
  Rust executes it in live trading or strategy simulation.
- A Strategy can trade several instruments and tracks a position per
  instrument. Each Actor uses its own instrument's position, plus an optional
  [projected global position](../actors.md#global-position).

## Strategy Config

The generated Strategy JSON fully specifies the Strategy. Top-level keys:

| Key | Meaning |
| --- | --- |
| `actors` | List of Actor configs. |
| `signals` | Generated: every Signal referenced by Actor valuations and the PnL mark. |
| `feeds` | Generated feed subscriptions. |
| `feed_settings` | Optional instrument-to-settings map; see [Feed settings](#feed-settings). |
| `starting_positions` | Optional instrument-to-position map, in each instrument's base units. |
| `starting_position` | Legacy scalar starting position in base units, default `0`. Nonzero only when every Actor trades one instrument; cannot be combined with `starting_positions`. |
| `max_short_position` | Optional absolute maximum short exposure in base units, per instrument; see [Position Model](#position-model). |
| `global_position_projectors` | Optional position conversion definitions. |
| `pnl_mark_signal` | Optional Signal ID, or instrument-to-Signal-ID map. Without it, the runtime uses the first Actor valuation for each instrument. |
| `pnl_monitor_params` | [PnL monitor](#pnl-monitor) parameters. |

In Python, `Strategy` derives `signals` and `feeds` from the Actors and the PnL
mark; it takes no `signals` parameter. See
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
Lighter, OKX) can send far deeper books than a Strategy prices against, and
every book read copies them.

- Levels further than `max_book_depth_bps` from the midpoint are dropped as
  they fall out of range. Default `200`; `0` keeps every level.
- Order-by-order venues keep every level regardless: their levels carry the
  venue order ids the simulator queues against.
- A side is left whole when it holds 20 levels or fewer, when the book is
  one-sided (no midpoint), or when the book is crossed.

**Raise it when the Strategy's Signals read deeper than it.**
`PriceForNotional`, `PriceForSize` and `PriceForRestingQuantity` walk the book
until they fill their target; without `max_depth_bps` a large target can walk
past the kept depth and silently return a different answer. Set it wider than
the deepest read and confirm against the simulation fixtures.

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

An Actor config has a generated unique `id`, `type` (`Quoter` or
`Aggressor`), `valuation` (the fair-value Signal ID), and the parameters in
[Actors](../actors.md#shared-parameters) (Quoter-only ones under
[Quoter](../actors.md#quoter), global-position ones under
[Global Position](../actors.md#global-position)).

A Signal config has `id` (`SignalName:<deterministic_identifier>`), `type`
(the Signal family), and Signal-specific parameters.

`pnl_monitor_params`:

| Field | Meaning |
| --- | --- |
| `drawdown_reduce` | Drawdown, in the quote currency, that moves the Strategy to `ReducePosition`. |
| `drawdown_shutdown` | Drawdown, in the quote currency, that moves it to `Stopped`. |
| `pnl_mark_resume_delay_seconds` | Seconds the PnL mark must stay valid before a paused Strategy resumes placing non-cancel orders. Default `10`; `0` resumes immediately. |

## Position Model

- The Strategy tracks a position in base units per traded instrument,
  independent of account token balances.
- It starts flat unless `starting_positions` says otherwise, e.g.
  `{"KURU.MONUSDC": -50_000}` starts short 50,000 MON on `KURU.MONUSDC`.
- It is independent of the account's base inventory, but the account must
  still hold enough base tokens to support spot DEX selling.

`max_short_position` is the Strategy-level short limit, per instrument,
counting working sell orders:

```text
ShortExposure = max(0, WorkingSellQuantity - Position)
```

A new sell order must not make `ShortExposure > max_short_position`.
`WorkingSellQuantity` is the base quantity across working sell orders in that
instrument; a modify in flight counts once (see
[Order Management](../order-management.md#what-actors-see)).

**Objective.** Grow quote while controlling base inventory risk: sell base
above fair value, buy below it, and skew by inventory back toward flat. Base is
the risk being managed; quote is the asset being accumulated.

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

Example: starting short 50,000 MON with launch mark `5.00` and current mark
`5.50`, the starting short has lost `25,000 USDC`.

The high-water mark is the maximum PnL since launch or since the operator last
reset it from the UI; a reset makes the current PnL the drawdown reference.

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
  wait), then returns to the prior active state and requotes at the deadline
  itself, in replay and live alike; if no packet or clock tick lands then, a
  cycle runs with action trigger `pnl_mark_resume`.
- `Stopped` needs human review: an operator must change the mode before the
  Strategy submits new orders.
- A live strategy process starts in `Stopped` unless `--initial-strategy-mode`
  says otherwise.

## Example: Two Instruments

One Quoter per instrument, sharing a reference price and a
[global position projector](../actors.md#global-position) (passed as an object,
so each output index is inferred). Simulate it with one
`SimulatorConfig` per instrument; it cannot run live, because the live strategy
process trades one venue (Kuru, KURU2, Crystal, or HelloTrade).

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
    "max_position": 100_000,
    "max_global_position": 10_000,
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
