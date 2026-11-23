# Strategies

- **A Strategy is one configured trading unit:** a set of Actors and their
  valuation Signals, sharing one PnL monitor, with position limits and a mode.
  Python builds its JSON; Rust runs it, live and in simulation.
- **It holds one position per instrument, in base units,** never summed
  across instruments. Live, the starting position is read from the account; a
  simulation starts flat unless its spec says otherwise.
- **`max_short_position` caps short exposure per instrument,** counting
  every sell that could still fill: no sell is sent that would push past it.
- **The objective is to accumulate quote, not base:** sell above fair value,
  buy below it, and lean back toward flat.
- **The PnL monitor tracks drawdown from the high-water mark,** counting
  realized PnL and marked inventory. Past `drawdown_reduce` the Strategy only
  reduces its position; past `drawdown_shutdown` it stops.
- **Its mode decides what it may do:** `Normal`, `ReducePosition`, paused
  variants while the PnL mark is invalid, outside-trading-hours variants
  outside its optional [trading hours](config.md#trading-hours), and
  `Stopped`, which only an operator can lift. Live starts in `Stopped` by
  default.
- **Every order goes through the order manager,** the same way live and in
  simulation. Repeated submit rejects block a side, then stop the Strategy.

Every config key: [Strategy Config](config.md). Pricing and sizing orders:
[Actors](../actors/README.md). The Python workflow:
[Build A Strategy](../../core-workflow/build-a-strategy.md).

## Contents

- [Position Model](#position-model)
- [PnL Monitor](#pnl-monitor)
- [Strategy State Machine](#strategy-state-machine)
- [Orders](#orders)

## Position Model

- **Base units, per instrument.** The Strategy tracks a position in base units
  per traded instrument, independent of account token balances.
- **Each Actor uses its own instrument's position,** plus an optional
  [projected global position](../actors/global-position.md).
- **The starting position belongs to the run,** not the Strategy config:
  - Live, it is read from the account: a perpetual's position, or on a spot
    venue the base balance less the venue's `target_base_quantity`. See
    [Position At Startup](../../operations/live-strategies.md#position-at-startup).
  - A simulation starts flat unless its spec's `starting_positions` says
    otherwise, e.g. `{"KURU2.MONUSDC": -50_000}` starts short 50,000 MON.
- **A spot account must still hold enough base tokens** to support selling.

### Short limit

`max_short_position` is the Strategy-level short limit, per instrument,
counting working sell orders:

```text
ShortExposure = max(0, WorkingSellQuantity - Position)
```

- A new sell order must not make `ShortExposure > max_short_position`.
- `WorkingSellQuantity` is the unfilled base quantity of every sell in that
  instrument that could still fill, across all Actors:
  - resting sells, and sells whose submit is not yet acknowledged;
  - sells with a cancel pending, until the venue confirms the cancel. A cancel
    sent in the same cycle frees nothing, so in `cancel_and_submit` mode a
    replacement sell that needs the old one's room is dropped, and sent by a
    later decision once the cancel is confirmed;
  - IOC sells the venue has not answered yet, from any cycle, until their
    fill, expiry, or reject. This holds whatever the Aggressor's
    `iterations_max_with_inflights` is.
- A modify in flight counts once, as the larger of its two orders (see
  [Order Management](../order-management.md#what-actors-see)).

### Objective

Grow quote over time while controlling base inventory risk, by making
positive expected value trades:

- **Sell base above fair value; buy base below it.**
- **Lean back toward flat.** Skew future orders by inventory: when long
  prefer selling, when short buying.
- **Never maximize base exposure.** Base is the risk being managed; quote is
  the asset being accumulated.

## PnL Monitor

The PnL monitor detects when the Strategy is losing money relative to its
high-water mark, counting both realized quote PnL and the marked value of open
base inventory.

### PnL calculation

- **PnL starts at zero** when the process launches.
- **Realized quote PnL** comes from fills.
- **Positions are marked** to each instrument's PnL mark: `pnl_mark_signal` if
  set, else the first Actor valuation for that instrument.
- **Starting positions** are valued at the first valid marks (launch marks),
  so PnL is zero at launch and later mark changes still count.

```text
InitialPositionValue = sum over instruments of StartingPosition * LaunchMark
PositionValue        = sum over instruments of Position * Mark
PnL                  = RealizedQuotePnL + PositionValue - InitialPositionValue

HighWaterMark = max(HighWaterMark, CurrentPnL)
Drawdown      = HighWaterMark - CurrentPnL
```

Examples:

- **No starting position and no fills:** `PnL = 0`.
- **Starting short 50,000 MON** with launch mark `5.00` and current mark
  `5.50`: the starting short has lost `25,000 USDC`.
- **Selling 1,000 MON at 5.60** with zero fee raises realized quote PnL by
  `5,600 USDC` and lowers the position by 1,000 MON.

The high-water mark is the maximum PnL since launch or since the operator last
reset it from the UI. A reset accepts the current PnL as the new reference for
drawdown.

### Drawdown thresholds

Set in [`pnl_monitor_params`](config.md#actor-signal-and-pnl-monitor-configs):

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
| `NormalOutsideTradingHours`, `ReducePositionOutsideTradingHours` | Cancels working orders; places none. Outside the Strategy's [trading hours](config.md#trading-hours). |
| `Stopped` | Cancels only: no new passive orders, no IOC orders, resting orders canceled. |

Transitions:

- **Drawdown:** see [Drawdown thresholds](#drawdown-thresholds). PnL recovery
  alone does not return `ReducePosition` to `Normal`.
- **PnL mark invalid:** `Normal` -> `NormalPaused`, `ReducePosition` ->
  `ReducePositionPaused`.
- **PnL mark valid again:** the Strategy waits until it has stayed valid for
  `pnl_mark_resume_delay_seconds` (default 10; any invalid mark resets the
  wait), then returns to the prior active state and requotes.
  - This happens at the deadline itself, in replay and live alike: if no
    packet or clock tick runs a cycle then, one runs for it, with action
    trigger `pnl_mark_resume`.
- **Trading hours** (only with `trading_hours` set): when they close,
  `Normal` and `ReducePosition`, paused or not, move to
  `NormalOutsideTradingHours` and `ReducePositionOutsideTradingHours`. When
  they open, each returns to its active mode, or to its paused mode if the PnL
  mark has not been valid for the resume delay.
  - An operator setting `Normal` or `ReducePosition` outside them gets the
    outside variant at the next cycle; `Stopped` is unaffected.
  - Drawdown past `drawdown_reduce` outside them moves to
    `ReducePositionOutsideTradingHours`.
  - Like the PnL-mark resume, each boundary runs a cycle at its time, with
    action trigger `trading_hours`, unless a clock tick at the same time runs
    one first.
- **`Stopped` needs human review:** an operator must change the mode before
  the Strategy submits new orders.
- **Live starts in `Stopped`** unless `--initial-strategy-mode` says
  otherwise.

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
    Normal --> NormalOutsideTradingHours: trading hours close
    NormalPaused --> NormalOutsideTradingHours: trading hours close
    NormalOutsideTradingHours --> Normal: trading hours open
    ReducePosition --> ReducePositionOutsideTradingHours: trading hours close
    ReducePositionOutsideTradingHours --> ReducePosition: trading hours open
    Stopped --> Normal: manual reset
```

## Orders

The order manager owns every order a Strategy sends, the same way in live
trading, shadow trading, and simulation:

```text
Actor --OrderIntent--> risk gates --> OrderManager --OrderRequest--> venue
Actor <--ActorOrderEvent-- OrderManager <--OrderEvent-- venue
```

- **Two IDs per order.** Our internal order ID, such as
  `Strategy:s|Quoter:q|buy|2`, which venues never see, and the venue order ID
  from the venue's acknowledgement.
- **An order is pending until the venue answers:** `PendingSubmit`, then
  `Resting`, then `PendingCancel`, ending `Filled`, `Canceled`, `Rejected`, or
  `Expired`.
- **A modify is a cancel plus a new order** with its own internal order ID.
- **Repeated submit rejects throttle, then stop, a strategy.** Three on one
  side in 10 s block that side for 30 s. A run of one kind of reject on a
  side with nothing accepted stops the strategy: 3 local checks, 50
  expected, 25 unexpected, or 10 of unknown outcome. So do six rejects other
  than expected ones for one Actor and instrument in 10 s.

Every state and transition, one cancel in flight, modifies, and the full
reject policy: [Order Management](../order-management.md).
