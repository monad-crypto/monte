# Actors

Actors turn signal-derived fair value into orders.

## Contents

- [Overview](#overview)
- [Fair Value](#fair-value)
- [Quoter](#quoter)
  - [Base edge (`baseline_edge_bps`)](#base-edge-baseline_edge_bps)
  - [Position skew (`prop_skew_entry` and `prop_skew_exit`)](#position-skew-prop_skew_entry-and-prop_skew_exit)
  - [Position limits](#position-limits)
  - [Submit vs maintenance edges](#submit-vs-maintenance-edges)
  - [Levels (`num_levels` and `level_spacing`)](#levels-num_levels-and-level_spacing)
- [Aggressor](#aggressor)
  - [Position skew (`prop_skew_entry` and `prop_skew_exit`)](#position-skew-prop_skew_entry-and-prop_skew_exit-1)
- [Global Position](#global-position)
  - [LinearProjector](#linearprojector)
  - [Python Construction](#python-construction)
  - [Global Skew](#global-skew)
- [Inventory And Risk](#inventory-and-risk)

## Overview

A Strategy may have multiple Actors. An Actor is an execution component that
reads shared Strategy-level state and decides whether to place orders.

Each Actor reads:

- Instrument position: the Strategy's position in the Actor's instrument
  (`instrument_position`).
- Global position, if the Actor sets a global position projector
  (`global_position`).
- Strategy mode (`mode`), which the PnL monitor changes on drawdown.
- Fair value and fair value validity.
- The book and tick size of the Actor's instrument.
- The Actor's own resting orders.

There are two kinds of Actors:

- A `Quoter` sends limit orders, typically passive.
- An `Aggressor` sends IOC orders.

Actors on the same instrument share its instrument position.
A fill updates that position and any global position projectors.
The Strategy then wakes all actors.
Actors on other instruments use their own local positions and optional projected positions.

Quoters and Aggressors differ in how they express desired trades:

- Quoters place resting passive orders and therefore need submit, cancel, and
  maintain logic.
- Aggressors place immediate-or-cancel orders and therefore have no concept of
  maintaining an existing order.

## Fair Value

Fair value is the strategy estimate of the exchange rate between base and quote:

```text
fair_value = quote amount / 1 base
```

Fair value may come from:

- a manual constant for tests.
- a midpoint signal.
- a fitted model over signal sampling features.
- a cross-venue blend.

The valuation must also be valid. If fair value is invalid, actors should
not place orders.

Python helpers can construct the same Signal graph used by strategy configs:

```python
from algo_trading.signals import LinearCombination, Midpoint, PriceForSize

coinbase_depth = PriceForSize(
    instrument="COINBASE.MONUSD",
    target_qty=10_000,
    metric="mean",
)
okx_midpoint = Midpoint(instrument="OKX.MONUSDT")

fair_value = LinearCombination(
    weights=[0.8, 0.2],
    signals=[coinbase_depth, okx_midpoint],
)
```

## Quoter

`Quoter` places passive limit orders around fair value. It uses edge and
inventory controls to decide when to submit, maintain, or cancel orders.

Use a quoter when you want to earn spread and provide liquidity.

Multiple Quoters can place orders at different sizes and edges.

The first part of this section describes Quoter pricing using only the
position in the instrument being quoted. Multi-instrument strategies can add a
global position adjustment on top of this local skew; that is described in
[Global Position](#global-position).

Each Quoter has these parameters:

- quantity
- baseline_edge_bps
- max_position
- prop_skew_entry
- prop_skew_exit
- prop_maintain
- prop_improve
- price_change_mode
- post_only
- num_levels
- level_spacing

Parameter meanings:

- `quantity` is the passive order size in base units.
- `baseline_edge_bps` is the edge the Quoter asks for when the Strategy is flat.
- `max_position` is the inventory scale over which skew reaches its maximum
  effect. It is also a hard side limit: once `instrument_position >= max_position`,
  the Actor will not submit or maintain bids/buys; once
  `instrument_position <= -max_position`, it will not submit or maintain
  asks/sells.
- `prop_skew_entry` controls how much the Quoter widens the side that would
  increase position.
- `prop_skew_exit` controls how much the Quoter tightens the side that would
  reduce position.
- `prop_maintain` controls how much edge the Strategy is willing to give up
  before canceling an existing passive order.
- `prop_improve` defaults to `0`. It controls how much extra edge the Strategy
  will tolerate before canceling an existing passive order to replace it with a
  tighter quote.
- `price_change_mode` defaults to `cancel_and_submit`. It controls how a Quoter
  sequences reprices: `cancel_then_submit` waits for the old order to cancel,
  `cancel_and_submit` sends the cancel and replacement together,
  `submit_then_cancel` waits for the replacement to be accepted before canceling
  the stale order, and `modify` replaces the order: one request cancels it and
  submits the new price and size as a new order. Crystal and the simulator send
  it as one native modify; Kuru and KURU2 send the cancel and submit, in one
  atomic batch when the new order is post-only. Until the venue answers, the
  old order cannot be cancelled or modified again. See
  [Order Management](order-management.md#modifies).
- `post_only` defaults to `False`. When set to `True`, submitted limit orders
  are marked post-only at venues that support it.
- `num_levels` defaults to `1`: how many orders the Quoter rests on each side.
- `level_spacing` defaults to the tick size: the price grid the Quoter's orders
  sit on, and the distance between its levels. It must be a multiple of the
  instrument's tick size, and is required when `num_levels` is greater than 1.
  See [Levels](#levels-num_levels-and-level_spacing).

With the `fair_value` Signal above, a passive quote layer can be constructed as:

```python
from algo_trading.strategy import Quoter

quoter = Quoter(
    valuation=fair_value,
    instrument="KURU.MONUSDC",
    quantity=1_000,
    max_position=100_000,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)
```

### Base edge (`baseline_edge_bps`)

```text
raw_bid_price = fair_value * (1 - baseline_edge_bps / 10,000)
raw_ask_price = fair_value * (1 + baseline_edge_bps / 10,000)
```

Prices are rounded outward to the nearest valid tick:

```text
bid_price = round_down_to_tick(raw_bid_price)
ask_price = round_up_to_tick(raw_ask_price)
```

### Position skew (`prop_skew_entry` and `prop_skew_exit`)

Assume `prop_skew_entry` and `prop_skew_exit` are each between 0 and 1. For example, `prop_skew_entry = 0.2`, `prop_skew_exit = 0.1`.

For each Quoter:

```text
prop_of_max_position = clamp(instrument_position / max_position, -1, 1)
abs_prop_of_max_position = abs(prop_of_max_position)
```

When the Strategy is long, bids would increase the position and asks would
reduce it. Accordingly, we should increase the bid edge and decrease the ask
edge:

```text
if instrument_position > 0:
    prop_skew_bid = prop_skew_entry
    prop_skew_ask = -prop_skew_exit
```

When the Strategy is short, asks increase the position and bids reduce it, so we should decrease the bid edge and increase the ask edge:

```
elif instrument_position < 0:
    prop_skew_bid = -prop_skew_exit
    prop_skew_ask = prop_skew_entry
```

When the Strategy is flat, both sides increase the position:

```
else:
    prop_skew_bid = prop_skew_entry
    prop_skew_ask = prop_skew_entry
```

Then
```
bid_edge_bps = baseline_edge_bps * (1 + abs_prop_of_max_position * prop_skew_bid)
ask_edge_bps = baseline_edge_bps * (1 + abs_prop_of_max_position * prop_skew_ask)
```

The Quoter then generates one bid and one ask:

```text
raw_bid_price = fair_value * (1 - bid_edge_bps / 10,000)
raw_ask_price = fair_value * (1 + ask_edge_bps / 10,000)
```

Prices are rounded outward to the nearest valid tick:

```text
bid_price = round_down_to_tick(raw_bid_price)
ask_price = round_up_to_tick(raw_ask_price)
```

Outward rounding protects requested edge. A bid rounded upward pays more than
intended. An ask rounded downward sells cheaper than intended.

### Position limits

`max_position` gates the side that would increase inventory. In `Normal` mode:

- If `instrument_position >= max_position`, a Quoter cancels any existing bid and
  will not submit a new bid. It may still submit or maintain an ask.
- If `instrument_position <= -max_position`, a Quoter cancels any existing ask and
  will not submit a new ask. It may still submit or maintain a bid.

This limit applies before the maintenance-edge check. A passive order on the
position-increasing side is canceled even if it still has enough edge to
maintain.

### Submit vs maintenance edges

Fair value can move slightly around tick boundaries. If the bot cancels and
submits a new order every time the ideal submit price changes by one tick, it
can create excessive churn.

To avoid this, Quoters use separate submit and maintain thresholds:

```text
bid_submit_edge_bps = bid_edge_bps
ask_submit_edge_bps = ask_edge_bps

bid_cancel_outward_edge_bps = bid_edge_bps * (1 - prop_maintain)
ask_cancel_outward_edge_bps = ask_edge_bps * (1 - prop_maintain)

bid_cancel_inward_edge_bps = bid_edge_bps * (1 + prop_improve)
ask_cancel_inward_edge_bps = ask_edge_bps * (1 + prop_improve)
```

New orders are submitted at the submit edge. Existing orders are kept as long as
their edge remains between the cancel_outward edge and the cancel_inward edge,
inclusive. (If the edge of this order drops below the cancel_outward edge, we
should cancel and submit a wider order. If the edge of this order goes above the
cancel_inward edge and the new submit price is tighter, we should cancel and
submit a tighter order.) An existing order larger than the desired quantity,
for example after `ReducePosition` clips it, is also repriced.

For example, an existing bid can be maintained if it is not too high or too low
relative to fair value. If it is too high relative to fair value, we'll cancel
and put a new, lower bid. If it is too low relative to fair value, we'll cancel
and put a new, higher bid.

`price_change_mode` controls the sequencing once a reprice is needed. In
`submit_then_cancel` mode, the Quoter submits the replacement first. While that
replacement is pending, it keeps the stale order live and does not send another
replacement. Once the replacement is accepted, it cancels stale same-side orders
by internal order ID.

The maintenance range reduces cancel and replacement requests.

### Levels (`num_levels` and `level_spacing`)

With `level_spacing` set, every price the Quoter places is a multiple of it.
With `num_levels = 1` that only changes the rounding: the bid rounds down, and
the ask up, to a multiple of `level_spacing` instead of a tick.

With `num_levels > 1` the Quoter rests a ladder on each side. The innermost
level is the usual price rounded outward to the grid, and each further level is
one `level_spacing` wider:

```text
bid_levels = [bid_inner, bid_inner - level_spacing, ..., bid_inner - (num_levels - 1) * level_spacing]
ask_levels = [ask_inner, ask_inner + level_spacing, ..., ask_inner + (num_levels - 1) * level_spacing]
```

The maintenance rules above apply to the innermost resting order. While it
stays inside the band, the ladder holds.

A ladder holds `num_levels` or `num_levels - 1` orders, so that fair value
moving back and forth by one level does not keep canceling and resubmitting the
outermost order, which is usually the least valuable one:

- When the innermost order no longer has enough edge, the ladder moves out. The
  orders at the new levels usually already rest, so the Quoter cancels the
  innermost order. If `num_levels - 1` orders are left, it submits nothing on
  the outside; if fewer are left, it submits outer levels to get back to
  `num_levels - 1`.
- When the innermost order has more edge than `prop_improve` allows and a
  tighter level is available, the ladder moves in: the Quoter submits the new
  inner level. From `num_levels - 1` orders that is all it does; from a full
  ladder it also cancels the order left outside the outermost level.
- A fill at the inside is treated the same way: the next order becomes the
  innermost if it is inside the band, otherwise the Quoter refills the inside.
- A side with no order on the ladder, such as the first quote, is built to
  `num_levels`.

In `ReducePosition` every level rests `min(quantity, abs(position))`, the same
size a single-level Quoter would rest. The ladder as a whole can therefore
exceed the position being reduced, which risks overfilling it; levels at
separate prices rarely all fill, so the ladder is left intact rather than
split across levels.

`price_change_mode` sequences the cancels and submits of a ladder move:
`cancel_then_submit` submits only once no cancel on that side is in flight, and
`submit_then_cancel` cancels only once every level rests. `modify` is not
supported with more than one level, because a modify names a side, not the
order at one end of the ladder.

A common setup is two Quoters on one instrument: one with `num_levels = 1` that
quotes tightly, and one with several levels on a wider `level_spacing` that
provides depth. Because the depth Quoter only moves when its innermost level
changes grid level, it sends far fewer cancels and submits.

```python
depth_quoter = Quoter(
    valuation=fair_value,
    instrument="KURU.MONUSDC",
    quantity=1_000,
    max_position=100_000,
    baseline_edge_bps=4,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.5,
    prop_improve=1,
    num_levels=3,
    level_spacing=0.00001,
)
```

## Aggressor

`Aggressor` sends immediate-or-cancel orders when observed market prices are
far enough from fair value.

Use an aggressor when the signal is strong enough to cross the spread.

Aggressors never leave resting liquidity on the book. If an Aggressor sends an
order, the order should execute immediately against available liquidity or
cancel the unfilled remainder.

An Aggressor shares the Quoter's size and skew parameters.
It does not use passive-order controls such as `prop_maintain`, `prop_improve`,
`price_change_mode`, or `post_only`:

- `quantity` is the maximum IOC size in base units.
- `baseline_edge_bps` is the edge required when the Strategy is flat.
- `max_position` is the inventory scale over which skew reaches its maximum
  effect. It is also a hard side limit: once `instrument_position >= max_position`,
  the Aggressor will not submit IOC buys; once
  `instrument_position <= -max_position`, it will not submit IOC sells.
- `prop_skew_entry` controls how much the Aggressor widens the requirement for
  trades that increase position.
- `prop_skew_exit` controls how much the Aggressor tightens the requirement for
  trades that reduce position.

```python
from algo_trading.strategy import Aggressor

aggressor = Aggressor(
    valuation=fair_value,
    instrument="KURU.MONUSDC",
    quantity=1_000,
    max_position=100_000,
    baseline_edge_bps=1,
    prop_skew_entry=0.3,
    prop_skew_exit=0.15,
)
```

### Position skew (`prop_skew_entry` and `prop_skew_exit`)

Aggressors use the same position-skew calculation as Quoters. As before:

```
bid_edge_bps = baseline_edge_bps * (1 + abs_prop_of_max_position * prop_skew_bid)
ask_edge_bps = baseline_edge_bps * (1 + abs_prop_of_max_position * prop_skew_ask)
```

Then:

```text
required_buy_edge_bps = bid_edge_bps
required_sell_edge_bps = ask_edge_bps
```

The Aggressor converts the required edge into maximum buy and minimum sell
prices:

```text
aggressor_buy_price = fair_value * (1 - required_buy_edge_bps / 10,000)
aggressor_sell_price = fair_value * (1 + required_sell_edge_bps / 10,000)
```

The Aggressor then compares those prices to executable book liquidity:

- If `aggressor_buy_price` is greater than or equal to the best ask price,
  send an IOC buy at `aggressor_buy_price`.
- If `aggressor_sell_price` is less than or equal to the best bid price, send
  an IOC sell at `aggressor_sell_price`.
- If neither condition is true, do nothing.

The IOC quantity is `quantity` capped at the best level's quantity.

Aggressors must respect Strategy state:

- In `Normal`, an Aggressor may buy or sell if the edge requirement is met and
  the side would not increase an already-at-limit position.
- In `ReducePosition`, an Aggressor may only trade in the direction that reduces
  absolute `instrument_position`.
- In `Stopped` or a paused mode, an Aggressor sends no new orders.

## Global Position

Multi-instrument strategies may want each Actor to react to total strategy
inventory, not only the position in the instrument that Actor trades. A
`GlobalPositionProjector` listens to the positions for all instruments in the
Strategy and summarizes them as equivalent positions in the configured
instrument set.

Global position adjustment is optional. If an Actor does not set
`global_position_projector`, it uses only its local `instrument_position`. If an
Actor sets any global-position parameter, it must also set
`global_position_projector`; config validation raises an error otherwise.

Actors support these optional global-position parameters:

- `max_global_position`
- `prop_skew_global_entry`
- `prop_skew_global_exit`
- `global_position_projector`
- `global_position_projector_output_index`

`max_global_position` is also a hard side limit on the Actor's projected global
position. In `Normal` mode, once `global_position >= max_global_position`, the
Actor will not submit or maintain bids/buys; once
`global_position <= -max_global_position`, it will not submit or maintain
asks/sells. This applies in addition to the local `max_position` limit. For
Quoters, the global cap is checked before the maintenance-edge check, so passive
orders on the global-position-increasing side are canceled even if they still
have enough edge to maintain. Aggressors skip IOC orders on the
global-position-increasing side.

GlobalPositionProjectors have keys, similar to Signals. Python helpers compute
the key deterministically based on the inputs, similar to how Signal keys are
computed.

### LinearProjector

The codebase ships with `LinearProjector`, a simple `GlobalPositionProjector`
that assigns linear weights to each instrument.

`LinearProjector` takes:

- `instruments`, an array of instrument ids.
- `weights`, an array of conversion weights with the same length as
  `instruments`.

The weighted position is:

```text
weighted_position = dot(weights, positions)
```

The projected position for each instrument is:

```text
projected_position[i] = weighted_position / weights[i]
```

For example, suppose a strategy trades `MON` and a hypothetical `BIGMON`, where
`BIGMON` is worth `100 MON`:

```python
from algo_trading.strategy import LinearProjector

global_position_projector = LinearProjector(
    instruments=["KURU.MONUSDC", "EXCH.BIGMONUSD"],
    weights=[1, 100],
)
```

If the positions are `+1000 MON` and `-9 BIGMON`, then:

```text
weighted_position = 1000 * 1 + -9 * 100
weighted_position = 100

projected_positions = [100 / 1, 100 / 100]
projected_positions = [100, 1]
```

The Python object constructs a deterministic key using the same general
approach as Signals, so equivalent projector configs produce the same key.

### Python Construction

When a `LinearProjector` object is passed directly to an Actor, the Python
helper infers `global_position_projector_output_index` from the Actor's
instrument:

```python
from algo_trading.signals import Midpoint
from algo_trading.strategy import LinearProjector, Quoter

KURU_INSTRUMENT = "KURU.MONUSDC"
PERPL_INSTRUMENT = "PERPL.MONAUSDP"

fair_value = Midpoint("COINBASE.MONUSD")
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
}

kuru_quoter = Quoter(
    instrument=KURU_INSTRUMENT,
    baseline_edge_bps=3,
    **common_quoter_params,
)

perpl_quoter = Quoter(
    instrument=PERPL_INSTRUMENT,
    baseline_edge_bps=5,
    **common_quoter_params,
)
```

If the Actor references a projector by id string instead of by Python object,
the output index must be provided explicitly:

```python
kuru_quoter = Quoter(
    valuation=fair_value,
    instrument=KURU_INSTRUMENT,
    quantity=1_000,
    max_position=100_000,
    baseline_edge_bps=3,
    prop_skew_entry=0.1,
    prop_skew_exit=0,
    prop_maintain=0.1,
    max_global_position=10_000,
    prop_skew_global_entry=0.2,
    prop_skew_global_exit=0.1,
    global_position_projector=global_position_projector.id,
    global_position_projector_output_index=0,
)
```

Aggressors take the same global-position parameters as Quoters:

```python
from algo_trading.strategy import Aggressor

perpl_aggressor = Aggressor(
    valuation=fair_value,
    instrument=PERPL_INSTRUMENT,
    quantity=1_000,
    max_position=100_000,
    baseline_edge_bps=5,
    prop_skew_entry=0.1,
    prop_skew_exit=0,
    max_global_position=10_000,
    prop_skew_global_entry=0.2,
    prop_skew_global_exit=0.1,
    global_position_projector=global_position_projector,
)
```

### Global Skew

When an Actor has a global projector, it reads its global position from the
projector output:

```text
global_position = global_position_projector.get(global_position_projector_output_index)
prop_of_max_global_position = clamp(global_position / max_global_position, -1, 1)
abs_prop_of_max_global_position = abs(prop_of_max_global_position)
```

The global skew uses the same entry and exit convention as local position skew.
When the Strategy is globally long, bids increase global position and asks
reduce it:

```text
if prop_of_max_global_position > 0:
    prop_skew_global_bid = prop_skew_global_entry
    prop_skew_global_ask = -prop_skew_global_exit
```

When the Strategy is globally short, bids reduce global position and asks
increase it:

```text
elif prop_of_max_global_position < 0:
    prop_skew_global_bid = -prop_skew_global_exit
    prop_skew_global_ask = prop_skew_global_entry
```

When the Strategy is globally flat, both sides increase global position:

```text
else:
    prop_skew_global_bid = prop_skew_global_entry
    prop_skew_global_ask = prop_skew_global_entry
```

The Actor then combines local and global skew into the final bid and ask edges:

```text
bid_edge_bps = baseline_edge_bps * (
    1
    + abs_prop_of_max_position * prop_skew_bid
    + abs_prop_of_max_global_position * prop_skew_global_bid
)

ask_edge_bps = baseline_edge_bps * (
    1
    + abs_prop_of_max_position * prop_skew_ask
    + abs_prop_of_max_global_position * prop_skew_global_ask
)
```

Usually, if a strategy is trading multiple instruments, the global position
skew will have a larger magnitude than the local (instrument-specific)
position skew.


## Inventory And Risk

Actors share strategy state, and Actors on the same instrument share its
instrument position. A fill from one Actor affects the skew and risk limits
seen by the other Actors on that instrument, and by any Actor that uses a
global position projector.

The [`Strategy`](strategies/README.md) helper derives top-level `signals` and
`feeds` from the Actor dependencies for the Rust runtime config:

```python
from algo_trading.strategy import Strategy

strategy = Strategy(
    actors=[quoter, aggressor],
    starting_position=0,
    max_short_position=500_000,
    pnl_monitor_params={
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1_500,
    },
)
```

Actors reevaluate their desired orders whenever their fair value changes or
becomes invalid. Fills also wake Actors. When any instrument in the Strategy
receives a fill, the Strategy first updates its instrument positions and global
position projectors, then wakes every Actor through the same logic used for a
fair-value update. The Actor that owns the filled order also receives its
order-event callback.

This matters because a fill can change local and global position skew even when
fair value has not moved. A Quoter may cancel and resubmit at a new skewed price,
cancel because a side is no longer allowed, or submit a replacement after one
side has been fully filled. Partial fills also wake Actors; the resulting action
depends on the current remaining order, target quantity, position limits, and
maintenance edge.
