# Actors

How Actors turn a fair-value Signal into orders: the pricing math, what each
parameter does, and how position and Strategy mode limit them. For strategy
authors tuning `Quoter` and `Aggressor` configs.

## Contents

- [Overview](#overview)
- [Fair Value](#fair-value)
- [Shared Parameters](#shared-parameters)
- [Edge And Position Skew](#edge-and-position-skew)
- [Limits And Strategy Mode](#limits-and-strategy-mode)
- [Quoter](#quoter)
  - [Submit vs maintenance edges](#submit-vs-maintenance-edges)
  - [Worked example](#worked-example)
  - [Price change modes](#price-change-modes)
  - [Levels (`num_levels` and `level_spacing`)](#levels-num_levels-and-level_spacing)
- [Aggressor](#aggressor)
- [Global Position](#global-position)
  - [LinearProjector](#linearprojector)
  - [Python Construction](#python-construction)
- [When Actors Reevaluate](#when-actors-reevaluate)

## Overview

A Strategy holds one or more Actors. Each Actor trades one instrument and
decides what orders it wants from:

- Fair value and its validity (its `valuation` Signal).
- Instrument position: the Strategy's position in the Actor's instrument
  (`instrument_position`). Actors on the same instrument share it.
- Global position (`global_position`), if the Actor sets a
  [global position projector](#global-position).
- Strategy mode (`mode`), which the
  [PnL monitor](strategies/README.md#pnl-monitor) changes on drawdown.
- The book and tick size of its instrument.
- Its own resting orders.

| | `Quoter` | `Aggressor` |
| --- | --- | --- |
| Sends | Limit orders, typically passive | IOC orders |
| Use when | You want to earn spread and provide liquidity | The signal is strong enough to cross the spread |
| Order logic | Submit, maintain, cancel, reprice | Fire or not; nothing rests |

Several Actors can share an instrument, for example Quoters at different sizes
and edges plus an Aggressor.

## Fair Value

Fair value is the Strategy's estimate of the base/quote exchange rate
(`fair_value = quote amount / 1 base`). It may come from:

- A manual constant (tests).
- A midpoint Signal.
- A fitted model over signal sampling features.
- A cross-venue blend.

If fair value is invalid, Actors place no orders. Python builds the same
Signal graph the Strategy config uses:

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

## Shared Parameters

Both Actor types take these. Quoter-only parameters are under
[Quoter](#quoter); global-position parameters under
[Global Position](#global-position).

| Parameter | Effect |
| --- | --- |
| `valuation` | The fair-value Signal. |
| `instrument` | The instrument traded. |
| `quantity` | Order size in base units (Quoter: resting size; Aggressor: maximum IOC size). Must be positive: position limits count in multiples of it. |
| `baseline_edge_bps` | Edge required when the instrument position is flat. |
| `iterations_max` | Position, in iterations, at which the side that would grow it stops. An Aggressor's skew also reaches full effect here. |
| `prop_skew_entry` | How much to widen the side that would increase the position (both sides when flat). |
| `prop_skew_exit` | How much to tighten the side that would reduce the position. |

A Quoter also takes `iterations_widen` and `prop_skew_entry_widen`; see
[Edge And Position Skew](#edge-and-position-skew). An Aggressor also takes
`iterations_max_with_inflights`; see [Aggressor](#aggressor).

## Edge And Position Skew

Both Actors compute a required edge per side the same way. Edge is how far
inside fair value the Actor must trade: below it to buy, above it to sell.

Position is measured in **iterations**: how many orders' worth is held.

```text
iterations = abs(instrument_position) / quantity

Quoter:     p = min(iterations / iterations_widen, 1)
            widen = prop_skew_entry_widen if iterations >= iterations_widen else 0
Aggressor:  p = min(iterations / iterations_max, 1)
            widen = 0

entry = +(prop_skew_entry * p + widen)    # the side that grows the position
exit  = -(prop_skew_exit * p)             # the side that shrinks it

                long (> 0)   short (< 0)   flat
skew_bid        entry        exit          entry
skew_ask        exit         entry         entry

bid_edge_bps = baseline_edge_bps * (1 + skew_bid + skew_global_bid)
ask_edge_bps = baseline_edge_bps * (1 + skew_ask + skew_global_ask)
```

- A Quoter's skew grows linearly up to `iterations_widen`. From there its entry
  side also takes the full `prop_skew_entry_widen` at once (optional, default
  0: no widening), quoting wider instead of stopping, until `iterations_max`
  stops it (see [Limits](#limits-and-strategy-mode)). It needs
  `iterations_max >= iterations_widen > 0`. With `iterations_widen == iterations_max` a
  Quoter skews and stops as it did with the old `max_position = iterations_max
  × quantity`.
- An Aggressor does not widen: its skew grows to `iterations_max` and it stops
  taking there.
- The `skew_global_*` terms apply only with a global position projector; see
  [Global Skew](#global-skew). Without one they are zero.
- With `prop_skew_*` between 0 and 1 (e.g. entry `0.2`, exit `0.1`, widen
  `0.5`), a Quoter at `iterations_widen` long asks for 1.7x baseline edge to buy
  more and 0.9x to sell.
- Iterations within 1e-9 of a threshold count as reaching it, so a position
  of exactly `n × quantity` is `n` iterations despite float rounding.
- The effect is a bias back toward flat: the Strategy's
  [objective](strategies/README.md#position-model) is to accumulate quote,
  with base as the risk being managed.

Edge converts to a price, rounded outward to the price grid (the tick size, or
a Quoter's `level_spacing`):

```text
bid_price = round_down_to_tick(fair_value * (1 - bid_edge_bps / 10,000))
ask_price = round_up_to_tick(fair_value * (1 + ask_edge_bps / 10,000))
```

Outward rounding protects requested edge: a bid rounded up would pay more than
intended, an ask rounded down would sell cheaper.

The edge of an existing price is measured as `(fair_value / price - 1) *
10,000` for a bid and `(price / fair_value - 1) * 10,000` for an ask.

## Limits And Strategy Mode

`iterations_max` (and `global_iterations_max`, if set) is a hard side limit:

- Long `iterations_max` or more: no bids/buys. A Quoter cancels any existing
  bid; it may still submit or maintain an ask, with the full exit skew.
- Short `iterations_max` or more: no asks/sells, symmetrically.
- For a Quoter the limit applies before the maintenance-edge check, so an
  order on the position-increasing side is canceled even if it still has
  enough edge. An Aggressor skips IOC orders on that side.
- The limit stops new entry orders; it does not shrink them. Orders already
  resting when the position crosses it can still fill, so a ladder of
  `num_levels` bids can take the position past `iterations_max` in one sweep.
- An Aggressor also counts its own unanswered IOCs against
  `iterations_max_with_inflights` (and `global_iterations_max_with_inflights`);
  see [Aggressor](#aggressor).

[Strategy mode](strategies/README.md#strategy-state-machine) gates both
Actor types:

- `Normal`: either side, subject to edge and the limits above.
- `ReducePosition`: only the side that reduces absolute `instrument_position`,
  sized to `min(quantity, abs(position))` so it does not overshoot flat. Flat
  means no new orders.
- `NormalPaused`, `ReducePositionPaused`, `Stopped`: no new orders; resting
  orders are canceled.

The Strategy also enforces `max_short_position` on top of Actor limits; see
[Position Model](strategies/README.md#position-model).

## Quoter

`Quoter` rests limit orders around fair value at the edges above and keeps them
while they stay good enough.

Quoter-only parameters:

| Parameter | Default | Effect |
| --- | --- | --- |
| `iterations_widen` | required | Position, in iterations, at which skew reaches full effect and the entry side starts to widen. At most `iterations_max`. |
| `prop_skew_entry_widen` | `0` | Extra widening of the entry side from `iterations_widen` on, applied in full at once. At `0` the entry side does not widen. |
| `prop_maintain` | required | Share of submit edge an existing order may lose before it is repriced wider. |
| `prop_improve` | `0` | Share of extra edge an existing order may have before it is repriced tighter. |
| `price_change_mode` | `cancel_and_submit` | How a reprice is sequenced; see [Price change modes](#price-change-modes). |
| `post_only` | `False` | Mark limit orders post-only at venues that support it. |
| `num_levels` | `1` | Orders rested per side. |
| `level_spacing` | tick size | Price grid for every order and distance between levels. A multiple of the tick size; required when `num_levels > 1`. |

```python
from algo_trading.strategy import Quoter

quoter = Quoter(
    valuation=fair_value,
    instrument="KURU.MONUSDC",
    quantity=1_000,
    iterations_widen=50,
    iterations_max=100,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)
```

### Submit vs maintenance edges

Fair value jitters around tick boundaries. Repricing every time the ideal price
moves a tick would churn cancels and submits, so a Quoter submits at one edge
and maintains within a band:

```text
submit_edge         = side_edge_bps                       (from skew above)
cancel_outward_edge = side_edge_bps * (1 - prop_maintain)
cancel_inward_edge  = side_edge_bps * (1 + prop_improve)
```

An existing order is repriced when any of these holds:

- Its edge is below `cancel_outward_edge` (fair value moved against it):
  replace with a wider order.
- Its edge is above `cancel_inward_edge` and the new submit price is tighter
  (fair value moved toward it): replace with a tighter order.
- It is larger than the desired quantity, for example after `ReducePosition`
  clips the size.

Otherwise it stays, edges inclusive.

### Worked example

The Quoter above, with fair value `5.00`, tick `0.0001`, and the Strategy long
50,000 (`p = 0.5`):

| | Bid | Ask |
| --- | --- | --- |
| Skew | `+0.5` (entry) | `-0.25` (exit) |
| Edge | `2 * (1 + 0.5 * 0.5) = 2.5` bps | `2 * (1 - 0.5 * 0.25) = 1.75` bps |
| Raw price | `4.99875` | `5.000875` |
| Rounded outward | `4.9987` | `5.0009` |
| Maintain band | `1.75` to `2.5` bps | `1.225` to `1.75` bps |

- The bid is kept until fair value falls below about `4.99957`, where its edge
  drops under 1.75 bps; then it is repriced lower.
- With `prop_improve = 0`, it is repriced higher as soon as fair value reaches
  about `5.00005`, where the submit price rounds to `4.9988`.
- Being long, the Quoter bids further away and offers closer: it leans toward
  selling back to flat.

### Price change modes

`price_change_mode` sequences a reprice:

| Mode | Behavior |
| --- | --- |
| `cancel_then_submit` | Cancel the old order; submit the new one once the cancel is accepted. |
| `cancel_and_submit` | Send the cancel and the new order together. |
| `submit_then_cancel` | Submit the new order first, keeping the old one live and sending no other replacement while it is pending; once it is accepted, cancel stale same-side orders by internal order ID. |
| `modify` | One request cancels the old order and submits the new price and size as a new order. Until the venue answers, the old order cannot be cancelled or modified again. Only on a venue with a native modify. |

Only Crystal, Perpl, and the simulator have a native modify; startup rejects a
`modify` Quoter on any other venue (see
[Order Management](order-management.md#modifies)).

### Levels (`num_levels` and `level_spacing`)

With `level_spacing` set, every price the Quoter places is a multiple of it.
With `num_levels = 1` that only changes the rounding grid.

With `num_levels > 1` the Quoter rests a ladder on each side. The innermost
level is the usual price rounded outward to the grid; each further level is one
`level_spacing` wider:

```text
bid_levels = [bid_inner, bid_inner - level_spacing, ..., bid_inner - (num_levels - 1) * level_spacing]
ask_levels = [ask_inner, ask_inner + level_spacing, ..., ask_inner + (num_levels - 1) * level_spacing]
```

The maintenance band applies to the innermost resting order; while it holds,
the ladder holds. A ladder keeps `num_levels` or `num_levels - 1` orders, so
fair value moving back and forth by one level does not keep canceling and
resubmitting the outermost (usually least valuable) order:

- Moving out (innermost order lost too much edge): cancel the innermost order;
  the new levels usually already rest. If `num_levels - 1` orders remain,
  submit nothing outside; if fewer, submit outer levels back up to
  `num_levels - 1`.
- Moving in (innermost order has more edge than `prop_improve` allows and a
  tighter level is available): submit the new inner level. From a full ladder,
  also cancel the order now outside the outermost level.
- A fill at the inside: the next order becomes innermost if it is inside the
  band; otherwise the Quoter refills the inside.
- A side with no order on the ladder, such as the first quote, is built to
  `num_levels`.

Other rules:

- In `ReducePosition` every level rests `min(quantity, abs(position))`. The
  ladder as a whole can exceed the position, risking an overfill; levels at
  separate prices rarely all fill, so the ladder is left intact rather than
  split.
- `cancel_then_submit` submits only once no cancel on that side is in flight;
  `submit_then_cancel` cancels only once every level rests.
- On a venue that can cancel an order only once it is accepted
  (`can_cancel_pending_submit = false`), a side with a pending submit submits
  no new levels until that order is accepted, so a fast move cannot stack a
  ladder per update; the ladder follows about one acceptance later.
  `submit_then_cancel` waits for any pending submit on every venue.
- `modify` is not supported with more than one level: a modify names a side,
  not the order at one end of the ladder.

A common setup is two Quoters on one instrument: a tight one with
`num_levels = 1`, and a depth one with several levels on a wider
`level_spacing`. The depth Quoter moves only when its innermost level changes
grid level, so it sends far fewer cancels and submits.

```python
depth_quoter = Quoter(
    valuation=fair_value,
    instrument="KURU.MONUSDC",
    quantity=1_000,
    iterations_widen=50,
    iterations_max=100,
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

`Aggressor` sends IOC orders when the book trades far enough through fair
value. It never leaves resting liquidity, so it takes only the
[shared parameters](#shared-parameters) (plus global-position ones) and
`iterations_max_with_inflights` (default `iterations_max`, at least
`iterations_max`), not `prop_maintain`, `prop_improve`, `price_change_mode`, or
`post_only`.

Using the skewed edges from [Edge And Position Skew](#edge-and-position-skew):

```text
aggressor_buy_price  = fair_value * (1 - bid_edge_bps / 10,000)   (max buy price)
aggressor_sell_price = fair_value * (1 + ask_edge_bps / 10,000)   (min sell price)
```

- If `aggressor_buy_price >= best ask`: IOC buy at `aggressor_buy_price`.
- If `aggressor_sell_price <= best bid`: IOC sell at `aggressor_sell_price`.
- Otherwise do nothing.
- IOC quantity is `quantity` capped at the best level's quantity.
- IOCs it has sent and the venue has not answered can still fill
  (`ActorContext::in_flight_ioc`, the unfilled quantity per side). The side
  that grows the position stops when the filled position reaches
  `iterations_max`, or when the filled position plus that side's in-flight
  quantity reaches `iterations_max_with_inflights`, and likewise for
  `global_iterations_max` and `global_iterations_max_with_inflights`. Both
  default to their `iterations_max`, so by default a burst of IOCs sent before
  the first fill arrives cannot carry the position past the limit. Set them
  higher for a buffer: IOCs often miss, and counting all of them as filled at
  the limit can stop entering long before the position is near it. Skew uses
  the filled position, with `iterations_max` as its full-effect point.
- In `ReducePosition`, in-flight IOCs count in full toward the size allowed,
  whatever `iterations_max_with_inflights` is, so they cannot carry the
  position past flat. One that misses only delays the rest of the reduction
  until it is answered.
- Only the Aggressor's own IOCs count. Another Actor trading the same
  instrument, an Aggressor or a Quoter, does not see them, though they share
  the position. An IOC stays in flight until the venue answers it (a fill,
  expiry or reject), so a venue adapter that never answers one would keep that
  side stopped.

```python
from algo_trading.strategy import Aggressor

aggressor = Aggressor(
    valuation=fair_value,
    instrument="KURU.MONUSDC",
    quantity=1_000,
    iterations_max=100,
    baseline_edge_bps=1,
    prop_skew_entry=0.3,
    prop_skew_exit=0.15,
)
```

## Global Position

A multi-instrument Strategy may want each Actor to react to total inventory,
not just its own instrument's. A `GlobalPositionProjector` reads the positions
of all instruments and expresses them as an equivalent position in each
configured instrument.

It is optional. Without `global_position_projector`, an Actor uses only
`instrument_position`. Setting any other global-position parameter without a
projector fails config validation.

| Parameter | Effect |
| --- | --- |
| `global_position_projector` | The projector (object or id). |
| `global_position_projector_output_index` | Which projector output is this Actor's global position. Inferred when the projector is passed as an object. |
| `global_iterations_max` | Global position, in iterations of this Actor's `quantity`, at which the side that grows it stops, in addition to `iterations_max`. An Aggressor's global skew also reaches full effect here. |
| `global_iterations_max_with_inflights` | Aggressor only, default `global_iterations_max`: the global position plus this Actor's in-flight IOCs on the side that grows it stops that side here. At least `global_iterations_max`. |
| `global_iterations_widen` | Quoter only: where global skew reaches full effect and the global widen starts. Needs `global_iterations_max >= global_iterations_widen > 0`. |
| `prop_skew_global_entry` | Widen the side that increases global position. |
| `prop_skew_global_exit` | Tighten the side that reduces global position. |
| `prop_skew_global_entry_widen` | Quoter only, default `0`: extra widening of that side from `global_iterations_widen` on. |

### Global Skew

```text
global_position = global_position_projector.get(global_position_projector_output_index)
global_iterations = abs(global_position) / quantity
```

`skew_global_bid` and `skew_global_ask` follow the same rules as local skew,
with `global_iterations_widen`, `global_iterations_max`, `prop_skew_global_entry`,
`prop_skew_global_exit`, and `prop_skew_global_entry_widen`, and the sign of
`global_position`. The two terms are independent: a long instrument position
and a short global position put the local entry skew on the bid and the
global entry skew on the ask, and either limit can stop a side. Both terms are added into the edge formula in
[Edge And Position Skew](#edge-and-position-skew). When trading several
instruments, global skew is usually larger than local skew.

### LinearProjector

`LinearProjector` assigns a linear weight to each instrument:

- `instruments`: instrument ids.
- `weights`: conversion weights, same length as `instruments`.

```text
weighted_position      = dot(weights, positions)
projected_position[i]  = weighted_position / weights[i]
```

Example: a Strategy trades MON and a hypothetical `BIGMON` worth 100 MON.

```python
from algo_trading.strategy import LinearProjector

global_position_projector = LinearProjector(
    instruments=["KURU.MONUSDC", "EXCH.BIGMONUSD"],
    weights=[1, 100],
)
```

With positions `+1000 MON` and `-9 BIGMON`: `weighted_position = 1000 * 1 +
-9 * 100 = 100`, so the projected positions are `[100, 1]`.

Projectors have deterministic keys, computed by the Python helpers from their
inputs the same way Signal keys are, so equivalent configs share a key.

### Python Construction

Pass the projector object to each Actor and the helper infers
`global_position_projector_output_index` from the Actor's instrument. Quoters
and Aggressors take the same parameters. The
[two-instrument example](strategies/README.md#example-two-instruments) shows a
full Strategy.

If an Actor references the projector by id string, set the index explicitly:

```python
kuru_quoter = Quoter(
    valuation=fair_value,
    instrument="KURU.MONUSDC",
    quantity=1_000,
    iterations_widen=50,
    iterations_max=100,
    baseline_edge_bps=3,
    prop_skew_entry=0.1,
    prop_skew_exit=0,
    prop_maintain=0.1,
    global_iterations_widen=5,
    global_iterations_max=10,
    prop_skew_global_entry=0.2,
    prop_skew_global_exit=0.1,
    global_position_projector=global_position_projector.id,
    global_position_projector_output_index=0,
)
```

## When Actors Reevaluate

- When their fair value changes or becomes invalid.
- On any fill in the Strategy: the Strategy updates instrument positions and
  global position projectors, then wakes every Actor through the same path as a
  fair-value update. The Actor that owns the filled order also gets its
  order-event callback.
- On events applied to their own orders; see
  [Order Management](order-management.md#what-actors-see).

A fill can therefore change local and global skew without fair value moving: a
Quoter may reprice at the new skew, cancel a side that is no longer allowed, or
refill a side that was fully filled. Partial fills also wake Actors; what they
do depends on the remaining order, target quantity, limits, and maintenance
edge.

Actors and their Signals are combined into a config by
[`Strategy`](strategies/README.md).
