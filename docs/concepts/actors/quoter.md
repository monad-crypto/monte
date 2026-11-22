# Quoter

- **A Quoter rests limit orders around fair value** and keeps each one while
  its edge stays inside a band, so small fair-value moves do not churn cancels
  and submits.
- **An order is repriced** when its edge drops below
  `side_edge * (1 - prop_maintain)`, when its edge exceeds
  `side_edge * (1 + prop_improve)` and a tighter price is available, or when
  it is larger than the desired size.
- **Between `iterations_widen` and `iterations_max` it keeps quoting the entry
  side, but wider** by `prop_skew_entry_widen` (default `0`: no widening). At
  `iterations_max` that side stops.
- **`price_change_mode` sequences a reprice** (default `cancel_and_submit`).
  `modify` needs a venue with a native modify (Crystal, Perpl, the simulator)
  and a single level.
- **`num_levels > 1` rests a ladder** spaced by `level_spacing`. The band
  applies to the innermost order; while it holds, the ladder holds.

Read [Actors](README.md) first for fair value, edge, skew, and limits.
Related: [Aggressor](aggressor.md), [Global Position](global-position.md).

## Contents

- [Parameters](#parameters)
- [Widening](#widening)
- [Submit vs maintenance edges](#submit-vs-maintenance-edges)
- [Worked example](#worked-example)
- [Price change modes](#price-change-modes)
- [Levels](#levels)

## Parameters

On top of the [shared parameters](README.md#shared-parameters):

| Parameter | Default | Effect |
| --- | --- | --- |
| `iterations_widen` | required | Position, in iterations, at which skew reaches full effect and the entry side starts to widen. At most `iterations_max`. |
| `prop_skew_entry_widen` | `0` | Extra widening of the entry side from `iterations_widen` on, applied in full at once. |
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
    instrument="KURU2.MONUSDC",
    quantity=1_000,
    iterations_widen=50,
    iterations_max=100,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)
```

## Widening

Between `iterations_widen` and `iterations_max` a Quoter keeps quoting its
entry side, but wider:

- Skew grows linearly up to `iterations_widen`, as in
  [Edge And Position Skew](README.md#edge-and-position-skew).
- From `iterations_widen`, the entry side also takes the full
  `prop_skew_entry_widen` at once. At the default `0` it does not widen.
- At `iterations_max` the entry side stops.
- Requires `iterations_max >= iterations_widen > 0`. With the two equal, the
  Quoter skews and stops as the old `max_position = iterations_max × quantity`
  did.

## Submit vs maintenance edges

Fair value jitters around tick boundaries. Repricing every time the ideal
price moves a tick would churn cancels and submits, so a Quoter submits at one
edge and keeps an order while it stays within a band:

```text
submit_edge         = side_edge_bps                       (from skew)
cancel_outward_edge = side_edge_bps * (1 - prop_maintain)
cancel_inward_edge  = side_edge_bps * (1 + prop_improve)
```

An existing order is repriced when:

- **Its edge is below `cancel_outward_edge`** (fair value moved against it):
  replace it with a wider order.
- **Its edge is above `cancel_inward_edge` and the new submit price is
  tighter** (fair value moved toward it): replace it with a tighter order.
- **It is larger than the desired quantity**, for example after
  `ReducePosition` clips the size.

Otherwise it stays; the band edges are inclusive.

## Worked example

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

## Price change modes

`price_change_mode` sequences a reprice:

| Mode | Behavior |
| --- | --- |
| `cancel_then_submit` | Cancel the old order; submit the new one once the cancel is accepted. |
| `cancel_and_submit` | Send the cancel and the new order together. |
| `submit_then_cancel` | Submit the new order first. The old one stays live, and no other replacement is sent while the new one is pending. Once it is accepted, cancel stale same-side orders by internal order ID. |
| `modify` | One request cancels the old order and submits the new price and size as a new order. Until the venue answers, the old order cannot be canceled or modified again. |

`modify` needs a venue with a native modify: Crystal, Perpl, and the
simulator. Startup rejects a `modify` Quoter on any other venue; see
[Order Management](../order-management.md#modifies).

## Levels

`num_levels` and `level_spacing` set a ladder of orders per side.

- **`level_spacing` alone** (`num_levels = 1`) only changes the rounding grid:
  every price is a multiple of it.
- **`num_levels > 1`** rests a ladder. The innermost level is the usual price
  rounded outward to the grid; each further level is one `level_spacing`
  wider:

```text
bid_levels = [bid_inner, bid_inner - level_spacing, ..., bid_inner - (num_levels - 1) * level_spacing]
ask_levels = [ask_inner, ask_inner + level_spacing, ..., ask_inner + (num_levels - 1) * level_spacing]
```

### How the ladder moves

The maintenance band applies to the innermost resting order; while it holds,
the ladder holds. A ladder keeps `num_levels` or `num_levels - 1` orders, so
fair value moving back and forth by one level does not keep canceling and
resubmitting the outermost order:

- **Moving out** (the innermost order lost too much edge): cancel it. The new
  levels usually already rest. Submit outer levels only to get back up to
  `num_levels - 1`.
- **Moving in** (the innermost order has more edge than `prop_improve` allows
  and a tighter level is available): submit the new inner level. From a full
  ladder, also cancel the order now outside the outermost level.
- **A fill at the inside:** the next order becomes innermost if it is inside
  the band; otherwise the Quoter refills the inside.
- **No order on the ladder yet**, such as the first quote: build it to
  `num_levels`.

### Ladder rules

- **`ReducePosition`:** every level rests `min(quantity, abs(position))`, on
  the venue's size grid (see [Actors](README.md)), and a level worth less
  than the venue's minimum order is left out. The
  whole ladder can exceed the position, but levels at separate prices rarely
  all fill, so it is left intact rather than split.
- **`cancel_then_submit`** submits only once no cancel on that side is in
  flight; **`submit_then_cancel`** cancels only once every level rests.
- **Pending submits:** on a venue that can cancel an order only once accepted
  (`can_cancel_pending_submit = false`), a side with a pending submit adds no
  new levels until it is accepted. A fast move then cannot stack a ladder per
  update; the ladder follows about one acceptance later. `submit_then_cancel`
  waits like this on every venue.
- **`modify`** is not supported with more than one level: a modify names a
  side, not the order at one end of the ladder.

### Tight plus depth

A common setup is two Quoters on one instrument: a tight one with
`num_levels = 1`, and a depth one with several levels on a wider
`level_spacing`. The depth Quoter moves only when its innermost level changes
grid level, so it sends far fewer cancels and submits.

```python
depth_quoter = Quoter(
    valuation=fair_value,
    instrument="KURU2.MONUSDC",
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
