# Actors

- **An Actor trades one instrument around its valuation Signal,** its fair
  value. While that Signal is invalid, the Actor places no orders.
- **A `Quoter` rests limit orders; an `Aggressor` sends IOCs** when the book
  trades far enough through fair value. Several Actors can share an
  instrument and its position.
- **Edge is how far inside fair value an Actor must trade,** set by
  `baseline_edge_bps` and rounded outward to the price grid.
- **Position skews edge back toward flat:** the side that would grow the
  position widens, the side that would shrink it tightens.
- **`iterations_max` is a hard side limit.** At that position the growing
  side stops, but orders already resting can still fill past it.
- **Strategy mode gates every Actor:** `ReducePosition` trades only toward
  flat, and the paused modes and `Stopped` cancel resting orders and send
  none.

Per type: [Quoter](quoter.md), [Aggressor](aggressor.md), and
[Global Position](global-position.md) for skew and limits across
instruments.

## Contents

- [Inputs](#inputs)
- [Fair Value](#fair-value)
- [Shared Parameters](#shared-parameters)
- [Edge And Position Skew](#edge-and-position-skew)
- [Limits And Strategy Mode](#limits-and-strategy-mode)
- [When Actors Reevaluate](#when-actors-reevaluate)

## Inputs

A Strategy holds one or more Actors. Each Actor trades one instrument and
decides what orders it wants from:

- Fair value and its validity (its `valuation` Signal).
- Instrument position (`instrument_position`): the Strategy's position in the
  Actor's instrument, shared by every Actor on that instrument.
- Global position (`global_position`), only with a
  [global position projector](global-position.md).
- Strategy mode (`mode`), which the
  [PnL monitor](../strategies/README.md#pnl-monitor) changes on drawdown.
- The book and tick size of its instrument.
- Its own resting orders.

| | [`Quoter`](quoter.md) | [`Aggressor`](aggressor.md) |
| --- | --- | --- |
| Sends | Limit orders, typically passive | IOC orders |
| Use when | You want to earn spread and provide liquidity | The signal is strong enough to cross the spread |
| Order logic | Submit, maintain, cancel, reprice | Fire or not; nothing rests |

Several Actors can share an instrument, for example Quoters at different sizes
and edges plus an Aggressor.

## Fair Value

Fair value is the Strategy's estimate of the base/quote exchange rate:
`fair_value = quote amount / 1 base`.

- It may come from a constant (tests), a midpoint Signal, a fitted model over
  signal sampling features, or a cross-venue blend.
- While fair value is invalid, Actors place no orders.
- Python builds the same Signal graph the Strategy config uses:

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

Both Actor types take these:

| Parameter | Effect |
| --- | --- |
| `valuation` | The fair-value Signal. |
| `instrument` | The instrument traded. |
| `quantity` | Order size in base units: a Quoter's resting size, an Aggressor's maximum IOC size. Must be positive, since limits count in multiples of it. |
| `baseline_edge_bps` | Edge required when the instrument position is flat. |
| `iterations_max` | Position, in iterations, at which the side that would grow it stops. |
| `prop_skew_entry` | How much to widen the side that would increase the position (both sides when flat). |
| `prop_skew_exit` | How much to tighten the side that would reduce the position. |

Type-specific parameters are on [Quoter](quoter.md#parameters),
[Aggressor](aggressor.md#parameters), and
[Global Position](global-position.md#parameters).

## Edge And Position Skew

Edge is how far inside fair value an Actor must trade: below it to buy, above
it to sell. Both Actor types compute a required edge per side the same way.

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

- **The effect is a bias back toward flat.** The Strategy's
  [objective](../strategies/README.md#position-model) is to accumulate quote;
  base is the risk being managed.
- **Quoter:** skew grows linearly up to `iterations_widen`. From there the
  entry side also takes the full `prop_skew_entry_widen` at once, so it quotes
  wider instead of stopping. See [Quoter](quoter.md#widening).
- **Aggressor:** skew grows to `iterations_max` and it stops taking there.
- **`skew_global_*`** apply only with a
  [global position projector](global-position.md#global-skew); otherwise they
  are zero.
- **Example:** with entry `0.2`, exit `0.1`, and widen `0.5`, a Quoter at
  `iterations_widen` long asks for 1.7x baseline edge to buy more and 0.9x to
  sell.
- **Rounding:** iterations within 1e-9 of a threshold count as reaching it, so
  a position of exactly `n × quantity` is `n` iterations.

### From edge to price

Edge converts to a price rounded outward to the price grid (the tick size, or
a Quoter's `level_spacing`):

```text
bid_price = round_down_to_tick(fair_value * (1 - bid_edge_bps / 10,000))
ask_price = round_up_to_tick(fair_value * (1 + ask_edge_bps / 10,000))
```

- Rounding outward protects the requested edge: a bid rounded up would pay
  more than intended, an ask rounded down would sell cheaper.
- The edge of an existing price is `(fair_value / price - 1) * 10,000` for a
  bid and `(price / fair_value - 1) * 10,000` for an ask.

## Limits And Strategy Mode

`iterations_max`, and `global_iterations_max` if set, are hard side limits:

- **Long `iterations_max` or more:** no bids or buys. A Quoter cancels any
  existing bid but may still quote the ask, with the full exit skew.
- **Short `iterations_max` or more:** no asks or sells, symmetrically.
- **The limit wins over edge.** A Quoter cancels a position-increasing order
  even if it still has enough edge; an Aggressor skips IOCs on that side.
- **It stops new entry orders; it does not shrink them.** Orders already
  resting can still fill, so a ladder of `num_levels` bids can carry the
  position past `iterations_max` in one sweep.
- **An Aggressor also counts its unanswered IOCs**; see
  [In-flight IOCs](aggressor.md#in-flight-iocs).
- **The Strategy adds `max_short_position`** on top; see
  [Position Model](../strategies/README.md#position-model).

[Strategy mode](../strategies/README.md#strategy-state-machine) gates both
types:

| Mode | Actors may |
| --- | --- |
| `Normal` | Trade either side, subject to edge and the limits above. |
| `ReducePosition` | Trade only the side that reduces absolute `instrument_position`, sized `min(quantity, abs(position))` so it does not overshoot flat. Once flat, the Strategy moves to `Stopped`. |
| `NormalPaused`, `ReducePositionPaused`, `NormalOutsideTradingHours`, `ReducePositionOutsideTradingHours`, `Stopped` | Send no new orders; resting orders are canceled. |

A reducing order is sized by the venue's size rules for the instrument
(`OrderSizeRules`), which live trading reads from the venue at startup (KURU2,
Lighter, Perpl, Hyperliquid, and HelloTrade; Crystal sets none yet) and a simulation from the recording, the simulation spec's overrides,
and, for a Hyperliquid main-dex perp, the 10 USDC minimum live order entry
applies. `min(quantity, abs(position))` goes
onto the venue's size grid: a position is a running sum of fills in floating
point, so the size that takes it to flat carries residue such as
`0.00009000000000000021`, which a venue refuses. Residue snaps to the grid
size it is off by; a size between two grid sizes rounds down. A position under
one size unit or the venue's minimum quantity, or an order worth less than its
minimum value, is nothing to send, so the actor sends nothing rather than an
order the venue refuses every time. In every mode, an order under the venue's
minimums is not sent. A configured `quantity` off the grid or under the
minimum quantity fails the strategy's build: it is never rounded.

The minimum value can only be checked against a price, so a `quantity` that
was worth enough can fall under it when the price drops, and the actor then
sends nothing for as long as that lasts. The live loop says so after each
cycle: when an actor's configured order becomes worth less than the venue's
minimum, it prints and logs a warning to the strategy log naming the order's
value and the minimum, and an info line when it is worth the minimum again.
The order is valued 1% under the lower of its fair value and any bid-side
fair value, about where a bid rests, and counts as recovered only with 1% to
spare, so a price at the minimum does not log a line every cycle.

## When Actors Reevaluate

- When their fair value changes or becomes invalid.
- On any fill in the Strategy. The Strategy updates instrument positions and
  global position projectors, then wakes every Actor as for a fair-value
  update. The Actor that owns the order also gets its order-event callback.
- On events applied to their own orders; see
  [Order Management](../order-management.md#what-actors-see).

So a fill can change skew without fair value moving. A Quoter may then
reprice, cancel a side that is no longer allowed, or refill a filled side.
Partial fills wake Actors too.

Actors and their Signals are combined into a config by
[`Strategy`](../strategies/README.md).
