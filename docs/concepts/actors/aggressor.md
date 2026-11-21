# Aggressor

`Aggressor` sends IOC orders when the book trades far enough through fair
value. It never leaves resting liquidity. Read [Actors](README.md) first for
fair value, edge, skew, and limits, which every Actor shares.

## Contents

- [Parameters](#parameters)
- [When it fires](#when-it-fires)
- [In-flight IOCs](#in-flight-iocs)

## Parameters

On top of the [shared parameters](README.md#shared-parameters) (and the
[global position](global-position.md#parameters) ones):

| Parameter | Default | Effect |
| --- | --- | --- |
| `iterations_max_with_inflights` | `iterations_max` | The side that grows the position stops once the filled position plus that side's unanswered IOCs reaches this many iterations. At least `iterations_max`. |

It takes none of the Quoter's order-maintenance parameters: `prop_maintain`,
`prop_improve`, `price_change_mode`, or `post_only`.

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

## When it fires

Using the skewed edges from
[Edge And Position Skew](README.md#edge-and-position-skew):

```text
aggressor_buy_price  = fair_value * (1 - bid_edge_bps / 10,000)   (max buy price)
aggressor_sell_price = fair_value * (1 + ask_edge_bps / 10,000)   (min sell price)
```

- If `aggressor_buy_price >= best ask`: IOC buy at `aggressor_buy_price`.
- If `aggressor_sell_price <= best bid`: IOC sell at `aggressor_sell_price`.
- Otherwise do nothing.
- IOC quantity is `quantity`, capped at the best level's quantity.
- Skew uses the filled position, reaching full effect at `iterations_max`.

## In-flight IOCs

An IOC the Aggressor has sent can still fill until the venue answers it
(`ActorContext::in_flight_ioc`, the unfilled quantity per side). So the side
that grows the position stops when either:

- the filled position reaches `iterations_max`, or
- the filled position plus that side's in-flight quantity reaches
  `iterations_max_with_inflights`.

`global_iterations_max` and `global_iterations_max_with_inflights` work the
same way on the global position.

- **The default is safe.** Both limits default to `iterations_max`, so a burst
  of IOCs sent before the first fill arrives cannot carry the position past
  the limit.
- **Set the in-flight limit higher for a buffer.** IOCs often miss, and
  counting every one as filled can stop entry long before the position is
  near the limit.
- **`ReducePosition` counts in-flight IOCs in full**, whatever the in-flight
  limit is, so they cannot carry the position past flat. One that misses only
  delays the rest of the reduction until it is answered.
- **Only this Aggressor's IOCs count.** Other Actors on the same instrument
  share the position but do not see them.
- **An IOC stays in flight until a fill, expiry, or reject.** A venue adapter
  that never answers one would keep that side stopped.
