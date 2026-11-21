# Post-Trade Analysis

- **Three kinds of record:** actions (what the Strategy saw when it acted),
  responses (what the venue or simulator returned), and fills (what the
  owning Actor saw when its order filled). They are separate from operational
  logs.
- **Actions and fills record the context at the time:** the Actor's fair
  value and its `is_valid`, the best bid and ask with their quantities, and
  the instrument position. Edge is measured against what the Strategy knew,
  not hindsight.
- **Responses are an audit trail, stale ones included.** A `cancel_rejected`
  that lands after the order filled still gets a row, but only applied
  responses change order state or wake Actors.
- **A modify is the new order's action,** answered by the old order's cancel
  response and the new order's accept or reject.
- **Fill edge is positive when the fill beat fair value,** with the same sign
  convention as order-generation edge.
- **Simulation writes `actions.csv` and `responses.csv`,** with fills as
  `fill` rows; live also writes a JSONL log.

Simulation outputs: [Build A Strategy](build-a-strategy.md#outputs). Order
states: [Order Management](../concepts/order-management.md).

## Contents

- [Where Records Go](#where-records-go)
- [Action Data](#action-data)
- [Response Data](#response-data)
- [Fill Data](#fill-data)

## Where Records Go

| Run | Records |
| --- | --- |
| Strategy simulation | `actions.csv` and `responses.csv` at the paths in the simulation output; fills are `fill` rows in `responses.csv`. See [Build A Strategy](build-a-strategy.md#outputs). |
| Live | A JSONL log at `post_trade.jsonl_path`, plus `actions.csv` and `responses.csv`, by default in a directory named after the JSONL path without its extension. |

## Action Data

What the Strategy saw when it acted. One record per order action:

- Passive limit submit.
- Modify of a resting limit order.
- Cancel of a passive limit order.
- IOC submit.
- Cancels sent as part of a batch.

Each action record includes:

- Timestamp, Strategy ID, Actor ID, Actor type (`Quoter` or `Aggressor`).
- Strategy state, including paused states.
- Action type: limit submit, IOC submit, modify, or cancel. A modify row names
  the new order; the JSONL record also names the order it replaces
  (`parent_internal_order_id`).
- Order identifier, if known.
- Side, price, quantity, order type, and time-in-force.
- Instrument position at action time (`position_instr`).
- Value and `is_valid` of the Actor's fair-value Signal.
- Best bid, best bid quantity, best ask, and best ask quantity.

## Response Data

What the venue, live adapter, or simulator returned for an earlier action: an
audit trail of the action-response model.

- A response row is written even if the response is stale when processed. If
  the Strategy cancels, the order fills before the cancel lands, and the cancel
  later rejects, `responses.csv` still has the `cancel_rejected` row. The
  [order manager](../concepts/order-management.md#order-states) ignores it, but
  it helps debugging and reconciliation.
- Only applied responses change order state or wake Actors; stale ones trigger
  no new decisions.

Each response row includes:

- Timestamp.
- Response type: `accepted`, `rejected`, `cancel_accepted`, `cancel_rejected`,
  `expired`, or `fill`. A modify is answered by the old order's cancel response
  and the new order's accept or reject.
- `response_detail` reason for rejects, when available.
- Strategy, Actor, internal order, venue order, and transaction identifiers.
- Instrument, side, price, quantity, and remaining quantity, when known from
  the originating action or fill.
- Fair value and best bid/offer at response time, when available.

## Fill Data

What the owning Actor saw when its order filled, to measure execution quality
and post-trade edge. Each fill record includes:

- Timestamp, Strategy ID, Actor ID and type of the Actor that owned the order.
- Order identifier, and the fill's transaction hash on on-chain venues.
- Fill side, price, and quantity; remaining order quantity, if applicable.
- Fee amount.
- Instrument position after the fill (`position_instr_after_fill`).
- That Actor's fair value and its `is_valid` at fill time.
- Best bid, best bid quantity, best ask, and best ask quantity at fill time.

Fill edge uses the same sign convention as
[order-generation edge](../concepts/actors/README.md#edge-and-position-skew):

```text
buy_fill_edge_bps  = (fair_value_at_fill / fill_price - 1) * 10,000
sell_fill_edge_bps = (fill_price / fair_value_at_fill - 1) * 10,000
```
