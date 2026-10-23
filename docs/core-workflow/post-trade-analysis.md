# Post-Trade Analysis

Post-trade analysis should record enough action and fill context to reconstruct
why a Strategy acted and how fills performed relative to the information
available at the time. This data is separate from operational logs. Operational
logs explain what the system is doing now; post-trade analysis data supports
later analysis of edge quality, adverse selection, fill quality, Actor
behavior, and PnL attribution.

There are three kinds of post-trade analysis data:

- Action data.
- Response data.
- Fill data.

## Action Data

Action data records what the Strategy saw when it submitted, modified, or
canceled an order.

An action record should be written for every order action:

- Submit a passive limit order.
- Modify a resting limit order.
- Cancel a passive limit order.
- Submit an IOC order.
- Cancel orders as part of a batch.

The goal is to reconstruct the decision context at the moment of action. Each
action record should include:

- Timestamp.
- Strategy ID.
- Actor ID.
- Actor type: `Quoter` or `Aggressor`.
- Strategy state, including paused states.
- Action type, including limit submit, IOC submit, modify, and cancel. A modify
  row names the new order; the JSONL record also names the order it replaces
  (`parent_internal_order_id`).
- Order identifier, if known.
- Side.
- Price.
- Quantity.
- Order type and time-in-force.
- Instrument position at action time (`position_instr`).
- Value of the Signal used as fair value by the Actor.
- Fair value `is_valid`.
- Book best bid, best bid quantity, best ask, and best ask quantity at action
  time.

## Response Data

Response data records what the venue, live adapter, or simulator returned for a
previous order action.

The response log is an audit trail of the action-response model. A response row
should be written even if the response is stale by the time it is processed. For
example, if the Strategy sends a cancel, the order fills before the cancel
transaction lands, and the cancel transaction later rejects, `responses.csv`
should still contain the `cancel_rejected` row. The order manager may treat that
event as a no-op because the order is already filled, but the response remains
useful for debugging and reconciliation.

Response rows include:

- Timestamp.
- Response type: `accepted`, `rejected`, `cancel_accepted`,
  `cancel_rejected`, `expired`, or `fill`. A modify is answered by the old
  order's cancel response and the new order's accept or reject.
- Response detail for rejects, when available.
- Strategy, Actor, internal order, venue order, and transaction identifiers.
- Instrument, side, price, quantity, and remaining quantity when known from the
  originating action or fill.
- Fair value and best bid/offer context at response time when available.

Only applied response events change order state or wake Actors. Stale responses
that do not apply to current order state are logged but do not trigger new
strategy decisions.

## Fill Data

Fill data records what the Strategy saw when an order received a fill.

The goal is to measure execution quality and post-trade edge using the relevant
Actor's view at fill time. Each fill record should include:

- Timestamp.
- Strategy ID.
- Actor ID for the Actor that owned the filled order.
- Actor type: `Quoter` or `Aggressor`.
- Order identifier.
- Transaction hash of the fill.
- Fill side.
- Fill price.
- Fill quantity.
- Remaining order quantity after the fill, if applicable.
- Fee amount.
- Instrument position after the fill (`position_instr_after_fill`).
- Fair value for the relevant Actor at fill time.
- Fair value `is_valid` at fill time.
- Book best bid, best bid quantity, best ask, and best ask quantity at fill
  time.

Fill edge should be computed with the same sign convention as order-generation
edge:

```text
buy_fill_edge_bps = (fair_value_at_fill / fill_price - 1) * 10,000
sell_fill_edge_bps = (fill_price / fair_value_at_fill - 1) * 10,000
```
