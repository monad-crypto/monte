# Post-Trade Analysis

What the post-trade records contain: action, response, and fill context to
reconstruct why a Strategy acted and how its fills performed against what it
knew at the time. Separate from operational logs.

## Where Records Go

| Run | Records |
| --- | --- |
| Strategy simulation | `actions.csv` and `responses.csv` at the paths in the simulation output; fills are `fill` rows in `responses.csv`. See [Build A Strategy](build-a-strategy.md#outputs). |
| Live | A JSONL log at `post_trade.jsonl_path`, plus `actions.csv` and `responses.csv`, by default in a directory named after the JSONL path without its extension. |

## Action Data

What the Strategy saw when it acted. One record per limit submit, IOC submit,
modify, or cancel (including cancels sent in a batch), with:

- Timestamp, Strategy ID, Actor ID, Actor type (`Quoter` or `Aggressor`).
- Strategy state, including paused states.
- Action type. A modify row names the new order; the JSONL record also names
  the order it replaces (`parent_internal_order_id`).
- Order identifier, if known.
- Side, price, quantity, order type, and time-in-force.
- Instrument position at action time (`position_instr`).
- Value and `is_valid` of the Actor's fair-value Signal.
- Best bid, best bid quantity, best ask, and best ask quantity.

## Response Data

What the venue or simulator returned for an earlier action. A row is written
even if the response is stale, such as a `cancel_rejected` after the order
filled; the [order manager](../concepts/order-management.md#order-states)
ignores stale responses, so they change no order state and wake no Actor.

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

What the owning Actor saw when its order filled. Each fill record includes:

- Timestamp, Strategy ID, Actor ID and type of the Actor that owned the order.
- Order identifier, and the fill's transaction hash on on-chain venues.
- Fill side, price, and quantity; remaining order quantity, if applicable.
- Fee amount.
- Instrument position after the fill (`position_instr_after_fill`).
- That Actor's fair value and its `is_valid` at fill time.
- Best bid, best bid quantity, best ask, and best ask quantity at fill time.

Fill edge uses the same sign convention as
[order-generation edge](../concepts/actors.md#edge-and-position-skew):

```text
buy_fill_edge_bps  = (fair_value_at_fill / fill_price - 1) * 10,000
sell_fill_edge_bps = (fill_price / fair_value_at_fill - 1) * 10,000
```
