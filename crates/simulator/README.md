# `simulator`

`algo-mm-simulator` is the exchange simulator used by strategy simulation.
It consumes the same normalized market-data packets as live code and emits the
same normalized order events as a live venue adapter: accepts, rejects,
cancels, and fills.

The simulator is deterministic for a fixed market-data input, simulator config,
strategy config, and software version.

It simulates order-by-order venues only: Kuru, KURU2, Perpl, Drake and Crystal.
Queue position is what a simulated order's fills turn on, and only those venues
name the resting orders to queue behind. Strategy simulation rejects a
simulator on any other instrument.

## Timing

Order requests are applied in market-data time:

- Submit requests become visible after `submit_latency_to_md_ms`.
- Cancel requests become visible after `cancel_latency_to_md_ms`.
- Modify requests, which replace an order with a new one, use
  `modify_latency_to_md_ms`.
  The default is `cancel_latency_to_md_ms`.
- Fill notifications are timestamped at the source market-data timestamp plus
  `fill_delta_vs_md_ms`, which may be positive or negative.
- When `fill_delta_vs_md_ms` is negative, submit, cancel, and modify latencies
  must each be at least `-fill_delta_vs_md_ms`. Strategy simulation uses that
  bound to run the simulator ahead of the public market-data cursor without
  letting newly emitted requests affect the already-processed lookahead window.
- Pending submissions can be canceled before they become visible.
- Accepted orders are live only after the simulator emits the accept event.
- Fill notification timestamps are not allowed to move before the simulated
  order's accept timestamp.
- Filled orders leave the simulated exchange state at the source market-data
  timestamp, regardless of the fill notification timestamp.

The simulator does not create synthetic market-data updates. It records simulated
order and fill events separately from source market data.

## Queue Model

The source book is represented as real orders keyed by side, price, and source
order id. Snapshots rebuild the real order queues; incremental order updates
insert, resize, move, or remove individual real orders.

When a simulated limit order is accepted at a price level, it is attached behind
the current last real order at that level. If there are no real orders at the
level, it is attached to the front of the level. Multiple simulated orders with
the same attachment keep the simulator's own submission sequence order.

If a real order is removed, simulated orders attached behind it are reanchored
behind the previous real order at that level. If there was no previous real
order, they become front-of-level orders.

On order-by-order venues, each update also removes the real orders it proves
stale, by the rule the strategy's feed applies (see
[Removing stale orders](../../docs/concepts/market-data.md#removing-stale-orders-in-order-by-order-sources)):
a trade at P removes real bids above P and real asks below P, and an order left
resting at P removes real orders on the other side that cross it. Without this,
a stale order that a book snapshot carried would stay in the simulator's book
after the feed dropped it, rejecting every post-only order that crosses it.

## Passive Fills

Passive simulated orders fill from source trades in two ways.

First, a trade-through fills our order when the trade is worse than our resting
price:

- A simulated sell order fills when a buy trade prints above the sell order's
  price.
- A simulated buy order fills when a sell trade prints below the buy order's
  price.

Trade-through fills execute at the simulated order's limit price and fill the
remaining size of every crossed simulated order in simulator sequence order.

Second, a same-price trade can fill simulated orders only when queue position
says the trade reached them. For order-identified trade updates, such as Kuru
and Perpl maker-fill events, the simulator walks a synthetic queue made from:

1. simulated front-of-level orders.
2. each real source order.
3. simulated orders attached behind each real source order.

The trade consumes queue size until it reaches the source order reported by the
market-data trade. Any simulated order before that source order eats the trade
and receives a fill. Real orders before the reported source order consume trade
size without producing simulated fills. Once the reported source order consumes
the remaining trade size, queue walking stops.

For generic trades that do not identify the resting source order, same-price
fills are limited to simulated front-of-level orders. The simulator cannot infer
which deeper queue positions were reached without the resting order id.

### Same-Price Corner Case

Suppose the source feed has three sell orders at the same price:

```text
A = 3, B = 2, C = 4
```

We submit two simulated sell orders:

- `O1 = 2` lands in front of `A`.
- `O2 = 2` lands in front of `B`.

The simulator queue is:

```text
O1 = 2, A = 3, O2 = 2, B = 2, C = 4
```

If packet 1 reports a buy trade of size `2` against source order `A`, `O1` eats
that trade and fills for `2`. The source feed now has `A = 1, B = 2, C = 4`,
but inside the simulator `A` still has size `3` because the source trade was
absorbed by `O1`.

If packet 2 reports that source order `B` canceled, `O2` is reanchored behind
`A`. The source book is `A = 1, C = 4`; the simulator queue is:

```text
A = 3, O2 = 2, C = 4
```

If packet 3 reports trades totaling size `4` against source orders `A` and `C`,
the simulator consumes `A = 3`, then `O2` eats the next `1` and fills for `1`.
`O2` remains live with size `1`.

## Crossing Submissions

When an accepted simulated limit order crosses existing real liquidity, the
simulator matches it immediately against the opposite-side real book:

- A buy order crosses asks priced at or below the buy limit.
- A sell order crosses bids priced at or above the sell limit.
- Fills execute at the resting real order's price, not at the submitted limit.
- Price-time priority is applied across real levels and then real orders.

The simulator tracks how much size our aggressive orders have consumed from
each real source order. Future source updates and snapshots subtract that
aggressed size from the real order's remaining size, so liquidity removed by our
simulated orders cannot reappear later. The total size aggressed against a real
order is capped by that real order's remaining source size.

## IOC Submissions

Immediate-or-cancel submissions use the same crossing model as aggressive limit
submissions. Any size that crosses visible real liquidity fills immediately at
the resting real order's price. The simulator then emits an `Expired` order
event for any unfilled remainder and removes the order from live simulated
state, so IOC orders never rest on the simulated book.

## Logs

`OrderBookExchangeSimulator::write_csv_logs` writes low-level simulator order
and fill logs. Strategy simulation usually writes higher-level post-trade files
instead:

- `actions.csv` records strategy actions, including `position_instr` at the
  action timestamp.
- `responses.csv` records simulated order acceptances, rejections, cancel
  acceptances/rejections, expirations, and fills. A modify is answered by the
  old order's cancel response and the new order's accept or reject.
  Rejection rows include a `response_detail` id.

Simulator-generated rejection reason ids currently are:

- `duplicate_simulated_order`
- `post_only_would_cross_resting_liquidity`
- `post_only_would_cross_simulated_liquidity`
- `unknown_simulated_order`
- `replaced order already left the book` (a modify whose parent order had
  already left the book)

The Python `StrategySimulation` helper configures those output paths and returns
the parsed simulator summary JSON.

`StrategySimulationBatch` runs multiple named strategy cases over one shared
replay. Market data and signal evaluation are shared, but each case
gets its own `OrderBookExchangeSimulator` instance. Liquidity consumed by one
case therefore does not reduce liquidity available to another case.

## Current Assumptions

- Only the configured simulator instrument is executable in one simulator
  instance. Strategy simulation wraps one instance per instrument in
  `MultiInstrumentOrderBookExchangeSimulator`.
- GTC limit orders and IOC orders are supported. Other order shapes, and
  modifies to anything but a GTC limit order, return an `ExecutionError`.
- Fees are recorded as zero in simulator-generated fills.
- Simulated orders do not match against other simulated orders.
- Exact same-price queue simulation requires stable source order ids in the
  market-data feed.
