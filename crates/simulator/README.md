# `simulator`

`algo-mm-simulator` is the exchange simulator used by strategy simulation.
It consumes the same normalized market-data packets as live code and emits the
same normalized order events as a live venue adapter: accepts, rejects,
cancels, and fills.

The simulator is deterministic for a fixed market-data input, simulator config,
strategy config, and software version.

It simulates order-by-order venues (Kuru, KURU2, Perpl, Drake and Crystal) and
level venues (Binance, Bybit, Coinbase, HelloTrade, Hyperliquid, Kraken,
Lighter and OKX). Queue position is what a simulated order's fills turn on. An
order-by-order venue names the resting orders to queue behind; on a level venue
the simulator estimates the quantity ahead from the levels instead (see
[Level Venues](#level-venues)). Strategy simulation rejects a simulator on any
other instrument, including Databento, which sends only the top of the book.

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

Passive simulated orders fill from source trades in two ways. On a level
venue a book message can fill them too; see [Level Venues](#level-venues).

First, a trade-through fills our order when the trade is worse than our resting
price:

- A simulated sell order fills when a buy trade prints above the sell order's
  price.
- A simulated buy order fills when a sell trade prints below the buy order's
  price.

Trade-through fills execute at the simulated order's limit price. They fill
crossed simulated orders best price first, in simulator sequence order within a
price, up to the trade's quantity: the taker would have met our better price
before the one it printed at, but only for the size it traded. Filling the whole
order on a small print would invent volume. What a print spends on orders of
ours above its price is not there to spend again on ours at its price, so no
print fills more of ours than it traded. That budget is only for orders of
ours: the queue walk at the price the trade printed at still starts from the
whole trade quantity, so the real order a trade names gives up as much as it
would have with no order of ours priced above it, and the simulator's book
keeps following the source feed. A simulated order ahead of that real order in
the queue still absorbs part of the trade before it, as
[Same-Price Corner Case](#same-price-corner-case) below describes.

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

## Level Venues

A level venue sends aggregate quantities per price level, not orders, so it
never says which order left a level. A simulated order there keeps an estimate
of the real quantity ahead of it instead of a place behind a named order.

The model needs each book message to show the quantities of the levels it
covers, and to know how a venue's trades are ordered against the book messages
that show them. When a trade arrives first, a level's change between two book
messages is its trades plus its net cancels and joins. A venue whose book can
show a trade first is handled below.

A venue sends its levels one of two ways. Binance, HelloTrade and Hyperliquid
send an image of every level they show on each book message. Bybit, Coinbase,
Kraken, Lighter and OKX send changes: the new quantity of each level that
moved, after the whole book once on subscribe (Bybit and Kraken send an image
of it every minute as well). On those, a level keeps the quantity its last
change gave it, and a level a change leaves resting removes the levels on the
other side that it crosses, as the strategy's feed does
(`Feed::apply_multi_level_book_update_uncrossed`).

An order of ours keeps two numbers: the real quantity ahead of it, and the
level's real quantity as last shown, less the trades at its price since. Our
own orders are never part of either.

- It joins behind the level's whole quantity. An order priced better than any
  level is at the front.
- A trade at its price takes the quantity ahead first. The part of the trade
  past it fills the order, and the earlier of two orders of ours at one price
  fills first.
- A trade priced through orders of ours fills them best price first, up to the
  trade's quantity: the taker would have met our better price before the one it
  printed at, but only for the size it traded. Filling the whole order on a
  tiny print would invent volume. It leaves nothing ahead of them either: the
  taker took what rested at those prices on the way, whether or not it had the
  quantity left to fill ours.
- When a book message arrives, the level's drop that trades since the last one
  do not explain was canceled. A rise is orders joining behind ours.
- The share of a cancel that was ahead of ours is `(ahead / level) ^ k`, with
  `k` the simulator's `level_cancel_ahead_exponent`, 2 by default. Above 1 it is
  below the share ahead everywhere: with the default, a tenth of the level ahead
  takes a hundredth of a cancel and half of it a quarter. Cancels come more from
  the back of a queue, where the newest orders are. `k = 1` spreads them evenly.
  The share is bounded by the queue: no more than was ahead, and at least
  whatever was more than the quantity behind. A cancel with nothing behind ours
  was all ahead of it.
- A level missing from a book message that shows prices beyond it emptied, and
  puts ours at the front. An order beyond the deepest level shown is out of
  view: its place is unknown until its level is shown, and then it joins the
  back. On a venue that sends changes, the deepest level shown is the deepest
  one the book holds.
- An image reaches only so deep, so a level past its edge did not empty: it
  holds what it last showed, less the trades since, until an image reaches it
  again. Nothing about it moved, so an order of ours on it keeps the quantity
  it had ahead, and one joining there joins behind what the level last held
  rather than resting out of view. Read the other way, every move of the touch
  would take the far end of the book as canceled, and on a venue whose book
  leads its trades as traded. Contrast the level above: one the image does
  reach and leaves out emptied, and puts ours at the front.
- Only levels with an order of ours on them are looked at.

This splits a cancel by a fraction where the venue removed whole orders, each
either ahead of ours or behind it. The levels give no way to tell which.

A book message showing the other side at or through the price of a resting
order of ours fills it, at its own price: on the venue, the order resting
there would have traded with ours on its way in rather than rest. No trade
prints for it, since the venue had no order of ours to trade with.

- It fills only what those levels hold. Each order of ours fills from the
  level nearest its price first, best-priced order first, so a level further
  through is left for an order of ours that it crosses and the nearer ones do
  not.
- What it fills is taken from those levels, as an aggressive order of ours
  takes it (below), so a later message still showing it fills nothing more.
- A book whose own best bid is at or above its best ask fills nothing: it
  says nothing about which side is stale, and the real orders ahead of ours
  would have met the crossing order first.

Crossing and post-only checks use the levels: an order crossing them takes the
best levels first, at their prices. What our orders took, crossing on submit
or filled by a book message, stays taken while later book messages still show
it, and comes back only as far as a level grows past it. A post-only order
crossing only liquidity ours already took is rejected with
`post_only_would_cross_simulated_liquidity`.

A trade also takes the levels priced better than it, and its quantity from its
own level, until the next book message shows them: on an image venue the next
image, on a venue that sends changes the next change to that level. A new order
of ours joins behind what is left, and a post-only order is not rejected
against liquidity a trade already took. On a venue that sends changes, a trade
no change shows within a second was one the book had already shown, and the
level stands as last shown. Changes follow their trades within 150 ms on Bybit,
OKX and Lighter, 4 ms on Kraken, and 600 ms on Coinbase.

### Books That Lead Their Trades

On Coinbase and Hyperliquid the book message that shows a trade often arrives
before the trade. Read as above, its drop would be a cancel, taking a share of
the quantity ahead of ours, and the trade that follows would take the quantity
ahead again. So on those venues a drop no trade has explained is kept for a
short window, the venue's book lead:

- An order of ours counts the drop as a cancel, as anywhere, and remembers how
  much of it came from ahead.
- A trade at its price within the window that the drop explains is the trade
  the book already showed. For an order that was there for the drop, the trade
  took the front of the queue instead: the share counted as a cancel ahead
  goes back, and the trade takes the quantity ahead first and fills the order
  with whatever it gets past it. An order that joined after the drop joined
  behind the level without it, so the trade moves it nowhere.
- A trade the book fully showed does not take its quantity from the level
  again, or the levels priced better than it: the book already shows them.
  Only the part of a trade past the drop does.
- Once the window passes, a drop stays a cancel, and a later trade at the price
  is one the book has not shown.

A modify is a new order at the back of its level, as on any venue.

### Enabled Venues

Each level venue's book messages and book lead are set in
`QueueModel::for_instrument` (`src/simulator/level_queue.rs`). The trade
ordering below compares each trade with the book message whose drop at the
trade's price equals the trades there since the level last changed (a trade
leads) or the trades there before it next changes (the book leads). The BTC
figures are from 5.5 minutes recorded on 2026-10-26 from 02:30:07 UTC, the
recording the simulation fixtures cut from.

- HelloTrade. It sends an image of its visible levels on every book message.
  Over 2026-10-20 to 10-22, 8,233 of its BTC trades came 50 ms (median) before
  the image that showed them, and 89 after. Its 1e-8 BTC prints, twice a
  minute, are the tiny trades the trade-through cap is for. A HelloTrade level
  is almost always one order at a price with eight decimals, so an order of
  ours on a coarser tick is usually at the front of its own level. Live
  HelloTrade order entry sends a modify as a cancel and a new order, so it
  keeps no priority there either.
- Binance, spot and perpetual. It sends an image of 20 levels every 100 ms.
  A perpetual's image carries the exchange's transaction time, in
  milliseconds, as its trades do: in 30 minutes of BTCUSDT perp on
  2026-10-22, no image stamped after a trade arrived before that trade, out of
  218,780 trades, and 470 (0.21%) arrived after an image stamped in the same
  millisecond. Spot images carry no exchange time; in 30 minutes of spot
  BTCUSDT on 2026-10-25, 21,213 trades that cleared a level came before the
  image without it. Trades also often print at a level no image showed,
  posted and traded between two images; the model fills an order of ours
  resting there first, as it was there first. Twenty levels cover about $4 of
  a BTCUSDT book either side: an order of ours 0.25 bp from the midpoint is in
  view in 99% of images, at 0.5 bp in about a third. It also prints the odd
  trade with a zero price and size, 9 of the 12,644 in the perpetual
  fixture's minute; the simulator ignores those rather than read one as a
  print through everything better, which is a whole side of the book.
- Bybit, spot and perpetual. It sends changes, every 20 ms, after the trades
  they show: 502 of 523 matched spot BTCUSDT trades and 3,211 of 3,491
  perpetual ones came first, and their changes followed within 31 ms. Those
  are 50-level recordings; since 2026-10-29 the recorder merges depths, and
  the top of the book also changes every 10 ms.
- OKX, spot and swap. It sends changes, every 100 ms, after its trades: all
  399 matched spot BTC-USDT trades came first, and 3,264 of 3,545 swap ones.
  Their changes followed within about 100 ms. The 281 swap matches the other way came 250 ms
  apart at the median, too slow to be the book leading rather than a cancel
  and a later trade at the same price. Recordings before the `books` channel
  sent five-level images instead; the simulator reads those as images.
- Lighter. It sends changes after its trades: 2,589 of 2,592 matched BTC
  trades came first, their changes within 143 ms.
- Kraken, spot. It sends changes after its trades, on every pair it records:
  of 439 matched trades across USDC/USD, BTC/USD and ETH/USD, none came after
  the change that showed it and none hit an already-empty level. Changes
  followed within 3.4 ms on USDC/USD, 22.2 ms on BTC/USD and 6.0 ms on
  ETH/USD, 0.2 ms or less at the median. Kraken has no MON market, so those
  are from USDC/USD on 2026-11-11 from 05:29 UTC and BTC/USD and ETH/USD the
  same day from 13:06
  ([Kraken](../market_data/handling-leading-trades.md#kraken)). BTC/USD and
  ETH/USD rest at the subscribed 1,000 levels a side, so the recorder drops
  the level that fell out of depth on about a third of its book messages and
  archives a removal for it; a replayed book matches the one it verified.
- Coinbase. It sends changes, and its book leads: 436 of 598 matched BTC-USD
  trades came after the change that showed them, by 14 ms at the median and
  under 90 ms for 99 in 100; 29% and 40% in 70 seconds of BTC-USD and ETH-USD
  in the older fixtures. Its book lead is 100 ms. The other 162 trades came
  first, their changes up to 600 ms after.
- Hyperliquid. It sends an image of 20 levels a side, in whole dollars on BTC,
  and its book leads: each block's image comes about a tenth of a
  millisecond before that block's trades, for all 205 matched BTC trades. Its
  book lead is 5 ms.

Enabling another venue takes checking how its trades are ordered against its
book messages. Databento sends only its best level, so an order of ours off
the touch would always be out of view.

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
  market-data feed. On a level venue it is the estimate described in
  [Level Venues](#level-venues).
