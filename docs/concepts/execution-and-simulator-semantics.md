# Execution And Simulator Semantics

This page explains how strategy simulation turns Strategy decisions into
simulated exchange responses, how request latency is modeled, and how simulator
time relates to replayed market data.

## Contents

- [Core Objects](#core-objects)
- [Request Lifecycle](#request-lifecycle)
- [Simulator Time](#simulator-time)
- [Latency Parameters](#latency-parameters)
- [Submit, Cancel, Modify, And Fill Behavior](#submit-cancel-modify-and-fill-behavior)
- [Outputs](#outputs)
- [Batch And Multi-Instrument Simulation](#batch-and-multi-instrument-simulation)
- [Practical Interpretation](#practical-interpretation)

## Core Objects

Execution uses three layers of objects:

- `OrderIntent`: an Actor-level wish, such as submit, cancel, or modify.
- `OrderRequest`: a venue-facing request accepted by Strategy risk gates and
  `OrderManager`.
- `OrderEvent`: a venue response consumed by the Strategy, such as accepted,
  cancel accepted, fill, expiry, or rejection. A modify is answered as a cancel
  of the old order and an accept or reject of its replacement.

See [Order Management](order-management.md) for order IDs, order states, and
how a modify becomes a cancel and a new order.

`actions.csv` records venue-facing `OrderRequest`s and their decision context.
`responses.csv` records simulated exchange responses and fills. The Strategy
consumes `OrderEvent`s from the simulator in the same shape as it consumes live
venue events.

An `OrderEvent` has two related roles:

- The response role records what the venue or simulator returned for a prior
  action.
- The applied role changes local order state and can wake Actors.

Usually those are the same event. They can differ when a late response is stale
relative to local state. For example, if a cancel transaction rejects after the
order has already been marked filled, the cancel reject is still written to
`responses.csv`, but it does not revive the order, wake Actors, or change
position.

## Request Lifecycle

A normal simulation cycle looks like this:

1. Historical replay emits a market-data packet or `TimeClock` tick.
2. The simulation handler advances the simulator to that timestamp and polls
   any due order events.
3. The Strategy processes the packet or tick through the same Signal, Actor,
   and `OrderManager` path used by live trading.
4. Accepted Actor intents become `OrderRequest`s.
5. `StrategyRunner` sends those requests to the simulator and writes action
   records.
6. The simulation handler advances the simulator again to the same timestamp
   and polls newly due responses.

Order-event callbacks may generate follow-up intents. For example, a fill can
cause an Actor to cancel, replace, or submit another order. Those follow-up
requests go through the same `OrderManager`, simulator, action-record, and
response path.

## Simulator Time

The simulator does not run on wall-clock time. It runs on the replay timeline:
nanosecond timestamps from historical market-data packets and scheduled
`TimeClock` ticks.

Pending simulator work becomes visible when the handler calls
`advance_to(timestamp)` with a timestamp greater than or equal to that pending
work's visibility time. If no packet or clock event lands exactly on a visibility
timestamp, the event is emitted on the next replay timestamp that advances past
it. At the end of a simulation, the runner advances the simulator to `end_ns`
and polls once more, so responses due before the end of the window are flushed.

For market-data packets, the simulator sees the packet before the Strategy sees
it. That lets fills caused by the current packet be polled before the Strategy
processes the same packet's Signal updates when the fill response is visible at
or before that packet timestamp.

## Latency Parameters

Each simulator config has one executable instrument and these timing fields:

| Field | Default | Meaning |
| --- | --- | --- |
| `submit_latency_to_md_ms` | `0` | Delay from a Strategy submit decision to when the simulated order becomes visible on the replay timeline. |
| `cancel_latency_to_md_ms` | `0` | Delay from a Strategy cancel decision to when the cancel reaches the simulated exchange. |
| `modify_latency_to_md_ms` | `cancel_latency_to_md_ms` | Delay from a Strategy modify decision to when the modify reaches the simulated exchange. |
| `fill_delta_vs_md_ms` | `0` | Timestamp delta between the market-data event that caused a fill and the fill response timestamp visible to the Strategy. May be positive or negative. |
| `level_cancel_ahead_exponent` | `2` | On a level venue, the share of a level's cancel taken from ahead of a simulated order is `(ahead / level) ^ exponent`. See [Submit, Cancel, Modify, And Fill Behavior](#submit-cancel-modify-and-fill-behavior). |

The `*_latency_to_md_ms` fields are nonnegative request delays. If a submit is
sent at timestamp `t` with `submit_latency_to_md_ms = 400`, the order can be
accepted, matched, or rest in the simulated book when replay time reaches
`t + 400ms`.

`fill_delta_vs_md_ms` is different: it shifts fill response timestamps relative
to the market-data event that caused the fill. A positive value delays fill
visibility. A negative value models private execution responses arriving before
the public market-data packet that revealed the trade. In that case, the
simulator runs with a private market-data lookahead of
`-fill_delta_vs_md_ms`: before the Strategy processes a public packet or
`TimeClock` at timestamp `t`, the simulator has already processed market data
through `t - fill_delta_vs_md_ms` and releases any simulated responses whose
response timestamp is `<= t`.

The Strategy still evaluates signals and books only at the public replay cursor.
Future packets used by the simulator lookahead do not update Strategy market
data until the public event loop reaches them.

Negative fill deltas require the request-latency fields to be at least the
lookahead: `submit_latency_to_md_ms`, `cancel_latency_to_md_ms`, and
`modify_latency_to_md_ms` must all be `>= -fill_delta_vs_md_ms`. The
simulator rejects configs that do not satisfy that invariant. This keeps new
requests emitted at public time `t` from changing simulated exchange state inside
the already-processed lookahead window. Fill response timestamps are also clamped
to the simulated order's acceptance timestamp, so fills can arrive before public
market data but not before the order is accepted.

## Submit, Cancel, Modify, And Fill Behavior

Submits support GTC limit orders and IOC orders.

- A submit request is scheduled at `request.timestamp +
  submit_latency_to_md_ms`.
- The simulator rejects duplicate local order IDs.
- It rejects post-only orders that would cross real resting liquidity. These
  rejects feed the same submit-reject policy as live trading, so repeated
  rejects can block a side or stop the strategy mid-replay; see
  [Submit Rejects](../architecture/prod-strategy-architecture.md#submit-rejects).
- Otherwise, it emits `Accepted` at visibility time.
- A newly accepted order is attached behind the last real order currently known
  at the same price level.
- A crossing order immediately matches against real resting liquidity at
  visibility time.
- IOC orders match immediately at visibility time and then emit `Expired` for
  any unfilled remainder.

Cancels are also scheduled:

- If the target order is live or still pending submission, the cancel is
  scheduled at `request.timestamp + cancel_latency_to_md_ms`.
- If the cancel arrives before a pending submit becomes visible, the pending
  submit is removed and `CancelAccepted` is emitted.
- If the order is unknown at request time, the simulator emits
  `CancelRejected` immediately.
- If the order disappears before the scheduled cancel arrives, the simulator
  emits `CancelRejected` at cancel visibility time.

A modify replaces the old order with a new one, which has its own internal
order ID and the old order's exchange order ID:

- The default modify latency is the cancel latency.
- At visibility time, the old order leaves the book (`CancelAccepted`) and the
  new one rests at the back of its price level (`Accepted`). A crossing
  replacement can match immediately.
- A post-only replacement that would cross is rejected and the old order stays
  resting: `CancelRejected` with the batch rollback reason, then `Rejected`.
- If the old order is gone by then, for example fully filled, only the new
  order is rejected, with `replaced order already left the book`.
- A cancel of the new order that arrives before the modify cancels both.

Fills are driven by market data:

- Trades through a resting simulated limit price fill eligible simulated
  orders.
- Trades at a simulated order's price can fill the order when its queue
  attachment is no longer ahead of it.
- Order-by-order venues (Kuru, KURU2, Perpl, Drake, Crystal) queue a
  simulated order behind the venue's named orders.
- Level venues (Binance, Bybit, Coinbase, HelloTrade, Hyperliquid, Lighter,
  OKX) send levels rather than orders, as images of every level or as changes
  to the levels that moved. A simulated order keeps an estimate of the real
  quantity ahead of it: trades at its price take that first, a level's drop
  that trades do not explain is a cancel split by
  `level_cancel_ahead_exponent`, and a rise joins behind. On Coinbase and
  Hyperliquid, whose book can show a trade before the trade arrives, a trade
  that follows the drop it explains takes the front of the queue instead. A
  level an image stops reaching is out of view rather than empty: it holds
  what it last showed, and an order on it keeps its place in the queue. A
  trade priced through it fills it only up to the trade's quantity. The
  [simulator README](../../crates/simulator/README.md#level-venues) has the
  full rules and each venue's measurements.
- Strategy simulation rejects a simulator on any other venue, including
  Databento.
- Fully filled orders are removed from the simulator, and pending cancels for
  that order are removed.

## Outputs

Strategy simulation writes three main CSV streams:

- `actions.csv`: Strategy submit, cancel, modify, and IOC decisions with
  decision context.
- `responses.csv`: simulated `accepted`, `rejected`, `cancel_accepted`,
  `cancel_rejected`, `expired`, and `fill` rows.
- `states.csv`: Strategy mode, PnL, drawdown, and fair-value validity
  snapshots. Positions are per instrument, so they are in `actions.csv`
  (`position_instr`) and `responses.csv` (`position_instr_after_fill`).

Response rows preserve the action-response model: a venue-facing action should
have a venue or simulator response row even when the response is stale and does
not apply to current order state. Rejection rows include a `response_detail`
reason id when the simulator has one.

The summary JSON reports aggregate PnL and instrument stats. For single-case
simulations, the top-level fields are `pnl`, `closed_usd`, and `instr_stats`.

## Batch And Multi-Instrument Simulation

A simulation config can specify either `simulator` for one executable
instrument or `simulators` for multiple executable instruments. Each simulator
owns the simulated book and pending requests for exactly one instrument.

In batch simulation, market data and Signal evaluation are shared across cases,
but each case has its own Strategy state, `OrderManager`, and simulator copy.
One strategy case cannot consume simulated liquidity from another case.

When multiple instrument simulators emit events, the multi-instrument wrapper
sorts polled events by event timestamp before returning them to the Strategy.

## Practical Interpretation

Use zero submit/cancel latency when you want an optimistic, event-ordering
smoke test. Use positive submit and cancel latency when you want the Strategy
to experience queue and cancellation risk on the replay timeline.

Use `fill_delta_vs_md_ms = 0` when the fill response should be visible at the
same timestamp as the market-data event that caused it.
Use a positive fill delta to model slower fill reports.
A negative delta uses simulator lookahead before the public replay cursor advances.
Set submit, cancel, and modify latency to at least the lookahead duration.
The strategy signal graph still sees only the public cursor.

See [Build A Strategy](../core-workflow/build-a-strategy.md),
[Config Schema](../reference/config-schema.md), and
[`crates/simulator/README.md`](../../crates/simulator/README.md).
