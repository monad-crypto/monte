# Execution And Simulator Semantics

How strategy simulation runs a Strategy against the exchange simulator. The
order lifecycle shared with live trading is in
[Order Management](order-management.md).

## Simulation Loop

Each replay step:

1. Historical replay emits a market-data packet or `TimeClock` tick.
2. The simulation handler advances the simulator to that timestamp and polls
   any due order events.
3. The Strategy processes the packet or tick through the same Signal, Actor,
   and `OrderManager` path as live trading.
4. Accepted Actor intents become `OrderRequest`s; `StrategyRunner` sends them
   to the simulator and writes action records.
5. The handler advances the simulator again to the same timestamp and polls
   newly due responses.

- Follow-up intents from order events (a fill may make an Actor cancel,
  replace, or submit) take the same path.
- Replay uses the same `VenueEventLoop` and `MarketDataEngine` path as signal
  sampling and live trading.
- If `init_ns` is earlier than `start_ns`, packets and clock callbacks before
  `start_ns` warm up Feed and Signal state without sending orders.

## Simulator Time

The simulator runs on the replay timeline (packet and `TimeClock` timestamps),
not the wall clock.

- Pending simulator work is emitted at the first replay timestamp at or after
  its visibility time.
- The simulator sees each packet before the Strategy does, so a fill the
  packet causes (if visible by its timestamp) reaches the Strategy before that
  packet's Signal updates.
- At the end of a run, responses due by `end_ns` are flushed.

## Latency Parameters

Each simulator config has one executable instrument and these timing fields:

| Field | Default | Meaning |
| --- | --- | --- |
| `submit_latency_to_md_ms` | `0` | Delay from a submit decision until the order is visible on the replay timeline. |
| `cancel_latency_to_md_ms` | `0` | Delay from a cancel decision until the cancel reaches the simulated exchange. |
| `modify_latency_to_md_ms` | `cancel_latency_to_md_ms` | Delay from a modify decision until it reaches the simulated exchange. |
| `fill_delta_vs_md_ms` | `0` | Shift of the fill response timestamp relative to the market-data event that caused the fill. May be negative. |
| `level_cancel_ahead_exponent` | `2` | On a level venue, the share of a level's cancel taken from ahead of a simulated order is `(ahead / level) ^ exponent`. See [fills](#submit-cancel-modify-and-fill-behavior). |

Request latencies are nonnegative: a submit sent at `t` with
`submit_latency_to_md_ms = 400` can be accepted, match, or rest from
`t + 400ms`. Zero latency is an optimistic smoke test; positive latency exposes
the Strategy to queue and cancellation risk.

A negative `fill_delta_vs_md_ms` models private execution responses arriving
before the public packet that revealed the trade. The simulator then processes
market data `-fill_delta_vs_md_ms` ahead of the Strategy, releasing responses
timestamped `<= t` before the Strategy processes public time `t`:

- The Strategy still sees Signals and books only at the public replay cursor.
- Submit, cancel, and modify latency must each be `>= -fill_delta_vs_md_ms`,
  or the config is rejected, so requests cannot change exchange state inside
  the already-processed lookahead.
- Fill timestamps are clamped to the order's acceptance timestamp.

## Submit, Cancel, Modify, And Fill Behavior

Submits (GTC limit and IOC):

- Scheduled at `request.timestamp + submit_latency_to_md_ms`.
- Duplicate local order IDs are rejected.
- Post-only orders that would cross real resting liquidity are rejected, and
  feed the live submit-reject policy, so they can block a side or stop the
  Strategy mid-replay; see
  [Submit Rejects](../architecture/prod-strategy-architecture.md#submit-rejects).
- Otherwise `Accepted` is emitted at visibility time, and the order is attached
  behind the last real order known at its price level.
- A crossing order matches real resting liquidity immediately at visibility
  time. An IOC then emits `Expired` for any unfilled remainder.

Cancels:

- For an order that is live or pending submission, scheduled at
  `request.timestamp + cancel_latency_to_md_ms`.
- Arriving before a pending submit is visible: the submit is removed and
  `CancelAccepted` is emitted.
- Unknown order at request time: `CancelRejected` immediately.
- Order gone before the cancel arrives: `CancelRejected` at cancel visibility
  time.

Modifies (a new order with its own internal order ID and the old order's
exchange order ID):

- At visibility time the old order leaves the book (`CancelAccepted`) and the
  new one rests at the back of its price level (`Accepted`). A crossing
  replacement can match immediately.
- A post-only replacement that would cross is rejected and the old order stays
  resting: `CancelRejected` with the batch rollback reason, then `Rejected`.
- If the old order is already gone (e.g. fully filled), only the new order is
  rejected, with `replaced order already left the book`.
- A cancel of the new order that arrives before the modify cancels both.

Fills are driven by market data:

- Trades through a simulated limit price fill eligible simulated orders.
- Trades at the order's price fill it once its queue attachment is no longer
  ahead of it.
- Order-by-order venues (Kuru, KURU2, Perpl, Drake, Crystal): the simulated
  order queues behind the venue's named orders.
- Level venues (Binance, Bybit, Coinbase, HelloTrade, Hyperliquid, Lighter,
  OKX): a simulated order keeps an estimate of the real quantity ahead of it.
  Trades at its price take from that first; a level drop that trades do not
  explain is a cancel, split by `level_cancel_ahead_exponent`; a rise joins
  behind. A level beyond the venue's visible depth holds what it last showed.
  Full rules, including Coinbase and Hyperliquid books that lead their trades:
  [simulator README](../../crates/simulator/README.md#level-venues).
- Strategy simulation rejects a simulator on any other venue, including
  Databento.
- A fully filled order is removed from the simulator, along with its pending
  cancels.
- The simulator records zero fees.

## Batch And Multi-Instrument Simulation

- A simulation config sets `simulator` for one executable instrument or
  `simulators` for several. Each simulator owns the simulated book and pending
  requests of exactly one instrument.
- With several simulators, polled events are sorted by event timestamp before
  they reach the Strategy.
- In batch simulation, replay and Signal evaluation are shared across cases;
  each case has its own Strategy state, `OrderManager`, and simulator copy, so
  cases cannot consume each other's simulated liquidity.

## Outputs

Simulation writes `actions.csv`, `responses.csv`, `states.csv`, and a summary
JSON; see [Build A Strategy](../core-workflow/build-a-strategy.md#outputs) and,
for row contents, [Post-Trade Analysis](../core-workflow/post-trade-analysis.md).

See also [Config Schema](../reference/config-schema.md) and
[`crates/simulator/README.md`](../../crates/simulator/README.md).
