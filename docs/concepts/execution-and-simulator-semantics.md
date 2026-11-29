# Execution And Simulator Semantics

- **Simulation runs the Strategy unchanged.** Signals, Actors, and the order
  manager take the same path as live; the exchange simulator answers in the
  same order-event shape a live venue does.
- **The simulator runs on replay time, not the wall clock.** A request becomes
  visible after its latency (`submit_latency_to_md_ms`,
  `cancel_latency_to_md_ms`, `modify_latency_to_md_ms`, all `0` by default),
  and a fill is stamped from the market data that caused it.
- **Fills come only from recorded market data:** a trade through a simulated
  price, or a trade at its price once the queue ahead is gone. On a level
  venue the queue ahead is an estimate.
- **Rejects count as they do live.** A post-only order that would cross is
  rejected and feeds the submit-reject policy, so it can block a side or stop
  the Strategy mid-replay.
- **Each simulated instrument cancels like its live venue:** a Kuru, KURU2,
  or Perpl order waits for its ack before it can be canceled.
- **Simulated fills pay the instrument's fees** (its venue's lowest-volume
  tier unless `fees_bps` overrides it) but no gas.
- **Batch cases share replay and Signals** but each has its own simulator, so
  cases never take each other's liquidity.

Queue and fill rules: [Simulator Fill Model](simulator-fill-model/README.md).
Order IDs, states, and modifies: [Order Management](order-management.md).

## Contents

- [Simulation Loop](#simulation-loop)
- [Simulator Time](#simulator-time)
- [Latency Parameters](#latency-parameters)
- [Submit, Cancel, Modify, And Fill Behavior](#submit-cancel-modify-and-fill-behavior)
- [Batch And Multi-Instrument Simulation](#batch-and-multi-instrument-simulation)
- [Outputs](#outputs)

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

- Order events can produce follow-up intents (a fill may make an Actor cancel,
  replace, or submit). They take the same `OrderManager`, simulator, action,
  and response path.
- The Strategy consumes simulator `OrderEvent`s exactly as it consumes live
  venue events.
- Replay goes through the shared `VenueEventLoop` and the same
  `MarketDataEngine` path as signal sampling and live strategy code.
- If `init_ns` is earlier than `start_ns`, packets and clock callbacks before
  `start_ns` warm up Feed and Signal state without sending orders.

## Simulator Time

The simulator runs on the replay timeline, not the wall clock: nanosecond
timestamps of historical market-data packets and scheduled `TimeClock` ticks.

- Pending simulator work becomes visible when the handler calls
  `advance_to(timestamp)` with a timestamp at or after its visibility time. If
  no packet or tick lands exactly on it, it is emitted on the next replay
  timestamp past it.
- The simulator sees each market-data packet before the Strategy does, so a
  fill caused by the packet, if visible at or before the packet timestamp, is
  polled before the Strategy processes that packet's Signal updates.
- At the end of a run, the runner advances to `end_ns` and polls once more, so
  responses due inside the window are flushed.
- A filled order leaves the simulated book at the source market-data
  timestamp that filled it, whatever its fill notification timestamp. The
  simulator never creates synthetic market-data updates; its order and fill
  events are recorded apart from source market data.

## Latency Parameters

Each simulator config has one executable instrument and these timing fields:

| Field | Default | Meaning |
| --- | --- | --- |
| `submit_latency_to_md_ms` | `0` | Delay from a submit decision until the order is visible on the replay timeline. |
| `cancel_latency_to_md_ms` | `0` | Delay from a cancel decision until the cancel reaches the simulated exchange. |
| `modify_latency_to_md_ms` | `cancel_latency_to_md_ms` | Delay from a modify decision until it reaches the simulated exchange. |
| `fill_delta_vs_md_ms` | `0` | Shift of the fill response timestamp relative to the market-data event that caused the fill. May be negative. |
| `level_cancel_ahead_exponent` | `2` | On a level venue, the share of a level's cancel taken from ahead of a simulated order is `(ahead / level) ^ exponent`. See [fills](#submit-cancel-modify-and-fill-behavior). |

Request latencies are nonnegative delays: a submit sent at `t` with
`submit_latency_to_md_ms = 400` can be accepted, match, or rest from
`t + 400ms`.

`fill_delta_vs_md_ms`:

- `0`: the fill is visible at the timestamp of the market-data event that
  caused it.
- Positive: slower fill reports.
- Negative: private execution responses arrive before the public packet that
  revealed the trade. The simulator then runs with a private market-data
  lookahead of `-fill_delta_vs_md_ms`: before the Strategy processes a public
  packet or `TimeClock` at `t`, the simulator has processed market data through
  `t - fill_delta_vs_md_ms` and releases responses timestamped `<= t`.
  - The Strategy still evaluates Signals and books only at the public replay
    cursor; lookahead packets do not reach it early.
  - Submit, cancel, and modify latency must each be `>= -fill_delta_vs_md_ms`,
    or the simulator rejects the config. This keeps requests sent at public
    time `t` from changing exchange state inside the already-processed
    lookahead window.
  - Fill timestamps are clamped to the order's acceptance timestamp: fills can
    precede public market data, not the order's acceptance.

Choosing values:

- Zero submit and cancel latency: an optimistic event-ordering smoke test.
- Positive submit and cancel latency: the Strategy experiences queue and
  cancellation risk on the replay timeline.

## Submit, Cancel, Modify, And Fill Behavior

Submits (GTC limit and IOC):

- Scheduled at `request.timestamp + submit_latency_to_md_ms`.
- Duplicate local order IDs are rejected.
- Post-only orders that would cross real resting liquidity are rejected. These
  rejects feed the same submit-reject policy as live trading, so repeated
  rejects can block a side or stop the Strategy mid-replay; see
  [Submit Rejects](../architecture/prod-strategy-architecture.md#submit-rejects).
- Otherwise `Accepted` is emitted at visibility time, and the order is attached
  behind the last real order known at its price level.
- A crossing order matches real resting liquidity immediately at visibility
  time. An IOC then emits `Expired` for any unfilled remainder.

Cancels:

- For an order that is resting or pending submission, scheduled at
  `request.timestamp + cancel_latency_to_md_ms`.
- Arriving before a pending submit is visible: the submit is removed and
  `CancelAccepted` is emitted.
  The simulator takes such a cancel on any instrument. Strategy simulation
  never sends one on a Kuru, KURU2 or Perpl instrument, because its runtime
  options give each simulated instrument its live venue's cancel rule (see
  [Order Management](order-management.md#one-cancel-in-flight)). Another
  harness gets the same rule only when it sets it.
- Unknown order at request time: `CancelRejected` immediately.
- Order gone before the cancel arrives: `CancelRejected` at cancel visibility
  time.
- An order that has fully filled is refused with the already-filled reason
  (`ORDER_ALREADY_FILLED_REASON`), as a live venue refuses it, so the order
  manager waits in `PendingFill` for the fill. Any other order that is not
  resting is refused as `unknown_simulated_order`.

Modifies (a new order with its own internal order ID and the old order's
exchange order ID) follow the instrument's venue, from the venue capability
table (`algo_mm_core::venue_capabilities`):

- At visibility time the old order leaves the book (`CancelAccepted`) and the
  new one rests at the back of its price level (`Accepted`). A crossing
  replacement can match immediately.
- A post-only replacement that would cross is rejected. Where the venue does
  both or neither (Crystal, Perpl, and venues without an order adapter) the
  old order stays resting: `CancelRejected` with the batch rollback reason,
  then `Rejected`. On KURU2 and Hyperliquid the old order is canceled anyway:
  `CancelAccepted`, then `Rejected`.
- If the old order is already gone (e.g. fully filled), only the new order is
  rejected, with `replaced order already left the book`.
- On a venue that pipelines modifies (Hyperliquid), a modify can name the new
  order of a modify not yet visible; it applies once that one has. Elsewhere
  the old order must be resting when the modify is sent.
- A cancel of the new order that arrives before the modify cancels both, and
  on Hyperliquid every order of a chain of pending modifies.

Fills are driven by market data:

- Trades through a simulated limit price fill eligible simulated orders.
- Trades at the order's price fill it once its queue attachment is no longer
  ahead of it.
- Order-by-order venues (Kuru, KURU2, Perpl, Drake, Crystal): the simulated
  order queues behind the venue's named orders.
- Level venues (Binance, Bybit, Coinbase, HelloTrade, Hyperliquid, Kraken,
  Lighter, OKX) send levels, as images of every level or as changes to the
  levels that moved. A simulated order keeps an estimate of the real quantity
  ahead of it:
  - Trades at its price take from that first.
  - A level drop that trades do not explain is a cancel, split by
    `level_cancel_ahead_exponent`; a rise joins behind.
  - On Coinbase and Hyperliquid, whose book can show a trade before the trade
    arrives, a trade that follows the drop it explains takes the front of the
    queue instead.
  - A level an image stops reaching is out of view, not empty: it holds what it
    last showed, and an order on it keeps its queue place. A trade priced
    through it fills it only up to the trade's quantity.
  - Full rules and each venue's measurements:
    [Simulator Fill Model](simulator-fill-model/level-venues.md).
- Strategy simulation rejects a simulator on any other venue, including
  Databento.
- A fully filled order is removed from the simulator, along with its pending
  cancels.
- A passive fill pays the instrument's maker fee and any other fill its taker
  fee, in bps of the fill's notional. The simulator charges no gas.

## Batch And Multi-Instrument Simulation

- A simulation config sets `simulator` for one executable instrument or
  `simulators` for several. Each simulator owns the simulated book and pending
  requests of exactly one instrument.
- With several simulators, polled events are sorted by event timestamp before
  they reach the Strategy.
- In batch simulation, replay (one `VenueEventLoop`, one `MarketDataEngine`)
  and Signal evaluation are shared across cases. Each case has its own Strategy
  state, `OrderManager`, and simulator copy, so one case cannot consume another
  case's simulated liquidity.

## Outputs

Simulation prints a summary JSON, and writes whichever of `summary.json`,
`actions.csv`, `responses.csv`, `fills.csv`, and `states.csv` its output
names (from Python, always the summary); see
[Build A Strategy](../core-workflow/build-a-strategy.md#outputs).
What each action and response row contains, including stale responses, is in
[Post-Trade Analysis](../core-workflow/post-trade-analysis.md).

See also [Config Schema](../reference/config-schema.md) and the
[Simulator Fill Model](simulator-fill-model/README.md), the full queue and fill
rules.
