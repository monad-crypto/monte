# System Behavior

This document describes how the system for defining strategies and their subcomponents should work. It covers the JSON-facing abstractions used to define Strategies, Actors, Signals, Feeds, DataCapture specs, and post-trade analysis records.

A Strategy trades one base asset, also called the risk asset, against one quote asset, usually USDC.

## 1. Position Model And Objective

The Strategy tracks its own position in base units. This Strategy position is independent of the raw base token balance in the account that runs the Strategy.

By default, the Strategy starts flat:

```text
StrategyPosition = 0
```

If the Strategy should consider itself launched with an existing position, the Strategy JSON can specify:

```text
starting_position
```

Examples:

- If `starting_position = 0`, the Strategy starts flat.
- If `starting_position = -50,000 MON`, the Strategy starts short 50,000 MON.
- If `starting_position = +50,000 MON`, the Strategy starts long 50,000 MON.

The account's actual base inventory is an implementation detail. In practice, the process must still ensure that the account has enough base tokens to support spot DEX selling. The Strategy-level risk control is `max_short_position`: the maximum number of base units the Strategy may be short after accounting for current position and working offer-side orders.

Short exposure is measured as:

```text
ShortExposure = max(0, WorkingOfferQuantity - StrategyPosition)
```

where `WorkingOfferQuantity` is the total base quantity across working sell orders. New sell orders must not cause:

```text
ShortExposure > max_short_position
```

The Strategy's objective is to grow quote asset over time while controlling base inventory risk. It tries to do this by making positive expected value trades:

- It sells base above fair value.
- It buys base below fair value.
- It skews future orders based on inventory so it is biased toward returning to flat.

If the Strategy is long base, it prefers trades that sell base. If the Strategy is short base, it prefers trades that buy base. The Strategy should not try to maximize base exposure; base is the risk being managed, and quote is the asset the Strategy is trying to accumulate.

## 2. Strategy States

A Strategy can be in one of these states:

- `Normal`
- `ReducePosition`
- `Stopped`

In `Normal`, the Strategy may place orders that increase or decrease positional risk.

In `ReducePosition`, the Strategy may only place orders that reduce positional risk. If it is long, it may only sell. If it is short, it may only buy. Orders should be sized down when needed to avoid overshooting through flat.

In `Stopped`, the Strategy places no orders until a human operator manually re-enables it.

Two paused states may be added later:

- `NormalPaused`
- `ReducePositionPaused`

These paused states are intended for transient errors. A Strategy would move from `Normal` to `NormalPaused`, or from `ReducePosition` to `ReducePositionPaused`, while the transient error is present, then return to its prior active state when the error clears. For the initial system, these paused states are disabled: error cases move the Strategy to `Stopped`, requiring human re-enable.

## 3. Actors

A Strategy may have multiple Actors. An Actor is an execution component that reads shared Strategy-level state and decides whether to place orders.

Each Actor reads:

- Strategy position.
- Strategy state.
- Fair value and fair value validity.
- PnL and drawdown state.
- Valuation-layer health.

There are two kinds of Actors:

- A `Quoter` sends limit orders, typically passive.
- An `Aggressor` sends IOC orders.

All Actors share the same Strategy position. If one Actor buys or sells and changes `StrategyPosition`, every other Actor reacts to the new position. For example, a fill from one Quoter changes the skew used by all other Quoters and Aggressors.

Quoters and Aggressors differ in how they express desired trades:

- Quoters place resting passive orders and therefore need submit, cancel, and maintain logic.
- Aggressors place immediate-or-cancel orders and therefore have no concept of maintaining an existing order.

## 4. Fair Value And Edge

Fair value is the Strategy's estimate of the true exchange rate between base and quote. All orders are derived from fair value, and open positions are marked to fair value for PnL.

Fair value should be expressed in quote units per one base unit:

```text
FairValue = quote asset amount / 1 base asset
```

Example:

```text
FairValue(MON/USDC) = 5.50
```

Fair value may come from:

- A static/manual value for testing.
- The midpoint of the current Kuru orderbook.
- An external oracle.
- A proprietary Signal that blends multiple venues, oracle prices, and stale-data filters.

The fair value calculator also produces `is_valid`, a boolean indicating whether fair value is safe to use. If `is_valid = false`, the Strategy should enter `Stopped`.

If fair value crosses the prevailing bid or ask by more than a configured sanity threshold, the Strategy should warn and stop trading. This indicates that either fair value or market data may be wrong.

Edge is the difference between fair value and a tradable price. Positive edge means the trade is favorable relative to fair value.

For buying:

```text
BuyEdgeBps = (FairValue / BuyPrice - 1) * 10,000
```

For selling:

```text
SellEdgeBps = (SellPrice / FairValue - 1) * 10,000
```

Example:

```text
FairValue = 5.505
BuyPrice = 5.500
```

Buying at 5.500 has positive edge because the Strategy buys below fair value. Selling at 5.500 has negative edge because the Strategy sells below fair value.

## 5. Quoters: Passive Order Generation

Quoters are Actors that express desired trades as resting limit orders. Multiple Quoters can create layered liquidity at different sizes and edges, often called a wedding cake of quotes.

Each Quoter has these parameters:

```text
Quantity
BaselineEdgeBps
MaxPosition
PropSkewEntry
PropSkewExit
PropMaintain
```

Parameter meanings:

- `Quantity` is the passive order size in base units.
- `BaselineEdgeBps` is the edge the Quoter asks for when the Strategy is flat.
- `MaxPosition` is the inventory scale over which skew reaches its maximum effect.
- `PropSkewEntry` controls how much the Quoter widens the side that would increase position.
- `PropSkewExit` controls how much the Quoter tightens the side that would reduce position.
- `PropMaintain` controls how much edge the Strategy is willing to give up before canceling an existing passive order.

For each Quoter:

```text
PropOfMaxPosition = clamp(StrategyPosition / MaxPosition, -1, 1)
AbsPropOfMaxPosition = abs(PropOfMaxPosition)
```

When the Strategy is long, bids increase the long position and asks reduce it:

```text
BidEdgeBps = BaselineEdgeBps * (1 + AbsPropOfMaxPosition * PropSkewEntry)
AskEdgeBps = BaselineEdgeBps * (1 - AbsPropOfMaxPosition * PropSkewExit)
```

When the Strategy is short, asks increase the short position and bids reduce it:

```text
BidEdgeBps = BaselineEdgeBps * (1 - AbsPropOfMaxPosition * PropSkewExit)
AskEdgeBps = BaselineEdgeBps * (1 + AbsPropOfMaxPosition * PropSkewEntry)
```

The Quoter then generates one bid and one ask:

```text
RawBidPrice = FairValue * (1 - BidEdgeBps / 10,000)
RawAskPrice = FairValue * (1 + AskEdgeBps / 10,000)
```

Prices are rounded outward to the nearest valid tick:

```text
BidPrice = round_down_to_tick(RawBidPrice)
AskPrice = round_up_to_tick(RawAskPrice)
```

Outward rounding protects requested edge. A bid rounded upward pays more than intended. An ask rounded downward sells cheaper than intended.

### Submit Versus Maintain Edges

Fair value can move slightly around tick boundaries. If the bot cancels and submits a new order every time the ideal submit price changes by one tick, it can create excessive churn.

To avoid this, Quoters use separate submit and maintain thresholds:

```text
BidSubmitEdgeBps = BidEdgeBps
AskSubmitEdgeBps = AskEdgeBps

BidCancelEdgeBps = BidEdgeBps * (1 - PropMaintain)
AskCancelEdgeBps = AskEdgeBps * (1 - PropMaintain)
```

New orders are submitted at the submit edge. Existing orders are kept as long as their edge remains at least as good as the cancel edge.

For bids, an existing bid can be maintained if it is not too high relative to fair value. For asks, an existing ask can be maintained if it is not too low relative to fair value.

## 6. Aggressors: IOC Order Generation

Aggressors are Actors that express desired trades as immediate-or-cancel orders. They never leave resting liquidity on the book. If an Aggressor sends an order, the order should execute immediately against available liquidity or cancel the unfilled remainder.

Aggressors have a similar parameter structure to Quoters, but omit `PropMaintain` because there is no resting order to maintain:

```text
Quantity
BaselineEdgeBps
MaxPosition
PropSkewEntry
PropSkewExit
```

Parameter meanings:

- `Quantity` is the maximum IOC size in base units.
- `BaselineEdgeBps` is the edge required when the Strategy is flat.
- `MaxPosition` is the inventory scale over which skew reaches its maximum effect.
- `PropSkewEntry` controls how much the Aggressor widens the requirement for trades that increase position.
- `PropSkewExit` controls how much the Aggressor tightens the requirement for trades that reduce position.

For each Aggressor:

```text
PropOfMaxPosition = clamp(StrategyPosition / MaxPosition, -1, 1)
AbsPropOfMaxPosition = abs(PropOfMaxPosition)
```

When the Strategy is long, buys increase position and sells reduce it:

```text
RequiredBuyEdgeBps = BaselineEdgeBps * (1 + AbsPropOfMaxPosition * PropSkewEntry)
RequiredSellEdgeBps = BaselineEdgeBps * (1 - AbsPropOfMaxPosition * PropSkewExit)
```

When the Strategy is short, sells increase position and buys reduce it:

```text
RequiredBuyEdgeBps = BaselineEdgeBps * (1 - AbsPropOfMaxPosition * PropSkewExit)
RequiredSellEdgeBps = BaselineEdgeBps * (1 + AbsPropOfMaxPosition * PropSkewEntry)
```

The Aggressor converts the required edge into maximum buy and minimum sell prices:

```text
AggressorBuyPrice = FairValue * (1 - RequiredBuyEdgeBps / 10,000)
AggressorSellPrice = FairValue * (1 + RequiredSellEdgeBps / 10,000)
```

The Aggressor then compares those prices to executable book liquidity:

- If `AggressorBuyPrice` is greater than or equal to an available ask price, send an IOC buy.
- If `AggressorSellPrice` is less than or equal to an available bid price, send an IOC sell.
- If neither condition is true, do nothing.

Aggressors must respect Strategy state:

- In `Normal`, an Aggressor may buy or sell if the edge requirement is met.
- In `ReducePosition`, an Aggressor may only trade in the direction that reduces absolute `StrategyPosition`.
- In `Stopped`, an Aggressor sends no orders unless a separate emergency policy explicitly allows it.

## 7. Valuation Layer

The valuation layer contains Feeds, Signals, and the event loop that propagates updates through the dependency graph.

### Feeds

A Feed is associated with a single exchange-instrument tuple, such as `(Coinbase, MON/USD)`.

A Feed has:

- A `BuyBook`.
- A `SellBook`.
- One or more book update subscription lists.
- One or more trade update subscription lists.

`BuyBook` and `SellBook` are properties of the Feed and can be consulted at any time, not only while handling a market-data callback.

Each book consists of price levels ordered from best to worst:

- `BuyBook` levels are ordered from highest bid to lowest bid.
- `SellBook` levels are ordered from lowest offer to highest offer.

Each level may contain multiple orders. If the upstream source does not expose order granularity, the level contains one aggregate order with the full level size.

When new market data arrives, `MarketDataEngine` applies the normalized packet to the relevant Feed. The Feed stores the current book and its subscription lists; `MarketDataEngine` and `ValuationRuntime` orchestrate callback dispatch after the Feed has been updated. If the update includes book changes, subscribed Signals receive `on_book_update` with a `BookUpdate` message:

```text
BookUpdate = {
    timestamp,
    side,
    price,
    qty_before,
    qty_after,
    level   # optional: zero-indexed rank of price on `side` at the
            # time of the update; populated by parsers that publish
            # per-level deltas (e.g. Coinbase l2update).
}
```

When a venue publishes an incremental snapshot that touches multiple levels (for example a Coinbase `l2update` row), the parser emits one `BookUpdate` per level change, with `level` set to the affected level's rank on its side. All updates from the same source row share a single packet timestamp.

If the update includes trade changes, subscribed Signals receive `on_trade_update` with a `TradeUpdate` message:

```text
TradeUpdate = {
    timestamp,
    side,
    price,
    size
}
```

The update message describes the incremental change. Subscribers that need the full current book should read the Feed's `BuyBook` or `SellBook`.

Feed subscriber lists are derived from Signal dependency declarations and are walked in topological order according to the dependency graph described below.

### Signals And Subscribers

A Subscriber can subscribe to zero or more Feeds and zero or more Signals.

When a Subscriber is constructed, it declares the Feeds and Signals it depends on. For each Feed dependency, it subscribes to book updates, trade updates, or both. For each Signal dependency, it subscribes to notifications when that Signal changes.

The primary kinds of Subscribers are:

- Signals.
- Actors.
- DataCapture processes.

A Signal is a Subscriber that outputs a single value and an `is_valid` boolean. The value is only safe to consume when `is_valid = true`. A Signal may also maintain internal state. A Signal has its own subscription list containing Subscribers that depend on it.

Humans write code for new Signal types and add those definitions to this repo. Each Signal definition lives in a separate file. Signal families are registered by name.

Each Signal takes a JSON parameter set that controls its behavior. Example Signal parameters include `instrument`, `num_levels`, and `ema_length`. When a Signal initializes, it reads its JSON parameter set and makes the appropriate Feed or Signal subscriptions.

`PriceForSize` is a Signal that estimates the price available for a particular base size. For a given `target_qty`, it walks bid depth until that size can be sold, walks ask depth until that size can be bought, and returns the average of those two prices. It is valid only when both sides have enough displayed depth to satisfy `target_qty`.

Every Signal has an `id` specified in JSON. The ID takes this form:

```text
SignalName:<deterministic_identifier>
```

In the Python helper library, the deterministic identifier is generated from a hash of the Signal's parameters after recursively converting them to a sorted JSON representation. Constructing the same Signal twice with the same parameters must produce the same ID, even if the parameter dictionary was written in a different key order. Changing any parameter should produce a different ID.

When one Signal depends on another Signal, it refers to the dependency by the dependency Signal's `id`. Nested Signal objects in Python are therefore serialized as ID references in JSON. The referenced Signal definitions must also appear in the top-level `signals` list of the Strategy or DataCapture spec.

A Subscriber may implement:

```text
on_book_update
on_trade_update
on_signal_update
on_signal_valid_update
```

The base Subscriber implementation is a no-op for each method. Specific Signals and Actors override only the callbacks they need.

Signals and Actors are treated the same for Signal notifications. If either kind of Subscriber depends on a Signal, it can receive `on_signal_update` when that Signal's value changes and `on_signal_valid_update` when that Signal's `is_valid` state changes.

### Event Loop And Dependency Graph

During initialization, each Subscriber declares its dependencies. The system uses those declarations to build a dependency graph and topologically sort subscribers.

This ordering ensures that upstream Signals update before downstream Subscribers that depend on them. Each Subscriber is visited once during the Signal dependency update phase, but it may receive both `on_signal_update` and `on_signal_valid_update` during that visit.

Signals maintain separate dirty state for value changes and validity changes. If a Signal's value changes, its value dirty bit is set to true. If a Signal's `is_valid` boolean changes, its validity dirty bit is set to true.

For each market-data event, callback dispatch has two ordered phases:

1. Feed update phase.
2. Signal dependency update phase.

In the Feed update phase, `MarketDataEngine` updates the relevant Feed's `BuyBook` or `SellBook`. Then `ValuationRuntime` dispatches `on_book_update` or `on_trade_update` to each Signal directly subscribed to that Feed's book or trade updates. Feed callbacks are dispatched in topological order so that callbacks on upstream Feed dependencies run before downstream Subscribers that consume their resulting Signals.

If a Feed callback mutates a Signal's value, that Signal's value dirty bit is set. If it mutates a Signal's `is_valid` boolean, that Signal's validity dirty bit is set.

After all Feed callbacks for the market-data event are complete, the system enters the Signal dependency update phase. It walks Signals and Actors in topological order exactly once.

For each Signal or Actor in that topological walk:

- If any dependency Signal's value dirty bit is set, it receives `on_signal_update`.
- After that, if any dependency Signal's validity dirty bit is set, it receives `on_signal_valid_update`.

If a Signal mutates its own value while responding to `on_signal_update`, that Signal's value dirty bit is set immediately. As the system continues walking the same topological order, downstream Signals and Actors that depend on that newly dirty Signal may also receive `on_signal_update` during the same Signal dependency update phase.

Similarly, if a Signal mutates its own `is_valid` state while responding to either `on_signal_update` or `on_signal_valid_update`, that Signal's validity dirty bit is set immediately, and downstream Subscribers encountered later in topological order may receive `on_signal_valid_update` during the same Signal dependency update phase.

The ordering is local to each Subscriber: if both dependency value and dependency validity changed, `on_signal_update` is delivered first, then `on_signal_valid_update`, before the system moves on to the next Subscriber in topological order.

Actors are typically near the end of the topological order. They usually depend on high-level Signals, and nothing usually depends on Actors.

DataCapture processes are terminal subscribers. A DataCapture process subscribes to Feeds through its Samplers and depends on the Signals it records as columns. It must run after the Signal dependency update phase for a packet, so a captured row always sees the final Signal values for that packet.

In the Rust implementation, live and historical modes share the downstream packet path through `MarketDataEngine`. Historical mode uses `HistoricalMarketDataReader` to read per-instrument Avro streams and `HistoricalReplayRun` to merge the configured feed streams without reordering packets inside a feed. Live mode should use an equivalent live reader or adapter outside `MarketDataEngine`.

```mermaid
flowchart TD
    Live[Live exchange packet source] --> LiveReader[Live reader or adapter]
    Historical[Historical normalized files] --> HistoricalReader[HistoricalMarketDataReader]
    HistoricalReader --> Replay[HistoricalReplayRun]
    LiveReader --> Packet[MarketDataPacket]
    Replay --> Packet
    Packet --> Engine[MarketDataEngine]
    Engine --> Feed[Feed update]
    Feed --> Signals[Signals in topological order]
    Signals --> Actors[Strategy Actors]
    Signals --> Capture[DataCapture terminal subscriber]
```

## 8. PnL Monitor

The PnL monitor is a Strategy component that detects when the Strategy is losing money relative to its high-water mark. It accounts for both realized quote gains/losses and the marked value of open base inventory.

### PnL Calculation

Strategy PnL starts at zero when the process launches. The Strategy tracks realized quote PnL from fills and marks its current base position to fair value.

If `starting_position` is nonzero, the Strategy records the launch fair value as the initial mark for that starting position. This makes PnL equal to zero at launch while still allowing future fair value changes in the starting position to affect PnL.

```text
InitialPositionValue = starting_position * LaunchFairValue
PnL = RealizedQuotePnL + StrategyPosition * FairValue - InitialPositionValue
```

Examples:

- If `starting_position = 0` and no fills have occurred, `PnL = 0`.
- If `starting_position = -50,000 MON`, `LaunchFairValue = 5.00`, and current `FairValue = 5.50`, then the marked PnL from the starting short is `-25,000 USDC`.
- If the Strategy sells 1,000 MON at 5.60 with zero fee, realized quote PnL increases by `5,600 USDC`, and Strategy position decreases by `1,000 MON`.

The high-water mark is the maximum observed Strategy PnL since launch or since the operator reset the high-water mark.

```text
HighWaterMark = max(HighWaterMark, CurrentPnL)
Drawdown = HighWaterMark - CurrentPnL
```

The human operator can reset the high-water mark from the UI. Resetting the high-water mark acknowledges the current PnL state as the new reference point for future drawdown checks.

### Drawdown Modes

The Strategy has two drawdown parameters:

```text
Drawdown_Reduce
Drawdown_Shutdown
```

`Drawdown_Reduce` is the smaller threshold. When drawdown from the high-water mark is greater than or equal to `Drawdown_Reduce`, the Strategy enters `ReducePosition`.

`Drawdown_Shutdown` is the larger threshold. When drawdown from the high-water mark is greater than or equal to `Drawdown_Shutdown`, the Strategy enters `Stopped`.

Required parameter relationship:

```text
0 <= Drawdown_Reduce <= Drawdown_Shutdown
```

If both values are zero, drawdown controls are disabled. In production, shutdown should always be enabled.

`ReducePosition` prevents the Strategy from increasing risk while still allowing it to work back toward flat:

- If long, it may place asks but not bids.
- If short, it may place bids but not asks.
- If flat, it should generally place no new orders until the operator resets the mode or PnL recovers according to the configured policy.

`Stopped` means:

- The Strategy places no new passive orders.
- The Strategy sends no IOC orders unless a separate emergency policy explicitly allows it.
- Existing live orders should be canceled.
- Human review is required before resuming.

## 9. Strategy Config

The generated Strategy JSON fully specifies the Strategy.

It has these top-level keys:

- `actors`: a list of Actor configs.
- `signals`: a generated list of Signal configs referenced by Actor valuations.
- `starting_position`: optional Strategy starting position in base units. Defaults to `0`.
- `max_short_position`: optional absolute maximum short exposure in base units, measured across Strategy position and working offer-side orders.
- `pnl_monitor_params`: PnL monitor parameters.

In the Python helper library, `Strategy` is constructed from Actors and PnL monitor parameters. It does not take an explicit `signals` parameter. The top-level `signals` list is derived from the Signal dependencies referenced by Actor valuations.

An Actor config has these fields:

- `type`: `Quoter` or `Aggressor`.
- `instrument`: the instrument the Actor trades.
- `quantity`: order size in base units.
- `max_position`: maximum intended long or short Strategy position, in base units.
- `baseline_edge_bps`: edge required when the Strategy is flat.
- `prop_skew_entry`: skew applied to trades that increase position.
- `prop_skew_exit`: skew applied to trades that reduce position.

If the Actor is a `Quoter`, it also has:

- `prop_maintain`: edge-maintenance threshold for resting orders.

A Signal config has these fields:

- `id`: unique Signal identifier of the form `SignalName:<deterministic_identifier>`.
- `type`: name of the Signal family.
- Additional Signal-specific parameters passed to Signal initialization.

`pnl_monitor_params` has these fields:

- `drawdown_reduce`: reduce-position drawdown threshold, in dollars.
- `drawdown_shutdown`: shutdown drawdown threshold, in dollars.

## 10. Post-Trade Analysis Data

The Strategy should save enough data to reconstruct why it acted and how fills performed relative to the information available at the time. This data is separate from operational logs. Operational logs explain what the system is doing now; post-trade analysis data supports later analysis of edge quality, adverse selection, fill quality, Actor behavior, and PnL attribution.

There are two kinds of post-trade analysis data:

- Action data.
- Fill data.

### Action Data

Action data records what the Strategy saw when it submitted or canceled an order.

An action record should be written for every order action:

- Submit a passive limit order.
- Cancel a passive limit order.
- Submit an IOC order.
- Cancel orders as part of a batch.

The goal is to reconstruct the decision context at the moment of action. Each action record should include:

- Timestamp.
- Strategy ID.
- Actor ID.
- Actor type: `Quoter` or `Aggressor`.
- Strategy state: `Normal`, `ReducePosition`, or `Stopped`.
- Action type: `submit`, `cancel`, or `ioc_submit`.
- Order identifier, if known.
- Side.
- Price.
- Quantity.
- Order type and time-in-force.
- Strategy position at action time.
- Value of the Signal used as fair value by the Actor.
- Fair value `is_valid`.
- Book best bid, best bid quantity, best ask, and best ask quantity at action time.


### Fill Data

Fill data records what the Strategy saw when an order received a fill.

The goal is to measure execution quality and post-trade edge using the relevant Actor's view at fill time. Each fill record should include:

- Timestamp.
- Strategy ID.
- Actor ID for the Actor that owned the filled order.
- Actor type: `Quoter` or `Aggressor`.
- Order identifier.
- Transaction hash of the fill
- Fill side.
- Fill price.
- Fill quantity.
- Remaining order quantity after the fill, if applicable.
- Fee amount
- Strategy position after the fill
- Fair value for the relevant Actor at fill time.
- Fair value `is_valid` at fill time.
- Book best bid, best bid quantity, best ask, and best ask quantity at fill time.

Fill edge should be computed with the same sign convention as order-generation edge:

```text
BuyFillEdgeBps = (FairValueAtFill / FillPrice - 1) * 10,000
SellFillEdgeBps = (FillPrice / FairValueAtFill - 1) * 10,000
```

## 11. Data Capture

To aid in training strategies, the system also includes a module for generating datasets. This allows the user to capture the values of
any number of Signals at any kinds of sampling points.

A DataCapture spec is a JSON object with several params:
- samplers
- signals
- feeds
- output_path
- output_format

This produces a dataset with len(signals) columns, with one row each time any of the samplers fires. Timestamps in output rows are integer nanoseconds since the Unix epoch. The current SignalDump implementation writes `csv`; `hdf5` or another columnar production output remains planned.

Samplers include:
- BookSampler (takes an instrument plus bbo_price_only and bbo_quantity_only params. If bbo_price_only is True, it fires on best bid or offer price changes. If bbo_price_only is False and bbo_quantity_only is True, it fires on best bid or offer price or quantity changes. If both are False, it fires on any book update.)
- TradeSampler (takes an instrument and a param called min_quantity - if nonzero, this filters to only fire on trades of a certain size)
- ClockSampler (takes a param called interval_ms)

Signals include:

- a `BookField` Signal can select a field from a book level:
  - `instrument`
  - `side`: `bid` or `ask`
  - `field`: `price` or `quantity`
  - `level`: zero-indexed book level
- `BlockchainAttr` Signals expose Kuru blockchain metadata for an instrument. Supported `attr` values are `BlockNumber`, `TransactionIndex`, and `LogIndex`.
- `TradeAttrImpulse` Signals expose trade-event attributes for an instrument. Supported `attr` values are `side`, `price`, `quantity`, and `signed_quantity`.


## 12. Languages

The system - both for running a strategy and for doing data captures - should be written in rust.

There is also a python library for preparing jsons for DataCapture or for Strategies. Here is an example script that should work:

DataCapture:

```python
from data_capture import DataCaptureSpec, Capturer
from signals import PriceForSize

sizes = [1000, 5000, 10000]
pfss = [PriceForSize(instrument='COINBASE.MONUSD', target_qty=x) for x in sizes]

samplers = [
    {
        'type': 'BookSampler',
        'instrument': 'COINBASE.MONUSD',
        'bbo_price_only': True,
        'bbo_quantity_only': False,
    },
    {
        'type': 'TradeSampler',
        'instrument': 'COINBASE.MONUSD',
        'min_quantity': 1000,
    }
]


dc = DataCaptureSpec(signals=pfss, samplers=samplers, init_ts=..., start_ts=..., end_ts=...)
data = Capturer.capture_data(dc)  # this invokes the binary

signal_1 = data.signals[0]
```

`init_ts` is the first requested replay timestamp. `start_ts` is the first timestamp
eligible for CSV output, so the dump can warm feeds and Signals before writing rows.

The generated DataCapture JSON includes deterministic Signal IDs:

```json
{
  "signals": [
    {
      "id": "PriceForSize:...",
      "type": "PriceForSize",
      "instrument": "COINBASE.MONUSD",
      "target_qty": 1000
    }
  ]
}
```

Strategy formulation:

```python
from actors import Quoter, Aggressor
from signals import PriceForSize, Midpoint, LinearCombination

instr = 'KURU.MONUSDC'

weights = [0.8, 0.2]
signals = [PriceForSize(instrument='COINBASE.MONUSD', target_qty=10000), Midpoint(instrument='OKX.MONUSDT')]
fair_value = LinearCombination(weights=weights, signals=signals)

quoter = Quoter(
    valuation=fair_value,
    instrument=instr,
    quantity=1000,
    max_position=100_000,
    baseline_edge_bps=2,
    prop_skew_entry=0.5,
    prop_skew_exit=0.25,
    prop_maintain=0.3,
)
aggressor = Aggressor(
    valuation=fair_value,
    instrument=instr,
    quantity=1000,
    max_position=100_000,
    baseline_edge_bps=1,
    prop_skew_entry=0.3,
    prop_skew_exit=0.15,
)

strategy = Strategy(
    actors=[quoter, aggressor],
    starting_position=0,
    max_short_position=500_000,
    pnl_monitor_params={'drawdown_reduce': 500, 'drawdown_shutdown': 1500},
)
json_str = strategy.to_json()  # this can be run with the binary
```

In the generated JSON, `fair_value` contains references to the dependency Signal IDs rather than inline nested Signal definitions:

```json
{
  "id": "LinearCombination:...",
  "type": "LinearCombination",
  "weights": [0.8, 0.2],
  "signals": [
    "PriceForSize:...",
    "Midpoint:..."
  ]
}
```
