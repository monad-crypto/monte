# Rust System Architecture

This document describes the target Rust architecture for running Strategies and DataCapture jobs defined by the JSON formats described in [system-behavior.md](system-behavior.md).

The Rust system is the execution and validation layer. The Python library is a convenience layer for generating JSON specs; Rust must not rely on Python objects or Python-side validation being correct.

## 1. Goals

The Rust system should provide:

- Deterministic startup from JSON Strategy and DataCapture specs.
- A shared valuation engine for live trading, replay, and data capture.
- Low-churn passive quoting and IOC aggression based on the same fair value semantics.
- Strategy-level risk controls, including drawdown-based `ReducePosition` and `Stopped` modes.
- Complete post-trade action and fill records for later analysis.
- Clear separation between exchange-specific adapters and strategy logic.

Non-goals for the first version:

- Cross-strategy portfolio optimization.
- Multi-account netting.
- Distributed execution across multiple machines.
- Dynamic loading of arbitrary user code at runtime.

## 2. Current Workspace Layout

The system is organized as a Rust workspace with small crates that have explicit ownership boundaries.

```text
crates/
  actors/
  bot/
  core/
  config/
  execution/
  feed/
  historical_data/
  kuru/
  post_trade/
  strategy/
  valuation/

current binaries:
  crates/bot/src/bin/algo_mm_bot.rs
  crates/historical_data/src/bin/kuru_historical_market_data_writer.rs
  crates/historical_data/src/bin/coinbase_market_data_writer.rs
  crates/historical_data/src/bin/hyperliquid_market_data_writer.rs
  crates/historical_data/src/bin/signal_dump.rs
  crates/historical_data/src/bin/feed_replay.rs
```

Future publisher or dedicated data-capture processes may move into separate crates or binaries, but the current shipped implementation keeps normalized file writers, SignalDump, and replay inspection in `historical_data`.

### `core`

Shared domain types with no exchange, strategy, or persistence dependencies.

Responsibilities:

- `InstrumentId`, `ExchangeId`, `FeedId`, `SignalId`, `ActorId`, `StrategyId`.
- `Side`, `OrderType`, `TimeInForce`, `OrderId`, `ClientOrderId`, `VenueOrderId`.
- Price, quantity, notional, basis-point, timestamp, and tick-size types.
- `BookLevel`, `BookSnapshot`, `Trade`, `Bbo`.
- Common error types and validation helpers.

The first implementation should use a fixed-point decimal representation for prices and quantities. Floating point should be avoided in order placement, PnL accounting, and persistence schemas.

### `config`

Serde-facing JSON schema structs and validation.

Responsibilities:

- Parse top-level bot JSON that binds a Strategy to one venue and one post-trade sink.
- Parse Strategy JSON.
- Parse DataCapture JSON.
- Validate unique Signal IDs and Actor IDs.
- Validate Signal dependency references.
- Validate required fields by `type`.
- Validate drawdown parameters.
- Validate that referenced Feeds can be constructed.
- Validate that all Strategy Actors target the configured venue instrument for the first live runner.
- Build typed runtime configs from JSON configs.

The JSON field for Signal family is `type`, not `name`.

### `feed`

Feed construction, market data normalization, and local order book maintenance.

Responsibilities:

- Define the `Feed` abstraction.
- Maintain normalized `BuyBook` and `SellBook` state.
- Store book levels ordered from best to worst.
- Store one or more orders per level, using an aggregate order when the venue does not expose order-level detail.
- Convert exchange-specific messages into internal `BookUpdate` and `TradeUpdate` messages.
- Include the event timestamp on every `BookUpdate` and `TradeUpdate`.
- Own subscription lists for book and trade updates.
- Expose read-only book views to Signals, Actors, and post-trade record builders.

### `valuation`

Signal implementations and the dependency graph.

Responsibilities:

- Define the `Signal` trait.
- Register Signal families by `type`.
- Instantiate Signals from JSON.
- Resolve Signal dependencies by ID.
- Build and topologically sort the valuation graph.
- Propagate dirty Signal value and validity updates after Feed events.
- Expose current Signal values and `is_valid`.

### `actors`

Quoter and Aggressor implementations.

Responsibilities:

- Define the `Actor` trait.
- Implement `Quoter`.
- Implement `Aggressor`.
- Convert Strategy state, fair value, inventory, and book state into `OrderIntent`s.
- Avoid direct exchange calls. Actors produce desired actions; execution is handled elsewhere.

### `strategy`

Strategy runtime and risk state.

Responsibilities:

- Own Strategy state: Strategy-relative position, realized quote PnL, starting position, high-water mark, short-exposure limits, and mode.
- Own all Actors for one Strategy.
- Provide `StrategyRunner`, which connects `StrategyEngine`, an `ExecutionVenue`, and a post-trade sink.
- Apply PnL monitor transitions.
- Gate Actor output according to `Normal`, `ReducePosition`, and `Stopped`.
- Cancel existing orders when entering `Stopped`.
- Provide the operator control surface for high-water mark reset and manual re-enable.

### `execution`

Order lifecycle management independent of venue specifics.

Responsibilities:

- Accept `OrderIntent`s from the Strategy runtime.
- Produce stable client order IDs.
- Route limit, cancel, and IOC requests to venue adapters.
- Track live order state.
- Match acknowledgements, rejects, cancels, and fills back to Actors.
- Emit execution events for Strategy state updates and post-trade persistence.
- Define the `ExecutionVenue` trait that exchange-specific adapters implement.

### `kuru`

Kuru Exchange adapter crate.

Responsibilities:

- Implement the market data adapter for Kuru instruments.
- Implement the execution venue adapter for Kuru order entry.
- Keep Kuru request/response encoding out of generic Strategy, Actor, and Execution code.
- Handle Kuru-specific authentication, signing, connection management, order encoding, and response decoding.
- Normalize all Kuru-specific data into `core`, `feed`, and `execution` types before it reaches Strategy logic.

Current execution boundary:

- `KuruExecutionVenue<C>` implements `ExecutionVenue` over a `KuruExecutionClient` trait.
- GTC limit orders map to Kuru limit order requests and default to `post_only = true`.
- IOC buy orders are represented as quote spend size equal to `limit_price * base_quantity`, with `min_amount_out` equal to the desired base quantity.
- IOC sell orders are represented as base size equal to the desired base quantity, with `min_amount_out` equal to `limit_price * base_quantity`.
- Cancel requests require a `VenueOrderId`; if the OrderManager has not seen an accepted venue ID yet, the Kuru adapter rejects the cancel before calling the client.
- Kuru client events normalize into `execution::OrderEvent` before Strategy state, Actor callbacks, or post-trade records see them.

Current market-data boundary:

- `KuruHttpMarketDataClient` fetches REST `/api/v3/depth` snapshots using `symbol`, `limit`, and `state` query parameters.
- `KuruWebSocketControlMessage` generates Kuru `SUBSCRIBE`/`UNSUBSCRIBE` messages for streams like `mon_usdc@depth`, `mon_usdc@depth@voted`, and `mon_usdc@trade`.
- `KuruWebSocketMarketDataStream` connects to the configured websocket endpoint, subscribes to streams, decodes text/binary payloads, responds to pings, and yields normalized market-data events.
- `KuruDepthSnapshot` normalizes REST depth snapshots into a `Feed` with sorted `BuyBook` and `SellBook` levels.
- `KuruDepthUpdate` normalizes websocket depth updates into feed-level `BookUpdate`s by applying each level to the current `Feed`.
- Book-update timestamps use Kuru's millisecond `E` event timestamp converted to nanoseconds.
- `KuruTradeStreamUpdate` normalizes Kuru `@trade` websocket messages into `TradeUpdate`s.
- `KuruOrderBookTradeEvent` normalizes contract `Trade` events into `TradeUpdate`s.
- Trade side semantics are explicit: callers choose whether the resulting side means the maker/resting order side or the taker/aggressor side.

### `bot`

Top-level assembly crate for live bot processes.

Responsibilities:

- Convert `BotConfig` into `RuntimeBuildOptions`.
- Build Kuru market and venue options from the configured venue.
- Build `StrategyEngine` with the builtin Signal registry.
- Assemble `StrategyRunner<KuruExecutionVenue<_>, _>` from config, venue client, and post-trade sink.
- Route Kuru depth snapshots, depth updates, and trade events into `StrategyRunner`.
- Load an initial REST depth snapshot through any `KuruMarketDataClient` before processing incremental websocket updates.
- Keep a local Kuru `Feed` so incremental depth updates can report `qty_before` and `qty_after`.
- Open append-only JSONL post-trade sinks from bot config and create parent directories if needed.
- Provide the `algo_mm_bot` CLI for config validation and dry-run assembly until live Kuru transport is implemented.
- Keep process setup separate from Strategy logic and Kuru transport implementation.

### `historical_data`

Normalized market-data persistence, historical backpopulation, replay inspection, and SignalDump runtime.

Responsibilities:

- Write normalized on-disk market data files.
- Backpopulate Kuru order-book data from Monad JSON-RPC logs.
- Capture live Coinbase and Hyperliquid websocket data into normalized files.
- Read normalized files for SignalDump and feed replay.
- Run the same Feed and Signal graph used by Strategy runtime for SignalDump.
- Instantiate `BookSampler`, `TradeSampler`, and `ClockSampler` from DataCapture JSON.
- Write CSV SignalDump rows when any sampler fires.
- Keep exchange-specific Avro schemas, configs, and file readers out of Strategy and Valuation crates.

### `post_trade`

Append-only records for analysis.

Responsibilities:

- Define action record and fill record schemas.
- Capture Signal values, book state, Strategy state, and order attributes at decision and fill time.
- Write records to local files or a database sink.
- Keep operational logs separate from analysis records.

## 3. Runtime Modes

The target system has separate live strategy, market-data publisher, historical writer, and SignalDump processes. The current workspace exposes these binaries:

- `algo_mm_bot` validates bot configs and assembles the live Kuru runner in dry-run mode.
- `kuru_historical_market_data_writer` backpopulates Kuru normalized files from Monad logs.
- `coinbase_market_data_writer` and `hyperliquid_market_data_writer` capture live websocket market data into normalized files.
- `signal_dump` runs DataCapture JSON over normalized files and writes CSV output.
- `feed_replay` prints replayed feed state for inspection.

### `algo_mm_bot` / Future `strategy-runner`

Consumes Strategy JSON and runs live trading.

Startup flow:

```text
Load JSON
Validate config
Instantiate Feeds
Instantiate Signals
Build valuation graph
Instantiate Strategy and Actors
Connect market data
Connect execution venue
Enter event loop
```

Runtime flow:

```text
Market data event
Update Feed book/trades
Propagate Signal changes
Run dependent Actors
Apply Strategy risk gates
Send OrderIntents to OrderManager
Persist action records
Handle execution events
Update balances, position, PnL
Persist fill records
```

The current CLI supports config validation and dry-run assembly. Continuous live trading is the target runtime path for the assembled `StrategyRunner`.

### `signal_dump`

Consumes DataCapture JSON, reads normalized market data files, and writes a sampled Signal dataset.

Startup flow:

```text
Load JSON
Validate config
Instantiate Feeds
Instantiate Signals
Build valuation graph
Instantiate Samplers
Open CSV output path
Enter event loop
```

Runtime flow:

```text
HistoricalMarketDataReader reads normalized market data files
HistoricalReplayRun sequences configured feed streams
Emit normalized MarketDataPacket
MarketDataEngine updates Feed book/trades
MarketDataEngine propagates Signal changes
DataCapture terminal subscriber receives MarketDataEngineCycle after Signals
Run Samplers subscribed to the changed Feed
If any Sampler fires, write one row of Signal values
```

SignalDump does not instantiate Strategies, Actors, execution venues, or PnL monitors. The current implementation writes CSV output only; HDF5 or another columnar production output remains planned.

## 4. JSON Ingestion And Validation

Rust should accept the JSON produced by the Python helper library, but it must validate the spec independently.

Strategy JSON:

```text
actors
signals
starting_position
max_short_position
pnl_monitor_params
```

DataCapture JSON:

```text
samplers
signals
feeds
```

Signal validation rules:

- Each Signal must have an `id`.
- Each Signal must have a `type`.
- Signal IDs must be unique within the spec.
- Dependency references must point to Signal IDs present in the top-level `signals` list.
- The Signal dependency graph must be acyclic.
- Unknown Signal `type` values are startup errors.

Actor validation rules:

- Each Actor must have a unique `id` if IDs are included in generated JSON.
- Each Actor must have a known `type`.
- Each Actor valuation reference must point to a valid Signal ID.
- `quantity`, `max_position`, and `baseline_edge_bps` must be non-negative.
- Quoters require `prop_maintain`; Aggressors must not require it.

Strategy validation rules:

- `starting_position` is optional and defaults to `0`.
- `max_short_position` is optional. If present, it must be non-negative.
- `drawdown_reduce` and `drawdown_shutdown` must be finite, non-negative values.

Rust may optionally recompute deterministic Signal IDs from canonicalized parameters and reject mismatches. This is useful for catching hand-edited JSON errors. If this check is implemented, dependency fields that reference other Signals by ID must be treated as canonical parameter values.

## 5. Core Traits

The exact signatures may change, but the architecture should preserve these boundaries.

```rust
trait Signal {
    fn id(&self) -> &SignalId;
    fn dependencies(&self) -> SignalDependencies;
    fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate;
    fn on_trade_update(&mut self, ctx: &SignalContext, event: &FeedTradeUpdate) -> SignalUpdate;
    fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate;
    fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate;
    fn value(&self) -> SignalValue;
    fn is_valid(&self) -> bool;
}
```

```rust
trait Actor {
    fn id(&self) -> &ActorId;
    fn dependencies(&self) -> ActorDependencies;
    fn on_signal_update(&self, ctx: &ActorContext) -> Vec<OrderIntent>;
    fn on_signal_valid_update(&self, ctx: &ActorContext) -> Vec<OrderIntent>;
    fn on_order_event(&self, ctx: &ActorContext, event: &ActorOrderEvent) -> Vec<OrderIntent>;
}
```

```rust
trait ExecutionVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError>;
    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError>;
    fn poll(&mut self) -> Vec<OrderEvent>;
}
```

```rust
trait Sampler {
    fn on_book_update(&mut self, event: &FeedBookUpdate) -> bool;
    fn on_trade_update(&mut self, event: &FeedTradeUpdate) -> bool;
    fn on_clock(&mut self, now: Timestamp) -> bool;
}
```

Signals and Actors should receive read-only context objects. They should not mutate shared books, balances, or order state directly.

## 6. Event Loop And Dependency Graph

The initial implementation should use a single deterministic event loop for Strategy logic. Network I/O can run in async tasks, but normalized events should be serialized into one Strategy event queue before they mutate state.

### Target Graph Model

Graph nodes:

- Feeds.
- Signals.
- Actors.

Edges:

- Feed to Signal.
- Signal to Signal.
- Signal to Actor.

The target architecture is a unified graph where Feeds, Signals, and Actors are all Subscribers. On startup, the runtime builds a graph from declared dependencies and performs a topological sort across that graph. Cycles are startup errors.

### Current Implementation Model

The current Rust code shares market-data processing through `MarketDataEngine`.

`MarketDataEngine` is the boundary between normalized packet sources and downstream Strategy or DataCapture logic:

- It receives normalized `MarketDataPacket` values. A `MarketDataPacket` is a collection of `MarketDataUpdate`s that share a single timestamp; `on_packet` walks every update in order and returns one `MarketDataEngineCycle` per update.
- It owns persistent `Feed` objects keyed by `InstrumentId`; those feeds are constructed at startup from the explicit feed list.
- It owns `ValuationRuntime`.
- It applies book snapshots, book level updates, and trade updates to the relevant Feed.
- It emits a `MarketDataEngineCycle` per update containing the changed Feed view and ordered Signal notifications. After all updates in the packet have been applied, the consumer calls `on_end_of_packet` exactly once to flush any deferred Signal notifications.

Historical packet production sits outside `MarketDataEngine`:

- `HistoricalMarketDataReader` reads exchange-specific Avro files and converts rows into normalized packets for one instrument, preserving the order in the Avro files.
- `HistoricalReplayRun` owns a historical run's feed list and replay time range. It loads one stream per feed and merges streams by the timestamp of each stream head, using configured feed order for ties, while preserving order within each feed stream.
- Historical SignalDump and historical Strategy replay both use this shared reader/replay boundary before handing packets to `MarketDataEngine`.

Live packet production should use an equivalent live reader or adapter outside `MarketDataEngine`. The live reader is responsible for exchange transport and normalization; `MarketDataEngine` remains responsible for Feed mutation and Signal propagation after a normalized packet exists.

```mermaid
flowchart TD
    LiveSource[Live exchange stream] --> LiveReader[Live reader or adapter]
    HistoricalSource[Normalized historical files] --> HistoricalReader[HistoricalMarketDataReader]
    HistoricalReader --> Replay[HistoricalReplayRun]
    LiveReader --> Packet[MarketDataPacket]
    Replay --> Packet
    Packet --> Engine[MarketDataEngine]
    Engine --> Feed[Persistent Feed]
    Engine --> Signals[ValuationRuntime topological Signal walk]
    Signals --> Strategy[Strategy terminal subscriber]
    Signals --> Capture[DataCapture terminal subscriber]
```

Valuation is implemented by `ValuationRuntime`:

- It owns Signals.
- It topologically sorts Signal-to-Signal dependencies.
- It builds feed subscription lists from Signal declarations and installs those lists onto startup-constructed Feeds.
- On each Feed event, it visits only the subscribed Signals, in topological order.

Strategy and Actor dispatch is implemented by `StrategyEngine` and `StrategyRuntime`:

- `StrategyEngine` owns a `MarketDataEngine`.
- `StrategyRuntime` owns Actors.
- Actors are processed after `MarketDataEngine` returns Signal notifications.
- Actors are terminal subscribers: nothing depends on Actor output inside the Signal graph.
- Actors are visited in configured Actor order, which is equivalent to topological order as long as Actors remain terminal subscribers.

SignalDump/DataCapture dispatch is implemented as a terminal subscriber:

- Samplers subscribe to Feed book/trade cycles.
- The DataCapture process depends on the configured Signal IDs.
- The DataCapture process runs after `ValuationRuntime` has completed the topological Signal walk for the packet.
- If any Sampler fires for the packet, the DataCapture process snapshots its Signal dependencies and writes a row.

The target `Actor` trait includes future order-event callbacks. The currently implemented `Actor` trait only has `id`, `on_signal_update`, and `on_signal_valid_update`.

### Current Book Update Lifecycle

For a book update, the current code runs the following sequence:

1. A live reader/adapter or `HistoricalReplayRun` emits a normalized `MarketDataPacket` whose updates include `MarketDataUpdate::BookUpdate`s for one timestamp.
2. `MarketDataEngine::on_packet` walks every update in the packet, dispatching each book update through the per-update path below.
3. `MarketDataEngine` looks up the startup-constructed persistent `Feed` for that instrument. A packet for an undeclared feed is an error.
4. The `Feed` applies the update to its `BuyBook` or `SellBook`.
5. The `Feed` remains queryable after the update; its books are not just event payloads.
6. `MarketDataEngine` clones the updated `Feed` into a `FeedBookUpdate` and passes it to `ValuationRuntime::on_book_update`.
7. `ValuationRuntime` creates empty value-dirty and validity-dirty sets for this event.
8. Feed callback phase: `ValuationRuntime` walks the Feed's subscribed Signals in topological order.
9. Before each Signal callback, `ValuationRuntime` builds a fresh read-only `SignalContext` from current Signal values and validity flags.
10. The Signal receives `on_book_update`.
11. If the Signal returns `value_changed`, its Signal ID is inserted into the value-dirty set.
12. If the Signal returns `validity_changed`, its Signal ID is inserted into the validity-dirty set.
13. If either dirty bit changed, a `SignalNotification` is appended in callback order.
14. Signal dependency phase: `ValuationRuntime` walks every Signal in topological order exactly once.
15. For each Signal, it checks whether any dependency ID is currently in the value-dirty set.
16. For each Signal, it separately checks whether any dependency ID is currently in the validity-dirty set.
17. If a dependency value is dirty, the Signal receives `on_signal_update` with a fresh `SignalContext`.
18. Any value or validity mutation from `on_signal_update` is recorded immediately in the dirty sets and notification list.
19. If a dependency validity is dirty, the same Signal then receives `on_signal_valid_update` with a fresh `SignalContext`.
20. Any value or validity mutation from `on_signal_valid_update` is recorded immediately in the dirty sets and notification list.
21. Because dirty bits are updated immediately, downstream Signals later in the same topological walk can be triggered by mutations that happened earlier in the same walk.
22. `MarketDataEngine` returns a `MarketDataEngineCycle` to the mode-specific terminal subscriber.

For Strategy live or historical mode, `StrategyEngine` consumes the cycle:

1. `StrategyEngine` snapshots all Signal values after valuation has finished.
2. `StrategyEngine` marks Strategy PnL using the configured PnL valuation Signal.
3. If the PnL mark changes the Strategy mode, `mode_changed` is set for this cycle.
4. `StrategyEngine` syncs Actor resting-order views from `OrderManager`.
5. `StrategyRuntime::collect_actor_intents_from_updates` builds value-changed and validity-changed sets from the returned `SignalNotification`s.
6. `StrategyRuntime` walks Actor slots in configured order.
7. An Actor is skipped if its instrument has no current aggregate book or its valuation Signal has no current snapshot.
8. For each eligible Actor, `StrategyRuntime` builds an `ActorContext` containing Strategy state, the Actor's fair value snapshot, the current aggregate book, tick size, and known resting orders.
9. If `mode_changed` is true or the Actor's valuation Signal is value-dirty, the Actor receives `on_signal_update`.
10. If the Actor's valuation Signal is validity-dirty, the Actor then receives `on_signal_valid_update`.
11. Actor intents are globally gated by Strategy mode and short-exposure limits.
12. Accepted `OrderIntent`s are passed to `OrderManager`.
13. `OrderManager` creates or updates live-order state and returns venue-facing `OrderRequest`s.
14. `StrategyEngine` builds action records for the generated `OrderRequest`s.
15. `StrategyEngine` syncs Actor resting-order views from `OrderManager` again so pending submits and pending cancels are visible on the next decision cycle.

For SignalDump mode, the DataCapture process consumes the cycle:

1. Each Sampler subscribed to the changed Feed receives the cycle.
2. If no Sampler fires, no row is written.
3. If any Sampler fires, DataCapture snapshots its configured Signal dependencies after the Signal graph has settled for the packet.
4. The writer records one row.

The value and validity callback ordering is local to each Signal or Actor. If both dependency value and dependency validity changed, `on_signal_update` is delivered first, then `on_signal_valid_update`, before the runtime moves to the next node in that layer.

### Current Trade Update Lifecycle

Trade updates use the same `MarketDataEngine` and terminal-subscriber dispatch path, with one difference: `MarketDataEngine::on_trade_update` does not mutate book state. It passes the current persistent `Feed` plus the `TradeUpdate` into `ValuationRuntime::on_trade_update`.

This means a trade update can change Signals that listen to trades, and Actors or DataCapture can react to resulting Signal notifications, while book-reading subscribers still see the most recent persistent book state for their instrument.

### Current Order Event Lifecycle

The current Strategy event loop owns an `OrderManager`. It converts accepted `OrderIntent`s into venue-facing `OrderRequest`s during market-data cycles, and it accepts normalized `OrderEvent`s through `StrategyEngine::on_order_event`.

For an order event, the current code runs the following sequence:

1. `StrategyEngine::on_order_event` receives a normalized `OrderEvent`.
2. `OrderManager` applies the event idempotently to live-order state.
3. Duplicate events return no applied event and do not mutate Strategy state.
4. If the applied event is a fill, `StrategyState::apply_fill` updates relative position and realized quote PnL.
5. `StrategyEngine` syncs Actor resting-order views from `OrderManager`.
6. The applied execution event is converted into an actor-facing `ActorOrderEvent` using the post-event live order state.
7. `StrategyRuntime` builds an `ActorContext` for the owning Actor.
8. The owning Actor receives `on_order_event`.
9. Any returned Actor intents are globally gated and passed to `OrderManager`.
10. `OrderManager` returns any follow-up venue-facing `OrderRequest`s.
11. `StrategyEngine` builds action records for any follow-up `OrderRequest`s.
12. `StrategyEngine` builds a fill record when the applied event is a fill.
13. `StrategyEngine` syncs Actor resting-order views from `OrderManager` again.
14. The PnL monitor marks the Strategy using the current configured PnL valuation Signal.
15. The order-event cycle returns the applied event, optional Strategy metrics, accepted follow-up `OrderIntent`s, venue-facing follow-up `OrderRequest`s, action records, and optional fill record.

## 7. Strategy State And Position Accounting

The Strategy stores Strategy-relative position directly. It does not need to model account base inventory as part of Strategy behavior.

By default:

```text
StrategyPosition = 0
PnL = 0
```

If the Strategy JSON specifies `starting_position`, then the Strategy starts with that position and records the launch fair value as the starting mark.

```text
InitialPositionValue = starting_position * LaunchFairValue
PnL = RealizedQuotePnL + StrategyPosition * FairValue - InitialPositionValue
```

All Actor position logic uses `StrategyPosition`, not raw account balance.

The Strategy may also enforce a Strategy-level `max_short_position`:

```text
ShortExposure = max(0, WorkingOfferQuantity - StrategyPosition)
```

New sell orders must not push `ShortExposure` above `max_short_position`.

State transitions:

- `Normal` allows orders that increase or reduce risk.
- `ReducePosition` allows only orders that reduce absolute position.
- `Stopped` allows no new orders and should cancel live passive orders.

The PnL monitor updates the high-water mark and drawdown after fill, position, or fair value changes.

Drawdown parameters:

- `drawdown_reduce` moves the Strategy to `ReducePosition`.
- `drawdown_shutdown` moves the Strategy to `Stopped`.

Manual operator actions:

- Reset high-water mark.
- Re-enable Strategy from `Stopped`.
- Future: pause and unpause transient error states.

## 8. Actor Execution Flow

Actors produce `OrderIntent`s. They do not submit orders directly.

Example intents:

```text
SubmitLimit
Cancel
SubmitIoc
CancelAllForActor
```

The Strategy runtime receives intents and applies global risk gates. `StrategyEngine` forwards accepted intents to `OrderManager`, which returns venue-facing `OrderRequest`s. Rejected intents should be logged with a reason, but they should not create post-trade action records unless they reached the point where an exchange action was attempted. A price change for an existing passive order should be represented as `Cancel` followed by `SubmitLimit`, not as a separate replace action.

### Quoter

A Quoter maintains passive bid and ask orders.

Flow:

1. Read fair value and `is_valid`.
2. Read Strategy position and state.
3. Compute bid and ask edges from inventory skew.
4. Convert edges to raw prices.
5. Round prices outward to valid ticks.
6. Compare desired orders to existing live orders.
7. Submit, maintain, or cancel according to submit and maintain edges.
8. Emit intents that survive Actor-level checks.

In `ReducePosition`, a long Strategy may only quote asks and a short Strategy may only quote bids. Order quantity must be clipped to avoid overshooting flat unless explicit overfill tolerance is added.

### Aggressor

An Aggressor only sends IOC orders.

Flow:

1. Read fair value and `is_valid`.
2. Read executable book liquidity.
3. Compute required buy and sell edges from inventory skew.
4. Convert required edges to max buy and min sell prices.
5. If asks are cheap enough, emit IOC buy.
6. If bids are rich enough, emit IOC sell.
7. Clip size by available liquidity, configured quantity, and Strategy state.

In `ReducePosition`, an Aggressor can only trade toward flat.

## 9. Execution And Order Lifecycle

The OrderManager owns live order state. The current implementation exists in the `execution` crate and is wired into `StrategyEngine`.

Responsibilities:

- Map Actor intents to venue requests.
- Generate client order IDs that encode Strategy ID, Actor ID, side, and nonce.
- Track pending, live, partially filled, canceled, rejected, and completed orders.
- Correlate exchange order IDs back to client order IDs.
- Apply idempotency rules for duplicate acknowledgements or fills.
- Emit normalized `OrderEvent`s back to Strategy and Actors.

Order events include:

- Accepted.
- Rejected.
- Cancel accepted.
- Cancel rejected.
- Filled.
- Partially filled.
- Expired.

Fills update balances and relative position before the next Actor decision uses Strategy state.

## 10. Data Capture Architecture

DataCapture reuses the same `MarketDataEngine`, Feed, and Signal implementation as live trading. This avoids training on values that differ from the production valuation path.

Historical SignalDump mode differs from live Strategy mode only at the packet source and terminal-consumer boundaries. `HistoricalMarketDataReader` reads normalized Avro files from `MARKET_DATA_ROOT` and converts exchange-specific rows into normalized `MarketDataPacket` values. `HistoricalReplayRun` sequences the configured feeds for the requested `init_ts` to `end_ts` window. After that point, Feed mutation and Signal propagation are the same path used by historical Strategy replay and live Strategy mode.

Samplers decide when to write a row:

- `BookSampler` fires on book updates for an instrument. With `bbo_price_only = true`, it fires only when the best bid or ask price changes. With `bbo_price_only = false` and `bbo_quantity_only = true`, it fires when the best bid or ask price or quantity changes. With both flags false, it fires on any book update.
- `TradeSampler` fires on trades for an instrument, optionally filtered by `min_quantity`.
- `ClockSampler` fires every `interval_ms`.

Samplers are Feed subscribers. The DataCapture process is a terminal subscriber that depends on the configured Signals and receives the `MarketDataEngineCycle` after the Signal graph has completed its topological walk. This keeps DataCapture at the end of the update order: it sees the final Signal values for the packet, not intermediate values from the Feed callback phase.

When any sampler fires, the writer records:

- Timestamp.
- Sampler ID or sampler type.
- Current value of each requested Signal.
- Signal validity flags.
- Optional metadata for source event type and instrument.

Example Signals include:

- `BookField` Signals expose `price` or `quantity` for a zero-indexed bid or ask book level.
- `BlockchainAttr` Signals expose Kuru blockchain metadata such as `BlockNumber`, `TransactionIndex`, and `LogIndex` for an instrument.
- `TradeAttrImpulse` Signals expose the most recent trade event's `side`, `price`, `quantity`, or `signed_quantity` for an instrument. The signal updates on trade packets and acts as an impulse-style value for samplers that fire on trades.

Current SignalDump output:

- `csv` is implemented and used for small regression captures that can be checked into the repository. CSV timestamps are written as integer nanoseconds since the Unix epoch.
- `hdf5` or another columnar production output is planned. That output should include metadata containing the full DataCapture JSON spec, Signal column order, software version, and capture start/end timestamps.

## 11. Post-Trade Records

Post-trade records are append-only analysis data, not operational logs.

The current `post_trade` crate defines serializable action and fill record schemas plus builders from execution requests/events and decision context. `StrategyEngine` emits these records in market-data and order-event cycles. The crate provides an in-memory sink for tests and a JSONL writer for durable append-only output; a database sink is not yet implemented.

Action records are written when the system submits or cancels an order. They capture the values visible at action time:

- Strategy ID.
- Actor ID and type.
- Strategy state.
- Action type.
- Order parameters.
- Strategy position.
- Actor fair value and validity.
- Relevant book BBO.
- Signal values for top-level fair value Signals used by the Actor.

Fill records are written when an order fills. They capture the values visible at fill time:

- Strategy ID.
- Actor ID and type.
- Order ID and transaction hash.
- Fill side, price, quantity, and fee.
- Remaining quantity.
- Strategy position after fill.
- Actor fair value and validity.
- Relevant book BBO.
- Fill edge in basis points.

The execution path should produce these records synchronously with the corresponding state transition or enqueue them to a durable writer before acknowledging the event as processed.

## 12. Error Handling

Startup errors should fail fast:

- Invalid JSON.
- Unknown `type`.
- Missing dependency.
- Cyclic dependency graph.
- Invalid drawdown parameters.
- Missing venue credentials for live trading.

Runtime safety rules:

- If an Actor fair value is invalid, that Actor emits no orders.
- If Strategy-level fair value required for PnL is invalid, the Strategy enters `Stopped`.
- If fair value crosses the prevailing bid or ask beyond the configured sanity threshold, the Strategy warns and enters `Stopped`.
- If market data for a required Feed becomes stale, dependent Signals become invalid.
- If execution connectivity is lost, the first version should enter `Stopped` and cancel orders if possible.

Future paused states can distinguish transient infrastructure faults from Strategy shutdowns.

## 13. Testing Strategy

Unit tests:

- JSON parsing and validation.
- Deterministic Signal ID verification.
- Signal dependency resolution and cycle detection.
- Signal update ordering.
- Quoter price and maintain-edge math.
- Aggressor IOC threshold math.
- Position clipping in `ReducePosition`.
- PnL high-water mark and drawdown transitions.

Integration tests:

- Python-generated Strategy JSON loads in Rust.
- Python-generated DataCapture JSON loads in Rust.
- Simulated book updates produce expected Signal values.
- Simulated Quoter produces expected submit/cancel intents.
- Simulated Aggressor produces expected IOC intents.
- Simulated fills update balances, position, PnL, and post-trade records.
- DataCapture writes expected rows and Signal column metadata.

Replay tests:

- Feed recorded market data through the same valuation graph used in live mode.
- Compare generated action and fill records against golden outputs.

## 14. Open Decisions

These remain open or incomplete for production operation:

- Fixed-point decimal type and precision for order placement, PnL accounting, and durable schemas.
- HDF5 or another columnar dataset format and schema for production SignalDump outputs.
- Production Market Data Publisher transport and fanout model.
- Durable post-trade storage beyond the implemented JSONL sink, such as Parquet, SQLite, or Postgres.
- Production Kuru order-entry client implementation behind `KuruExecutionClient`.
- Historical Exchange Simulator fill, queue-position, and IOC assumptions.
- Whether Rust startup should reject Signal IDs whose deterministic hash does not match parameters.
- Whether Strategy-level PnL uses one designated fair value Signal or per-Actor fair values with an aggregation policy.
