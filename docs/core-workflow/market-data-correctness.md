# Market Data Correctness

This document defines what it means for a normalized market-data feed to be
correct enough for signal sampling, strategy simulation, and live trading. It is also
a checklist for automatic validation when adding a new feed.

Correctness here does not mean the exchange feed is perfect or that every
public trade can be matched exactly to displayed liquidity. Some venues publish
trades and book updates on separate streams, throttle depth updates, batch
events, hide liquidity, or report trades before the book update that removes
the traded level. A correct parser should still preserve the source event
ordering and normalize events into a stream whose book, trade, and packet
semantics are internally consistent.

## Core Definition

A normalized market-data feed is correct when:

- every source event that matters to public book or trade state is either
  represented in the normalized stream or deliberately excluded by documented
  feed semantics.
- applying normalized book updates from an initial snapshot produces the same
  book state implied by the source feed.
- normalized trade fields use the repo convention consistently. In particular,
  `TradeUpdate.side` should be the aggressor side: a buy trades against resting
  asks, and a sell trades against resting bids. Source feeds that report maker
  side must be flipped during normalization.
- packets preserve the exchange's ordering boundary. Events that are atomic in
  the source, such as one chain transaction or one source message containing a
  trade and book mutation, should stay in one `MarketDataPacket`.
- replaying the same historical files through `MarketDataEngine` is
  deterministic and gives the same feed-owned book state each time.

## Hard Invariants

These are validation requirements, not a claim that every adapter enforces them.
Document source exceptions before applying a check.
WebSocket archives can contain regressing event timestamps across streams.
Lighter archives zero-price deleveraging records, and Binance USD-M archives
zero-price `X: NA` trades; the normalizer drops both, so they reach no
consumer (`level_events::is_print`).
HelloTrade reports trade corrections that replay cannot retract.
See [Live recording setup](../../crates/market_data/RECORDER_SETUP.md).

These checks should fail validation unless the feed has a documented exception
and the validator records that exception explicitly.

### Numeric Fields

- prices, quantities, sizes, and notionals are finite numbers.
- prices are strictly positive.
- displayed book quantities are non-negative.
- trade sizes are strictly positive.
- normalized price and quantity precision does not silently round source values
  across tick or lot boundaries.

### Ordering

- packet timestamps are monotonic per instrument.
- update timestamps are monotonic within a packet stream, allowing equal
  timestamps when the source batches several events.
- sequence numbers, block numbers, transaction indexes, log indexes, or exchange
  update ids never move backward.
- detected source gaps cause an explicit reset, snapshot reload, or validation
  failure. Silent gap recovery is not acceptable.

### Book State

After every book-affecting update:

- bid levels are ordered from highest to lowest price.
- ask levels are ordered from lowest to highest price.
- a price level appears at most once per side.
- zero-quantity levels are removed unless the feed representation explicitly
  needs a delete marker before applying the update.
- aggregate quantity at each displayed price is non-negative.
- an order-level book never has a negative order quantity, duplicate live order
  id, or aggregate level quantity that disagrees with its live orders.
- once both sides are initialized, the book is never locked or crossed:
  `best_bid < best_ask`.

Locked or crossed books are usually parser bugs: side inversion,
absolute-vs-delta confusion, stale snapshot handling, incorrect delete
semantics, or misordered packet application. If a venue can legitimately publish
a locked or crossed public book, the feed should document when that happens and
validation should report the rate and examples.

### Packet Semantics

- all updates in a packet share the intended source boundary.
- updates inside a packet are applied in source order.
- end-of-packet state is the state that Signals, samplers, and simulation should
  observe after all updates in the packet have been applied.
- combined trade/order events preserve both sides of the source event: the
  trade print and the corresponding book mutation.

### Live Stream

A live consumer must see the same updates replay does. A recorder builds its
updates with the normalizer replay uses, and publishes each one whole: the
`MarketDataUpdate` serde form, which the consumer deserializes back. Hand-written
per-venue JSON is how this went wrong before: an encoder and decoder written
field by field lose whatever one side skips, with no error. Crystal fills
reached no live book, KURU2 and Crystal order updates arrived as anonymous
changes without their source event type or blockchain attributes, and Perpl
fills wrote the venue's order number over the book key.

- every normalized update reaches the live stream through
  `live_updates_from_market_data_updates`, never through per-venue JSON.
- `every_update_round_trips_through_the_live_envelope` requires each update,
  header and all, to come back exactly as it went in. A new update shape is
  not done until it has a case there with every optional field set.
- raw on-chain amounts wider than `u64` serialize as decimal strings
  (`decimal_string`), since a JSON number would round them.
- a consumer that cannot parse an envelope drops it, leaving a sequence gap
  that holds its feed invalid. Deploy consumers that read a changed update
  type before the recorders that write it.

## Trade Direction Checks

Trade direction is a common normalization bug. A useful automatic check is to
compare each trade with the book immediately before the trade is applied.

For feeds where the trade and book mutation are part of the same source event,
this should be a hard check:

- buy trades should remove or reduce resting ask liquidity.
- sell trades should remove or reduce resting bid liquidity.
- the trade price should match the changed resting level unless the source
  explicitly represents a sweep through multiple levels.
- normalized signed quantity should agree with side: buys are positive and
  sells are negative anywhere a signed quantity is derived.

For feeds where trades and books arrive on separate public streams, the check is
heuristic but still valuable:

- if the pre-trade book has both sides, a buy should print at or above the best
  ask, and a sell should print at or below the best bid.
- a buy printing at the bid, or a sell printing at the offer, is strong evidence
  that the sign was flipped.
- trades inside the spread, far through the book, or outside the displayed depth
  should be counted and sampled for inspection rather than immediately assumed
  wrong.
- the validator should report mismatch rates by instrument and source window.
  A small number of mismatches may be explainable by stream latency, hidden
  liquidity, aggregation, or throttled book updates. A systematic mismatch is a
  parser bug until proven otherwise.

The direction check should run before any local leading-trade book adjustment,
because the goal is to validate the normalized trade side against the source
book state the parser produced.

## Statistical Sanity Checks

These checks are not strict correctness proofs, but they catch many broken feed
integrations quickly.

- the feed produces non-empty books for active instruments soon after replay
  starts.
- best bid, best ask, midpoint, spread, and top-of-book quantities are present
  for most active packets.
- spreads are positive and have plausible distributions for the venue and
  instrument.
- quote jumps, trade sizes, and volumes do not have unexplained extreme values.
- update rates are plausible compared with the source feed configuration.
- trade prices are usually near the contemporaneous BBO.
- daily or fixture-level trade volume is in the same rough range as the source
  exchange reports for that market.
- replaying a window twice produces identical counts, first/last timestamps,
  and invariant summaries.

These checks should produce summary statistics plus a small set of concrete
examples with timestamps, packet indexes, update indexes, prices, quantities,
and source ids when available.

## Fixture Requirements For New Feeds

Each new market-data feed should have at least one correctness fixture over an
active window. Prefer windows that include trades, book updates, BBO moves, and
at least one non-trivial state transition such as a snapshot, resubscription, or
sequence reset if the venue supports it.

The fixture should be large enough to make the checks meaningful. As a rule of
thumb, use at least 200 sample rows or validation events per instrument.

For sampling-based inspection, include enough context to understand each trade
and book state:

- best bid price.
- best bid quantity.
- best ask quantity.
- best ask price.
- trade signed quantity.
- trade price.

Use `TradeSampler` when trade-time behavior matters. Use `EOPSignalSampler`
around an expression such as `abs(signed_quantity) > X`, `spread <= 0`, or
`trade_direction_mismatch > 0` when the interesting behavior is sparse.

## Suggested Automated Validator

A feed correctness validator should replay historical packets through the same
normalization and `MarketDataEngine` path used by signal sampling and simulation.
For each instrument and window, it should emit:

- source coverage: packet count, update count, trade count, book update count,
  snapshot count, first timestamp, and last timestamp.
- invariant failures: counts and first examples for invalid numbers,
  non-monotonic ordering, sequence gaps, duplicate levels, negative quantities,
  locked books, and crossed books.
- trade-direction summary: counts of buy-at-offer, sell-at-bid, inside-spread,
  through-book, outside-depth, and side-mismatch examples.
- book health: time-to-first-valid-book, percent of packets with valid BBO,
  spread distribution, midpoint jump distribution, and top-level quantity
  distribution.
- determinism summary: whether a second replay of the same files gives the same
  counts and invariant summaries.
- reproduction hints: `feed_replay` command, market-data root, config path,
  instrument, date, and timestamp range for each representative failure.

The validator should distinguish hard failures from warnings. Hard failures
block accepting the feed. Warnings require explanation in the feed review.

## Review Checklist

Before accepting a new feed:

- confirm the source side convention and document how it maps to normalized
  aggressor side.
- confirm whether book updates are absolute quantities, deltas, order-level
  changes, or periodic snapshots.
- confirm snapshot and sequence-gap recovery behavior.
- run the hard invariant checks on an active fixture window.
- inspect locked/crossed examples, if any, with `feed_replay`.
- inspect trade-direction mismatch examples against the pre-trade book.
- compare basic volume and update-rate statistics with source expectations.
- verify replay determinism.
- confirm every update the recorder emits round-trips through the live stream
  exactly (see [Live Stream](#live-stream)).
- add or update signal sampling tests that make the feed behavior reviewable.

See [Market Data](../concepts/market-data.md),
[Market Updates And Packets](../concepts/market-updates-and-packets.md), and
[Feed Replay](feed-replay.md) for the surrounding runtime model and inspection
tooling.
