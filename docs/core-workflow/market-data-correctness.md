# Market Data Correctness

What a normalized market-data feed must satisfy to be trusted by signal
sampling, strategy simulation, and live trading, as a checklist for reviewing
or validating a new venue feed.

Correct does not mean the venue feed is perfect; it means the parser
preserves source ordering and produces a stream whose book, trade, and packet
semantics are internally consistent.

## Contents

- [Core Definition](#core-definition)
- [Hard Invariants](#hard-invariants)
- [Trade Direction Checks](#trade-direction-checks)
- [Statistical Sanity Checks](#statistical-sanity-checks)
- [Fixture Requirements For New Feeds](#fixture-requirements-for-new-feeds)
- [Suggested Automated Validator](#suggested-automated-validator)
- [Review Checklist](#review-checklist)

## Core Definition

A normalized feed is correct when:

- every source event that matters to public book or trade state is in the
  normalized stream, or deliberately excluded by documented feed semantics;
- applying the book updates from an initial snapshot gives the book state the
  source implies;
- `TradeUpdate.side` is the aggressor side (a buy trades against asks, a sell
  against bids); sources that report maker side are flipped in normalization;
- packets keep the venue's ordering boundary: events atomic in the source (one
  chain transaction, or one message with a trade and book change) stay in one
  `MarketDataPacket`;
- replaying the same segments through `MarketDataEngine` is deterministic.

## Hard Invariants

A check fails validation unless the feed has a documented exception that the
validator records explicitly. Known exceptions:

- WebSocket archives can contain regressing event timestamps across streams.
- Lighter zero-price deleveraging records and Binance USD-M `X: NA` trades
  are archived but dropped by the normalizer (`level_events::is_print`).
- HelloTrade reports trade corrections that replay cannot retract.

### Numeric Fields

- Prices, quantities, sizes, and notionals are finite.
- Prices are strictly positive.
- Displayed book quantities are non-negative.
- Trade sizes are strictly positive.
- Price and quantity precision does not silently round source values across
  tick or lot boundaries.

### Ordering

- Packet and update timestamps are monotonic per instrument (equal allowed
  when the source batches events).
- Sequence numbers, block numbers, transaction indexes, log indexes, and venue
  update ids never move backward.
- A detected source gap causes an explicit reset, snapshot reload, or
  validation failure. Silent gap recovery is not acceptable.

### Book State

After every book-affecting update:

- Bids are ordered highest to lowest; asks lowest to highest.
- A price appears at most once per side.
- Zero-quantity levels are removed, unless the representation needs a delete
  marker before applying the update.
- Aggregate quantity at each price is non-negative.
- An order-level book has no negative order quantity, no duplicate resting
  order id, and no level total that disagrees with its orders.
- Once both sides are initialized, the book is never locked or crossed:
  `best_bid < best_ask`.

A locked or crossed book is usually a parser bug. If a venue can legitimately
publish one, document when, and have validation report the rate and examples.

### Packet Semantics

- All updates in a packet share the intended source boundary.
- Updates inside a packet are applied in source order.
- End-of-packet state is what Signals, samplers, and simulation observe after
  every update in the packet is applied.
- Combined trade/order events keep both halves: the trade print and the book
  change.

### Live Stream

A live consumer must see exactly the updates replay does.

- Every normalized update reaches the live stream through
  `live_updates_from_market_data_updates` (the `MarketDataUpdate` serde form),
  built with the normalizer replay uses. Never per-venue JSON.
- A new update shape needs a case, with every optional field set, in
  `every_update_round_trips_through_the_live_envelope`.
- Raw on-chain amounts wider than `u64` serialize as decimal strings
  (`decimal_string`), since a JSON number would round them.
- A consumer that cannot parse an envelope drops it, leaving a sequence gap
  that holds its feed invalid. Deploy consumers that read a changed update
  type before the recorders that write it.

## Trade Direction Checks

Compare each trade with the book immediately before it is applied, and before
any local
[leading-trade adjustment](../concepts/market-data.md#adjusting-books-for-trades).

**Hard check**, where trade and book change are one source event:

- A buy removes or reduces ask liquidity; a sell, bid liquidity.
- The trade price matches the changed resting level, unless the source
  explicitly represents a sweep through several levels.
- Signed quantity agrees with side wherever derived: buys positive, sells
  negative.

**Heuristic check**, where trades and book arrive on separate streams:

- With both sides present, a buy prints at or above the best ask and a sell at
  or below the best bid.
- A buy at the bid or a sell at the offer is strong evidence of a flipped
  sign.
- Trades inside the spread, far through the book, or outside displayed depth
  are counted and sampled for inspection, not assumed wrong.
- Report mismatch rates by instrument and window. A systematic mismatch is a
  parser bug until proven otherwise.

## Statistical Sanity Checks

- Active instruments have non-empty books, with BBO and top-of-book
  quantities, soon after replay starts.
- Spreads, quote jumps, trade sizes, update rates, and volumes are plausible
  for the venue; trade prices are usually near the BBO.
- Replaying a window twice gives identical counts, timestamps, and invariant
  summaries.

## Fixture Requirements For New Feeds

- At least one correctness fixture over an active window: trades, book
  updates, BBO moves, and at least one non-trivial transition (snapshot,
  resubscription, or sequence reset) if the venue has them.
- At least 200 rows per instrument, with the market-state context columns
  and sampler choice `AGENTS.md` requires for signal sampling tests. For
  sparse behavior, sample on an expression such as `spread <= 0` or
  `trade_direction_mismatch > 0`.

## Suggested Automated Validator

Replay through the same normalization and `MarketDataEngine` path as signal
sampling and simulation. Per instrument and window, emit:

- **Source coverage**: packet, update, trade, book update, and snapshot
  counts; first and last timestamp.
- **Failures**: counts and first examples for each
  [hard invariant](#hard-invariants) and
  [trade direction](#trade-direction-checks) check.
- **Book health**: time to first valid book, percent of packets with a valid
  BBO, and spread, midpoint-jump, and top-level quantity distributions.
- **Determinism**: whether a second replay gives the same summaries.
- **Reproduction hints**: a `feed_replay` command for each representative
  failure.

Hard failures block accepting the feed; warnings need an explanation in the
feed review.

## Review Checklist

Before accepting a new feed:

- [ ] Source side convention confirmed and mapped to aggressor side.
- [ ] Book update kind confirmed: absolute quantities, deltas, order-level
      changes, or periodic snapshots.
- [ ] Snapshot and sequence-gap recovery behavior confirmed.
- [ ] Hard invariants run on an active fixture window.
- [ ] Locked/crossed examples, if any, inspected with `feed_replay`.
- [ ] Trade-direction mismatches inspected against the pre-trade book.
- [ ] Volume and update-rate statistics compared with source expectations.
- [ ] Replay determinism verified.
- [ ] Every update the recorder emits round-trips through the live stream
      exactly (see [Live Stream](#live-stream)).
- [ ] Signal sampling tests added or updated so the feed behavior is
      reviewable.

Background: [Market Data](../concepts/market-data.md),
[Market Update Types](../architecture/market-update-types.md),
[Feed Replay](feed-replay.md).
