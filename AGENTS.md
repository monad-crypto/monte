# Repository Instructions

## Git Commit Messages

- When creating git commits, use Conventional Commits format for the first line:
  `type(scope): concise summary`
- Use common types such as `feat`, `fix`, `docs`, `test`, `refactor`, `chore`, `perf`, `ci`, and `build`.
- Include extra detail in the commit body when useful.
- Favor bullet points on subsequent lines.
- Explain both what changed and why when the context is not obvious.
- Bias toward brevity. Less-important changes should be more brief.

## Terminology

- Use the terms in `docs/glossary.md` in code, docs, config, and commit
  messages. Do not introduce a synonym for a term it defines; when touching
  code that uses a name the glossary lists as replaced, prefer the canonical
  term in new code.
- Signal sampling tests are `tests/test_*signal_sampling*.py`.

## Production Strategies

- Do not name or describe specific production strategies in docs, code
  comments, commit messages, or PR descriptions: no prod strategy IDs, their
  configs, wallets or accounts, or incidents tied to one. Describe the general
  case instead, such as "a Quoter in `modify` mode on KURU2" rather than
  "strategy N".

## Running Tests

- Before opening a PR, run the full Rust and Python suites, whatever the
  change touches:
  `cargo test --workspace` and
  `PYTHONPATH=src python3 -m unittest discover -s tests`.
  The Python signal replay tests build and run the recorder and
  `signal_sampling` binaries, so a Rust-only change can break them.
- A change that touches only Markdown (`*.md`) and code comments can skip
  both: nothing builds or reads them, and CI still runs them. This does not
  cover a Rust doc comment's code block, which `cargo test` runs as a
  doctest, or a string such as a Python docstring that code reads.
- The Python suite needs Python 3.10 or newer. Where `python3` is older, use a
  newer interpreter such as `python3.12`.
- CI runs both suites on every PR (`.github/workflows/tests.yml`).

## Python And Rust Module Size

- Try to avoid creating long Python or Rust files (>1000 LOC). If a file grows
  this large, consider whether it should be broken up into smaller modules that
  are logically organized.
- This applies to production code. Test files are expected to be much longer,
  and length alone is not a reason to split one: a long test file is usually
  just thorough coverage plus the fakes it drives, which is what we want. Split
  one only when there is a real reason, such as a harness a second module needs
  to share, and do it in its own commit rather than inside a feature change.

## New Signals

- When adding a new signal, add a signal sampling test with reasonable sampling
  that exercises interesting points in time. Prefer `TradeSampler` when
  trade-time behavior matters, or `EOPSignalSampler` around the new signal when
  end-of-packet behavior matters. An `Expression` such as `signal > X` can be a
  useful way to sample only meaningful changes.
- The signal sampling test should always also include enough context to
  understand the market state: best bid price, best bid quantity, best ask
  quantity, and best ask price (`BookField(instrument, side, field, 0)`, which
  writes `best_bid_price_0`, `best_bid_quantity_0`, `best_ask_quantity_0`, and
  `best_ask_price_0`), `TradeAttrImpulse(signed_quantity)`, and
  `TradeAttrImpulse(price)`.
- The fixture should contain at least 200 rows so there is enough data to reason
  about the signal behavior.

## New Market Data Sources

- Read `docs/architecture/recording.md` first: it explains the model behind
  the rules below.
- Every recorder, and every backfill path for it, must write one segment per
  instrument and stream per UTC-aligned 15-minute window (`SEGMENT_SECONDS=900`,
  the production setting for every service). Request batching, polling
  intervals, catch-up, and restarts must not change segment boundaries: buffer
  or append until the window closes, and never let a segment span two windows.
  Only the first window of a recording or backfill may be partial. A restart
  mid-window splits a window only where data is really missing: a venue that
  can re-fetch the window (an on-chain recorder, from its newest archived book
  snapshot) resumes into its single segment, while a live-only venue ends the
  earlier segment where that run stopped and starts a new one where the restart
  began, so the gap shows in the names. Recorders finalize their open segments on SIGINT and
  SIGTERM, and on start finalize any segment a crashed run left open.
- A recorder must exit with an error whenever a connection it records from
  ends, including on a websocket Close frame, so the service manager restarts
  it. Do not run several connections in one process where one can end while
  another keeps the process alive: give each its own unit, as Binance, Bybit,
  and OKX do per category.
- Order-by-order venues must also write a full book snapshot every minute,
  in their own snapshot stream (so also one segment per window), so replay can
  seed close to any start time.
- New on-chain (EVM log) venues should implement `OnchainVenue` on the shared
  on-chain recorder in `crates/market_data/src/onchain/` rather than a new
  recording loop; it already provides finality, windows, snapshots,
  resume, the spool, and the live stream.
- Avoid duplicating recorder, parser, or replay logic across venues. Reuse
  existing shared helpers (`OnchainVenue`, `RotatingAvroWriter`,
  `LiveBatcher`, `ReadyFrames`, `BackgroundAvroWriter`, etc.), and when a new
  venue shares logic with existing ones, factor it into a shared helper rather
  than copy-pasting.
- Do not throw away exchange timestamps. Map venue timestamps onto the common
  archive fields in `docs/reference/market-data-spec/README.md` ("Clock field
  per venue"): `receivedTimestampNs` (recorder receive time, the replay
  clock), `timestampNs` (venue matching-engine or execution time, exposed as
  `venue_timestamp_ns`), and `eventTimestampNs` (venue publish/message time,
  when reported separately from execution time). Preserve any additional
  distinct venue timestamps rather than dropping them, and update the
  clock-field table in `docs/reference/market-data-spec/README.md`.
- When a venue offers multiple feed or transport options (such as diff vs.
  snapshot depth streams, combined vs. per-symbol streams, or different
  endpoints/encodings), benchmark them to see which is faster and document the
  measurements and chosen option on the venue's page under
  `docs/venues/market-data/`.
- Every recorder must announce each finalized segment to the segment spool
  (`MARKET_DATA_SEGMENT_SPOOL`). The variable is required: resolve it with
  `avro_files::require_segment_spool` at startup so a misconfigured recorder
  fails immediately instead of recording into a tree nothing registers. A run
  that means to go unregistered, including a test, sets `none`. Rotating
  recorders get this from `avro_files::finalize_avro_file`; recorders that
  publish complete segments directly must call
  `avro_files::write_segment_spool_event`. Without it, segments stay on the
  recording host: they are never registered in the segment index
  (`market_data_segments`), never uploaded, and never shown on the Data
  Dashboard.
- No recorder reads a checked-in market config, and none may be added.
  `crates/market_data/config/` holds only `instrument-metadata.json`
  (quantity multipliers that are not 1) and `perpl-market-ids.json` (the
  Perpl market ID order entry trades for each instrument).
- Every recorder records only its recorded instruments, from the file
  `MARKET_DATA_RECORDED_INSTRUMENTS` names (each unit's `instruments` in the
  production services config); there is no "all". The host lists the venue's
  native IDs. The venue resolves each market's definition at startup in
  `crates/venues` and names it by a checked-in rule, with tests pinning every
  existing name. Every segment carries the definition in its header
  (`market_definition`). See `docs/architecture/market-definitions.md`; the
  Hyperliquid recorder is the reference.
- Add the venue to `BASE_UNIT_VENUES` or `CONTRACT_SIZED_VENUES` in
  `crates/market_data/src/instrument_metadata.rs`; a venue in neither cannot
  replay or be consumed live.
- Publish the frames of one socket read as one envelope per market, as
  replay merges their rows into one packet: add each event to the market's
  `LiveBatcher`, hold its archive row with `BackgroundAvroWriter::hold_with`,
  take the rest of the read with `ReadyFrames`, and flush every market
  (publish, then release the held rows) once nothing is left. A websocket recorder that
  publishes per frame gives a live strategy one cycle per frame where replay
  gives one.
- Every `publisher_sequence` a recorder takes must reach the live stream. A
  recorder that numbers a message and then does not publish it leaves a hole
  the strategy reads as lost messages, which holds its feed invalid; publish
  the envelope even when the message normalizes to no updates, which consumers
  parse to no packet. See `docs/architecture/feed-validity.md`.
- Every update a recorder normalizes must come off the live stream exactly as
  replay builds it. Build `MarketDataUpdate`s with the same normalizer replay
  uses and publish them with `live_updates_from_market_data_updates`, which
  sends each one whole through its serde derive; do not write per-venue JSON
  for them. A new field or variant on `MarketDataUpdate` needs a serde derive
  and, for a raw amount wider than `u64`, `crate::decimal_string`. Add a case
  for it, with every optional field set, to
  `every_update_round_trips_through_the_live_envelope`. A consumer drops an
  envelope it cannot parse, which holds its feed invalid, so a change to these
  types ships to consumers before the recorders that publish it. See the live
  stream section of `docs/architecture/market-data-correctness.md`. The one
  exception is the on-chain proposed channel, which can publish an abandoned
  proposal's updates before resyncing; keep it to the shared engine.
- Add the recorder's on-disk layout of market directories to
  `classify_partition` in `src/algo_trading/market_data/catalog.py`. It, like
  replay, names a market from its segments' headers, then from its market
  directory's `legacy-market.json` sidecar, which exists only for segments
  recorded before their venue wrote definitions. Spool ingestion leaves
  unmapped events queued.
- Run the recorder as a service that sets `MARKET_DATA_SEGMENT_SPOOL`, for
  example one generated from the production services config (currently under
  `recorders`, as `algo-mm-recorder-<name>.service`). Then confirm
  its rows appear in `market_data_segments` with status `uploaded`.
- Document it: a page under `docs/venues/market-data/`, written for someone
  learning what the venue publishes (instruments, book and trades, gaps and
  validity), with recorder setup, segment layout, and parser details in a
  final Recording and Development section. Add it to that README's table
  and to the venue table in `docs/README.md`.

## New Trading Venues

- Read `docs/architecture/prod-strategy-architecture.md` and
  `docs/concepts/order-management.md` first. Hyperliquid (#320, then #411)
  is the reference for an off-chain venue, Perpl or Crystal for an on-chain
  one.
- Record the venue first (see New Market Data Sources). A strategy trades
  from its live stream, and simulation replays its recordings.
- Make the venue simulatable before trading it live, so strategies are
  developed in simulation on the same rules. Give it a `SourceExchange`
  variant and classify it in every method there (on-chain, order-by-order,
  book depth cap, snapshot wait, trades leading the book). Then give it a
  queue model in `QueueModel::for_instrument`
  (`crates/simulator/src/simulator/level_queue.rs`): `OrderByOrder` for a
  book keyed by order, or `Levels` for an aggregate book. A level venue is
  enabled only once recordings show how its trades are ordered against the
  book messages that show them. Measure this as described in
  `docs/concepts/simulator-fill-model/level-venue-measurements.md`
  ("Enabling another venue"), record the result there, and set `images` and
  `book_lead_ns` from it. A venue with no queue model is refused by the
  simulation spec, and the queue model must never be guessed: with the wrong
  book lead, a trade the book showed first is counted twice against the
  queue ahead of our order. Add the instrument to
  `accepts_a_simulator_on_an_order_by_order_or_level_venue`, plus a Quoter
  fixture whose fills are checked against the recorded trades (#204 is
  the model).
- Add the venue to the venue capability table
  (`algo_mm_core::venue_capabilities`), with a comment that says how each
  value was established (venue docs, or measured on testnet), and to
  `each_venue_has_its_rules`. Live config validation, the order manager,
  cancel identifiers, and the simulator all read it, so a wrong entry makes
  simulation disagree with live without failing anything. If the adapter
  sets `client_order_ids`, it must put the ID on every order. Leaving a
  venue out gives it `NO_ADAPTER`, which claims client order IDs and modifies.
- Add default fees to `default_fee_bps` in `crates/venues/src/fees.rs`: the
  lowest-volume tier, with the source and date. Where fills carry no fee,
  set `fills_report_fees: false`; the adapter then charges configured or
  default fees.
- Live order size rules and simulated ones must agree. Size the strategy's
  orders with the venue's grid, minimum quantity, and minimum value from
  `order_rules`, and record the same limits in the market definition so
  `recorded_size_rules` gives them to simulation.
- Avoid duplicating order-entry boilerplate across venues. Order entry runs on
  its own `<venue>-oe` worker thread (`WorkerVenue`), so the main thread only
  enqueues requests and drains events. Reuse shared infrastructure
  (`live_session` for websocket venues, `evm::live` for on-chain venues,
  `UntimedRequests`, `resting_at_startup`), and consolidate common logic into
  shared helpers rather than copy-pasting across adapters. Do not block the
  main thread on the network.
- Startup, before any order: check the configured instrument and tick
  against the venue's own market data, cancel resting orders through
  `resting_at_startup`, and read the starting position from the account
  (perps) or from `target_base_quantity` (spot) in `venue_position`. Refuse
  to start on an order in another market.
- Record all common order-entry timestamps
  (`docs/core-workflow/post-trade-analysis.md`, "Latency Timestamps") and do
  not throw away exchange timestamps. The strategy holds each action record
  until the worker times its request (`WorkerOutput::time`), so time every
  request: `send_start_ts` and `send_done_ts` around the send, after signing
  (plus `receipt_poll_start_ts` when polling on-chain receipts), and default
  timing for one nothing is sent for (refused, already covered, or dropped in
  recovery or after a fatal), or its record is never written. On every
  response, set `answer_observed_ts` when the worker receives the reply or
  update, and map the venue's own timestamp (fill time, order-update time,
  execution-report time, or block time) to `venue_ts` whenever the venue
  provides one. `UntimedRequests` keeps that account for a worker that queues
  requests; test it as `every_request_is_timed_sent_or_not` does, and add
  the venue to the table in `docs/core-workflow/post-trade-analysis.md`
  ("What each venue sets").
- When a venue offers multiple order-entry mechanisms or transport options
  (such as websocket vs. REST, batch vs. single-order endpoints, or direct
  vs. relayed/forwarded submission), benchmark them to see which is faster
  and document the measurements and chosen path on the venue's page under
  `docs/venues/order-entry/`.
- Map every venue refusal to a specific `RejectReason`. Local checks
  (tick, size, minimum value) must be classified as such, so a strategy
  repeating them stops quickly. `VenueError` is for refusals nothing else
  covers, not the default.
- Recover a lost connection, or fail. After a reconnect, settle every open
  order from the venue's order status and fill history. A fill the strategy
  did not place, a liquidation, or a position the fills do not explain is
  fatal. On a fatal, and on shutdown with orders open, cancel them.
- Wire the config through: a `VenueConfig` variant with its `KeyUse`,
  validation, `worker_venue`, `multi_venue`, `venue_position`,
  `wallet_lock` (claim the key, and the account if it differs),
  `wallet_telemetry`, and `wallet_balances`. These matches are exhaustive, so
  the compiler finds them, but check each one's meaning, not just that it
  compiles.
- Test against a fake venue in the venue's crate: replies, rejects, fills,
  reconnect recovery, and the startup and shutdown cancels, including any
  signing checked byte for byte against the venue's reference SDK. Add a
  strategy simulation fixture on the venue's recorded data. Before calling
  it done, check on testnet or with minimum size: fills and position, reject
  texts, startup and shutdown cancels, and recovery after a disconnect.
  Say in the PR which of these was checked live.
- Document it: a page under `docs/venues/order-entry/`, written for someone
  learning how the venue's order entry behaves, in the standard order
  (orders, fills and fees, position and margin, startup and shutdown,
  failures and recovery, configuration), with what only someone changing
  the adapter needs in a final Implementation Notes section. Add a row to
  that README's venue table, a column in its comparison table, the venue to
  the venue table in `docs/README.md`, and the venue lists in
  `docs/operations/live-strategies.md` and
  `docs/reference/config-schema.md`.

## Markouts

- Markouts are a common way to compare and select strategies, configs, and
  fill rules, so every markout must use the same mark: the instrument's
  `Microprice` with `exclude_own_orders: true` (the markout mark in
  `docs/glossary.md`). This holds live, in simulation analysis, and in
  one-off research scripts. Do not mark to a midpoint, which reads a fill on
  the book's thin side as a loss before the market moves, nor to the
  strategy's PnL mark signal, which is often a midpoint.
- Replayed books never show our own orders, so offline a plain `Microprice`
  gives the same value; set `exclude_own_orders` anyway, so the same code is
  right live.
- A markout number computed against any other mark is not comparable with the
  rest; say so wherever it is reported.

## Signal And Venue Parser Changes

- Before modifying a signal or venue parser, check whether the repo already has
  sufficient signal sampling tests that show the current behavior.
- If coverage is not sufficient, add the missing signal sampling tests and commit
  them in an earlier commit before changing the signal or parser.
- After making the signal or parser change, inspect the signal sampling test
  diffs and ensure the behavior change is reflected in a way that makes sense.

## Actor And Strategy Logic Changes

- Whenever making an actor or strategy logic change, run all simulation fixture
  tests before finishing. At minimum, run:
  `PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation`.
- If the fixture outputs change, inspect the action, response, state, and result
  diffs from the perspective of an independent reviewer. Confirm the change is
  explained by the actor or strategy behavior change before committing.
- If a change causes any simulation test to become much worse, currently
  defined as new PnL <= -1000, especially point this out to the user.

## Research Runs

- Run signal sampling and strategy simulations over real market data with
  `ALGO_MM_CARGO_PROFILE=release`, so the Python wrappers build and run
  release binaries: identical output, 5-7x faster.
- Leave it unset (`dev`) for tests, locally and in CI: `dev` compiles faster
  and keeps overflow checks and `debug_assert!`s.

## Performance Optimization Workflow

### Offline (`signal_sampling` and `strategy_simulation`)

- When optimizing offline performance, the user will usually name one or more
  target signal sampling or simulation fixtures.
- Measure the named target fixtures before changing code using **both**
  callgrind instruction counts (`valgrind --tool=callgrind` +
  `callgrind_annotate` on a release binary, which removes wall-clock noise and
  shows exact per-function instruction cost) **and** wall-clock timing paired
  with the built-in `--features profiling` counters (`ALGO_MM_PROFILE=1` /
  `--profile`); see `docs/core-workflow/profiling.md`. Record the baseline
  instruction counts, wall time, and profile breakdown.
- Make the optimization, then rerun both callgrind instruction counts and
  wall-clock/profile timing on the same target fixtures with the same command,
  data, and build mode.
- If the change improves performance, run all signal sampling and simulation
  tests and ensure none broke before committing:
  `PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'`
  and `PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation`.
- Commit the optimization only after the before/after comparison is positive
  and the fixture suites pass.

### Live Tick-to-Trade

- Start from production's incremental hop timestamps in `actions.csv` and
  `responses.csv` (`docs/core-workflow/post-trade-analysis.md#latency-timestamps`),
  computing p50, p90, p99, and max per hop to locate where latency actually
  concentrates before changing code:
  - `feed_receive_ts` -> `packet_publish_ts`: recorder parsing, normalization,
    and batching.
  - `packet_publish_ts` -> `packet_receive_ts`: NATS delivery and socket read.
  - `packet_receive_ts` -> `decision_ts`: envelope decode, feed/signal update,
    and Actor decision.
  - `decision_ts` -> `action_enqueue_ts`: order manager and handoff to the
    venue worker.
  - `action_enqueue_ts` -> `send_start_ts`: venue worker queueing,
    serialization, and signing.
  - `send_start_ts` -> `send_done_ts`: network write or synchronous RPC/REST
    send.
  - `send_done_ts` -> `receipt_poll_start_ts` -> `answer_observed_ts` ->
    `response_apply_ts`: receipt polling, venue reply, and response apply.
- Cross-check with the live status line's per-window `envelope_*`,
  `delivery_*`, and `busy_*` percentiles
  (`docs/architecture/prod-strategy-architecture.md#envelope-timing`) to spot
  tail spikes and head-of-line blocking that averages hide.
- After deploying, re-measure the same hops to confirm the target hop improved
  without regressing another.

## Signal Sampling Test Diffs

- Signal sampling tests rewrite any fixture whose output changed and then
  fail; there is no variable to set. Review the rewritten fixtures with
  `git diff tests/fixtures`, and compare new tests' output with
  `assert_matches_fixture` from `tests/signal_sampling_fixture.py`.
- When changing or regenerating signal sampling tests, review the fixture diffs
  from the perspective of an independent reviewer.
- Confirm that every changed row, column, timestamp, and value is explained by
  the intended code or spec change.
- Treat unrelated fixture churn, suspicious missing rows, unexpected extra rows,
  or unexplained value changes as blockers to committing until they are
  understood and called out.
