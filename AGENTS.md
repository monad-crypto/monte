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
- The Python suite needs Python 3.10 or newer. Where `python3` is older, use a
  newer interpreter such as `python3.12`.
- CI runs both suites on every PR (`.github/workflows/tests.yml`).

## Python And Rust Module Size

- Try to avoid creating long Python or Rust files (>800 LOC). If a file grows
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

## Performance Optimization Workflow

- When optimizing code performance, the user will usually name one or more
  target signal sampling or simulation fixtures.
- Profile the named target fixtures before changing code and record the
  baseline timing/profile numbers.
- Make the optimization, then rerun profiling on the same target fixtures with
  the same command, data, and build mode.
- If the change improves performance, run all signal sampling and simulation
  tests and ensure none broke before committing:
  `PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_*signal_sampling*.py'`
  and `PYTHONPATH=src python3 -m unittest tests.test_strategy_simulation`.
- Commit the optimization only after the profile comparison is positive and the
  fixture suites pass.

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
