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

- When adding a new signal, add a capture test with reasonable sampling that
  exercises interesting points in time. Prefer `TradeSampler` when trade-time
  behavior matters, or `EOPSignalSampler` around the new signal when
  end-of-packet behavior matters. An `Expression` such as `signal > X` can be a
  useful way to sample only meaningful changes.
- The capture test should always also capture enough context to understand the
  market state: best bid price, best bid quantity, best ask quantity, best ask
  price (`BP`, `BQ`, `AQ`, `AP`), `TradeAttrImpulse(signed_quantity)`, and
  `TradeAttrImpulse(price)`.
- The fixture should contain at least 200 rows so there is enough data to reason
  about the signal behavior.

## New Market Data Sources

- Every capture writer, and every backfill path for it, must write one file per
  instrument and stream per UTC-aligned 15-minute window (`SEGMENT_SECONDS=900`,
  the production setting for every service). Request batching, polling
  intervals, catch-up, and restarts must not change file boundaries: buffer or
  append until the window closes, and never let a file span two windows. Only
  the first window of a capture or backfill may be partial. A restart mid-window
  must resume into that window's single file (reopen it, or re-fetch the window
  from a checkpoint) rather than leave a second file for the same window.
- Order-by-order sources must also write a full book snapshot every minute,
  in their own snapshot stream (so also one file per window), so replay can
  seed close to any start time.
- New on-chain (EVM log) sources should implement `OnchainVenue` on the shared
  engine in `crates/market_data/src/onchain/` rather than a new capture loop;
  it already provides finality, windows, snapshots, checkpoints, the spool, and
  the live feed.
- Every capture writer must announce each finalized archive file to the segment
  spool (`MARKET_DATA_SEGMENT_SPOOL`). The variable is required: resolve it with
  `avro_files::require_segment_spool` at startup so a misconfigured writer fails
  immediately instead of capturing into a tree nothing registers. A run that
  means to go unregistered sets `none`. Rotating writers get this from
  `avro_files::finalize_avro_file`; writers that publish complete files directly
  must call `avro_files::write_segment_spool_event`. Without it, files stay on
  the capture host: they are never registered in `market_data_segments`, never
  uploaded, and never shown on the dashboard.
- Make `classify_partition` in `src/algo_trading/market_data/catalog.py` map the
  writer's on-disk path layout to an instrument. Spool ingestion leaves
  unmapped events queued. Check in the market config the mapping needs under
  `crates/market_data/config/`.
- Run the writer as a capture service that sets `MARKET_DATA_SEGMENT_SPOOL`,
  for example one generated from the production services config. Then confirm
  its rows appear in `market_data_segments` with status `uploaded`.

## Signal And Feed Parser Changes

- Before modifying a signal or feed parser, check whether the repo already has
  sufficient capture tests that show the current behavior.
- If coverage is not sufficient, add the missing capture tests and commit them
  in an earlier commit before changing the signal or parser.
- After making the signal or parser change, inspect the capture test diffs and
  ensure the behavior change is reflected in a way that makes sense.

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
  target capture or simulation fixtures.
- Profile the named target fixtures before changing code and record the
  baseline timing/profile numbers.
- Make the optimization, then rerun profiling on the same target fixtures with
  the same command, data, and build mode.
- If the change improves performance, run all capture and simulation fixture
  tests and ensure none broke before committing:
  `PYTHONPATH=src python3 -m unittest tests.test_data_capture tests.test_strategy_simulation`.
- Commit the optimization only after the profile comparison is positive and the
  fixture suites pass.

## Capture Test Diffs

- When changing or regenerating capture tests, review the fixture and snapshot
  diffs from the perspective of an independent reviewer.
- Confirm that every changed row, column, timestamp, and value is explained by
  the intended code or spec change.
- Treat unrelated fixture churn, suspicious missing rows, unexpected extra rows,
  or unexplained value changes as blockers to committing until they are
  understood and called out.
