# Databento Market Data

- **Databento is the market data vendor we record US equities from,** venue
  ID `DB`.
- **Supported schemas.** Only `MBP-1`, `CMBP-1`, `MBP-10`, `MBO`, and `Trades`
  are parsed. Other DBN schemas (`OHLCV`, `TBBO`, `BBO`, `Imbalance`,
  `Statistics`, `Status`) are not recorded.
  - `MBP-1`, `CMBP-1`, and `MBP-10` subscriptions stream their book schema
    plus `Trades`; every book message is a full top-1 or top-10 image.
  - `MBO` subscriptions stream `MBO` alone (which carries trades inline) with
    live snapshot seeding and write a 1-minute full book snapshot into a
    separate `snapshots` stream for replay seeding.
- **Each `(dataset, schema)` subscription is its own namespace,** so one share
  recorded from two subscriptions is two instruments: `DB.EQUSM.SPY`,
  `DB.XNASB.SPY`, `DB.XNASI.SPY`, and `DB.XNASMBO.SPY`.
- **Engine handling:** `MBP-1`/`CMBP-1`/`MBP-10` subscriptions resolve to
  `SourceExchange::Other("DB")` (every book message is a full image, so the
  Feed is valid immediately). `MBO` (`DB.XNASMBO.*`) resolves to
  `SourceExchange::DatabentoMbo` (`is_order_by_order() == true`,
  `feed_waits_for_a_snapshot() == true`), so a live consumer joining
  mid-session waits up to 1 minute for the next `RecorderBookSnapshot` and
  gets the Engine's order-by-order stale-order and snapshot guards. Neither is
  capped by `max_book_depth_bps` or applies trades to the book.
- **Trade side can be unknown** (`N`); replay and the live stream infer it.
- **Backfillable.** Unlike the live-only venues, a gap can be filled from
  Databento's historical API.
- **Not simulatable.** Databento has no queue model, so the simulation spec
  refuses a simulator on its instruments.

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
- [Gaps and Validity](#gaps-and-validity)
- [Recording and Development](#recording-and-development)

## Instruments

| Dataset | Schema (`DATABENTO_SCHEMA`) | Namespace | Book | Trades |
| --- | --- | --- | --- | --- |
| `EQUS.MINI` | `mbp-1` (default) | `EQUSM` | `MBP-1`: top of book, composite of the smaller venues licensed for it; not Nasdaq or NYSE | Its venues' prints, anonymized |
| `XNAS.BASIC` | `cmbp-1` (default) | `XNASB` | `CMBP-1`: Nasdaq's own best bid and ask | Nasdaq's own prints (publisher 81). The archive also holds PSX, Texas, and the FINRA/Nasdaq TRFs' off-exchange prints (publishers 82 and 83, which can print well away from the book), but the instrument does not carry them, live or in replay |
| `XNAS.ITCH` | `mbp-10` (default) | `XNASI` | `MBP-10`: 10-level depth on Nasdaq TotalView-ITCH | Nasdaq TotalView prints |
| `XNAS.ITCH` | `mbo` | `XNASMBO` | `MBO`: full L3 order-by-order book on Nasdaq TotalView-ITCH, plus 1-minute snapshots in `snapshots/` | Inline `MBO` `Trade` records (`Fill` records are archived but not emitted as duplicate trades or book reductions) |

- **Native ID: the raw symbol** (`raw_symbol`), trimmed and uppercase, such
  as `SPY`.
- **Instrument ID:** `DB.<namespace>.<symbol>`, from the naming rule in
  `crates/venues/src/databento.rs`. The namespace identifies the subscription
  (`EQUSM` for `EQUS.MINI`, `XNASI` for `XNAS.ITCH` `mbp-10`, `XNASMBO` for
  `XNAS.ITCH` `mbo`); the symbol is the raw symbol keeping only letters and
  digits. `BRK.B` in `EQUS.MINI` is `DB.EQUSM.BRKB`. Split an instrument ID
  on its first dot only: the symbol is `EQUSM.BRKB`.
- **Market definition:** each segment's header carries instrument, raw
  symbol, dataset, kind, base, and quote under `market_definition`, so a
  symbol any installation recorded replays and registers. See
  [Market Definitions](../../architecture/market-definitions.md).
- **Units (US equities only):** `DATASETS` (`crates/venues/src/databento.rs`)
  is restricted to US equity datasets whose sizes are shares (base units), so
  Databento instruments need no `instrument-metadata.json` entry. Futures and
  options datasets (e.g. `GLBX.MDP3`) are contract-sized and refused until
  multipliers are wired in.
- **No lookup before recording.** Databento's only symbol lookup is its
  keyed historical API. Instead the live recorder exits with an error if the
  gateway reports it could not resolve a raw symbol, or has not sent a symbol
  mapping for every raw symbol 60 seconds after the session starts. A
  backfill's historical requests refuse such a symbol themselves.
- **Renamed:** Databento markets were first recorded as
  `DATABENTO.<symbol>`, all from `EQUS.MINI`. Unlike Kuru's rename, the
  archive was rewritten to the new names, so nothing persisted keeps the old
  one.

## Book and Trades

### The book

- **Venue channels:** `MBP-1` (`EQUS.MINI`), `CMBP-1` (`XNAS.BASIC`),
  `MBP-10` (`XNAS.ITCH`), each paired with `Trades`; or `MBO` (`XNAS.ITCH`,
  which carries trades inline).
- **Level/BBO subscriptions (`MBP-1`, `CMBP-1`, `MBP-10`):** every book
  message is a full image of top-1 or top-10 levels, so every one replays as a
  `BookSnapshot` and the book is complete from the first book packet.
  `CMBP-1` has no sequence number or order counts, so those are recorded as
  absent and zero.
- **Order-by-order subscription (`MBO`):** live recording subscribes with
  `use_snapshot(true)` to seed the resting book on connect, writes every raw
  MBO record (`Add`, `Modify`, `Cancel`, `Clear`, `Trade`, `Fill`) to
  `events/`, and writes a full resting-book snapshot every minute to
  `snapshots/` (and publishes a `RecorderBookSnapshot` live every minute) once
  the book holds a complete image (`F_SNAPSHOT`→`F_LAST`, `Clear`, or an
  archived snapshot). Replay seeds from the latest snapshot at or before the
  start time, fast-forwards to the start, and applies the same `MboBookState`
  normalizer live uses. Each snapshot keeps every order's `queueSequence` and
  the writer's `nextQueueSequence`, so replay publishes the same
  `queue_sequence` values the live stream did.
- **All subscriptions record events into the same Avro schema**
  (`databento_market_event.avsc`), with separate union branches for `Bbo`,
  `Trade`, `Book`, and `Mbo`; every row keeps its `publisherId`. MBO snapshots
  use `databento_orderbook_snapshot.avsc`.
- **The Engine keeps it all and corrects nothing.** Non-MBO Databento
  subscriptions resolve to `SourceExchange::Other("DB")` and `MBO` resolves to
  `SourceExchange::DatabentoMbo`: neither is capped by `max_book_depth_bps`,
  and neither applies trades to its book. See
  [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps)
  and [Adjusting Books for Trades](../../concepts/market-data.md#adjusting-books-for-trades).
- **Measured `XNAS.ITCH` `mbp-10` vs. `mbo` (2026-12-04 14:30:00–14:32:00 UTC,
  `SPY`):** both schemas derive from the same Nasdaq ITCH capture and showed
  identical matching-engine-to-gateway latency (`tsRecvNs - tsEventNs` =
  `tsInDelta`: p50 `167.0 µs`, p90 `169.1 µs`, p99 `175.2 µs`, max
  `2,319.1 µs` for `mbp-10` + `trades`; p50 `167.2 µs`, p90 `168.9 µs`, p99
  `175.4 µs`, max `2,319.1 µs` for `mbo`). Over that 2-minute market-open
  window, `mbp-10` + `trades` produced 87,713 events (86,170 book + 1,543
  trades; 2.68 MB Avro) while `mbo` produced 206,604 events (4.58 MB Avro, plus
  17 KB for 2 snapshots of 163 and 1,376 resting orders), and reconstructed top-10
  levels and trade counts matched `mbp-10` + `trades` identically. Live
  gateway-to-host delivery latency has not yet been benchmarked (requires a live
  `XNAS.ITCH` license).

### Trades

- **One trade per message,** from `Trades` (or inline `Action::Trade` in
  `MBO`; `MBO` `Action::Fill` records are archived without emitting a second
  trade or mutating the book, since Databento always pairs fills with `Cancel`
  records).
- **Which publishers' trades an instrument carries** is `trade_publishers`
  on its dataset in `crates/venues/src/databento.rs` (every publisher on
  `EQUS.MINI` and `XNAS.ITCH`; Nasdaq alone on `XNAS.BASIC`). A print it does
  not carry still takes a publisher sequence, published as an empty envelope,
  and never reaches trade-side inference.
- **Trade side.** Some equity trade rows report side `N`. The recorder
  stores that raw unknown side. Live publish and historical replay infer a
  buy or sell side from the current BBO, then from the tick rule, so trade
  signals stay signed.
- **Trades without a positive price and size** are dropped by the
  normalizer (`level_events::is_print`); see
  [Trades](../../architecture/venue-book-messages.md#trades).

### Simulation

- **No queue model.** `QueueModel::for_instrument` returns none for
  `SourceExchange::Other`, so a simulation cannot place orders on a
  Databento instrument. (`EQUS.MINI` and `XNAS.BASIC` send only the best
  level, while `XNAS.ITCH` provides 10 levels or full MBO depth, but Databento
  has no live trading adapter or queue model wired in; see
  [Enabling another venue](../../concepts/simulator-fill-model/level-venue-measurements.md#enabling-another-venue).)
  Databento instruments still drive signals in signal sampling and
  simulation.

### Clock

- **Replay runs on `tsRecvNs`,** and keeps `tsEventNs`. Databento's receive
  time is `ts_recv` as the DBN message carries it, which is Databento's
  gateway, not our host. Every other websocket venue uses the recorder's own
  clock. See
  [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).
- **Live runs on the strategy's receive time;** see
  [Which Clock A Packet Runs On](../../concepts/market-data.md#which-clock-a-packet-runs-on).

## Gaps and Validity

- **Seeding:**
  - `MBP-1`, `CMBP-1`, and `MBP-10` subscriptions need no seeding: every book
    message is a full top-1 or top-10 image, so a live Feed is complete
    within milliseconds.
  - `MBO` subscriptions seed on connect via Databento's `use_snapshot(true)`
    stream, and publish a `RecorderBookSnapshot` (and write to `snapshots/`)
    every minute so a live consumer joining mid-session or a historical replay
    seeds within a minute. See
    [How each venue seeds](../../architecture/market-data-feeds.md#how-each-venue-seeds).
- **Backfill fills gaps.** A stopped recorder's gap can be backfilled from
  Databento's historical API; see [Backfill](#backfill).
- **No `EQUS.MINI` session starts from Sunday 09:30 to Monday 06:00 UTC.**
  Databento's gateway maps no `EQUS.MINI` symbol for a session started then,
  around its Sunday 10:30 UTC restart, so the recorder waits for Monday 06:00
  before connecting. US equities do not trade in that window. A session
  already open when it begins records on until the restart ends it.
- **Unresolved symbols end the recorder** (see
  [Instruments](#instruments)).
- **Feed validity** (unseeded, stale, crossed, gapped) is common to every
  venue; see [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

### Recorder

- **Binary:** `databento_recorder` (`crates/market_data/src/databento.rs`).
  One recorder records one `(dataset, schema)` subscription, over its own live
  session, so each runs as its own unit (`algo-mm-recorder-<name>`), generated
  from the production services config. Shared settings are in
  [Live Recording Setup](../../operations/recorder-setup/README.md).
- **`DATABENTO_API_KEY`** must be set in the recorder environment.
- **`DATABENTO_DATASET`** names the dataset (default `EQUS.MINI`). It must be
  one of the US equity datasets in `DATASETS`.
- **`DATABENTO_SCHEMA`** (optional) selects the book schema when a dataset
  offers more than one (for `XNAS.ITCH`: `mbp-10` default, or `mbo`). The
  production services config requires every Databento unit to set
  `"extra_env": {"DATABENTO_DATASET": "<dataset>"}` (plus optional
  `"DATABENTO_SCHEMA"`), and refuses two units recording the same
  `(dataset, schema)` pair.
- **Recorded instruments:** the file `MARKET_DATA_RECORDED_INSTRUMENTS`
  names lists raw symbols, trimmed and uppercase, and nothing else:

  ```json
  { "instruments": [{ "raw_symbol": "SPY" }, { "raw_symbol": "QQQ" }] }
  ```

### Output

```text
MARKET_DATA_ROOT/
  db/
    <namespace, lowercase: equsm | xnasb | xnasi | xnasmbo>/
      events/
        <raw_symbol>/
          YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
      snapshots/           # MBO subscriptions only (1-minute resting-book snapshots)
        <raw_symbol>/
          YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **Each subscription's recorder locks only its own namespace directory,** so
  `XNASI` (`mbp-10`) and `XNASMBO` (`mbo`) can record side by side.
- **The live bus source is `DB`,** and the symbol includes the namespace
  (`EQUSM.SPY`, `XNASI.SPY`, `XNASMBO.SPY`).

### Backfill

`databento_backfill` in `algo-mm-market-data-backfill` backfills a timestamp
range:

- **Range:** `WRITE_START_NS` and `WRITE_END_NS`. For `MBO` backfills, the
  recorder first seeds the resting book from `DATABENTO_MBO_SEED_START_NS`
  (default: the most recent `04:00 UTC` at or before `WRITE_START_NS`, when
  Nasdaq ITCH is closed and empty year-round in both EST and EDT) up to
  `WRITE_START_NS`, writes an initial snapshot at `WRITE_START_NS`, and writes
  1-minute snapshots throughout `[WRITE_START_NS, WRITE_END_NS)`. Note that
  seeding from `04:00 UTC` downloads pre-window MBO volume on metered plans;
  set `DATABENTO_MBO_SEED_START_NS` explicitly only to a timestamp known to
  begin on an empty book (or containing a `Clear`).
- **Symbols:** the raw symbols of the recorded instruments file
  `MARKET_DATA_RECORDED_INSTRUMENTS` names.
- **Source:** the historical API at `DATABENTO_HISTORICAL_URL` (default
  `https://hist.databento.com`).
- **Output:** the same segments as live recording.

Running it through `backfill.py`, its other settings, and the stage,
verify, promote flow are in
[Data Backfill](../../operations/data-backfill/README.md#databento).

