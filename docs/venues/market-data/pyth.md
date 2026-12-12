# Pyth Pro

- **Pyth Pro (formerly Pyth Lazer) is a price feed, not a venue.** Pyth
  aggregates prices that first-party publishers (exchanges, market makers)
  contribute, and streams one aggregate per feed per channel tick. Venue ID
  `PYTH`. Its feeds include spot metals (`Metal.XAU/USD`), FX, US equities
  and indices.
- **What is recorded:** for each feed, Pyth's aggregate `price`, best bid,
  best ask, confidence, publisher count and market session, on one channel
  (default `fixed_rate@200ms`). There are no sizes, no depth and no trades.
- **The book is a top-of-book image** built from the best bid and ask, each
  at a fixed nominal quantity, so book-based Signals (`Midpoint`,
  `Microprice`, spread) work on it. `price` and `confidence` are archived but
  do not reach the Engine.
- **Engine handling:** resolves to `SourceExchange::Other("PYTH")`, like
  Databento `EQUS.MINI`: every book update is a full image, the Feed is valid
  from the first fresh quote, and it is neither capped by `max_book_depth_bps`
  nor adjusted for trades.
- **Backfillable** from Pyth Pro's REST history (`price/range`).
- **Not simulatable.** Pyth Pro is not a place to trade; the simulation spec
  refuses a simulator on its instruments.
- **Getting started:** get [an API key](#api-key), then
  record. Coding agents can follow
  [`skills/using-pyth-pro-market-data`](../../../skills/using-pyth-pro-market-data/SKILL.md).

## Contents

- [Instruments](#instruments)
- [Book and Trades](#book-and-trades)
- [Gaps and Validity](#gaps-and-validity)
- [Recording and Development](#recording-and-development)

## Instruments

- **Native ID: the feed's `pyth_lazer_id`,** an integer that Pyth never
  reuses (for example `346` for `Metal.XAU/USD`).
- **Instrument ID:** `PYTH.<dotted symbol>`, from the naming rule in
  `crates/venues/src/pyth.rs`. Each dot-separated part of the Pyth symbol is
  kept, uppercase, letters and digits only, as every monte instrument
  symbol is; `+` is spelled `PLUS` and `*` `STAR`, and other punctuation
  (`/`, `-`, `_`) is dropped, as Databento drops the dot of `BRK.B`. For
  example:

  | `pyth_lazer_id` | Pyth symbol | Instrument |
  | --- | --- | --- |
  | 346 | `Metal.XAU/USD` | `PYTH.METAL.XAUUSD` |
  | 172 | `Crypto.XAUT/USD` | `PYTH.CRYPTO.XAUTUSD` |
  | 3153 | `Metal.Index.GOLD/USD` | `PYTH.METAL.INDEX.GOLDUSD` |
  | 1398 | `Equity.US.SPY/USD` | `PYTH.EQUITY.US.SPYUSD` |
  | 327 | `FX.EUR/USD` | `PYTH.FX.EURUSD` |
  | 1 | `Crypto.BTC/USD` | `PYTH.CRYPTO.BTCUSD` |

  The asset class stays in the name, because Pyth lists the same ticker in
  several classes (`Metal.XAU/USD` and `Crypto.XAUT/USD` are different
  prices). Dropping punctuation could give two feeds one name (`BRK-B` and a
  later `BRKB`). Every feed in today's catalogue gets its own name, which a
  test checks against a checked-in sample and an ignored test against the
  live `/symbols`. The recorder refuses to start if two recorded feeds would
  share a name, and the recorder and backfill refuse to archive a feed under
  a name another feed already holds in the archive, so replay never has to
  choose between two.
- **Refused feeds.** The recorder refuses a feed that is not `stable`
  (`coming_soon`, `inactive`; the backfill also takes `inactive` feeds, for
  the time they were live), a `funding-rate` feed, a feed whose name would
  read as a perpetual (`monte_core::is_perp_symbol`), and a channel faster
  than the feed's `min_channel`.
- **Market definition:** resolved at startup from `GET /v1/symbols` (no key
  needed), and written to each segment's header under `market_definition`:
  instrument, `pyth_lazer_id`, symbol, name, description, asset and instrument
  type, exponent, quote currency, minimum and recorded channel, minimum
  publishers, schedule, and corporate actions when Pyth lists any. So any
  feed an installation recorded replays and registers without a catalogue
  lookup. See [Market Definitions](../../architecture/market-definitions.md).
- **Units:** prices are in the quote currency (USD for every feed above).
  Pyth publishes no size, so the venue is in `BASE_UNIT_VENUES` and needs no
  `instrument-metadata.json` entry.

## Book and Trades

### The book

- **One fresh quote is one book snapshot:** a bid and an ask level, each at
  `NOMINAL_QUANTITY` (1e12, chosen to be obviously synthetic), replayed as a
  `BookSnapshot`. Size-weighted Signals see equal sizes, so `Microprice`
  equals the midpoint.
- **Carried-forward ticks add nothing.** Every channel tick repeats every
  feed; a tick is fresh only if its `tsFeedNs` is newer than the last fresh
  one (or, where Pyth reported no feed time, if bid, ask or price changed).
  Carried-forward ticks are still recorded and numbered, and still reach the
  live bus, but produce no update, so the Engine sees the book change only
  when Pyth's price does, or when the quote stops being current (below).
- **A closed or stale quote clears the book, once:** the first tick whose
  `marketSession` is `closed`, or whose `tsFeedNs` is more than 30 s
  (`STALE_QUOTE_AGE_NS`, the live runtime's stale limit) before its
  `tsUpdateNs`, is a snapshot with empty sides, and later carried-forward
  ticks add nothing. A fresh quote in that state is empty too. The next
  fresh quote in session, generated within 30 s, seeds the book again.
- **An unusable quote empties the book:** a fresh tick with a side missing or
  not positive, or with bid at or above ask, is a snapshot with empty sides,
  which makes the Feed unseeded until the next usable quote. Pyth calls
  `bestBidPrice`, `bestAskPrice` and `confidence` experimental.
- **Prices are mantissas** with the row's `exponent` (for example `-8`); the
  normalizer scales them. If a feed's exponent changes from the one in its
  definition the recorder warns once and records the new exponent.
- **The Engine keeps it all and corrects nothing,** as for any
  `SourceExchange::Other` source. See
  [How Much Book The Engine Keeps](../../concepts/market-data.md#how-much-book-the-engine-keeps).

### Trades

- **None.** Pyth publishes prices, not prints.

### Simulation

- **No queue model.** `QueueModel::for_instrument` returns none for
  `SourceExchange::Other`, so a simulation cannot place orders on a Pyth
  instrument. Pyth instruments still drive Signals, for example as a
  fair-value reference for another venue's instrument.

### Clock

- **Replay runs on `tsUpdateNs`,** the channel tick Pyth published the quote
  at (`timestampUs` on the stream, `publish_time` in REST history). It is
  Pyth's clock, not our host's, and is the same in recording and backfill,
  so a backfilled segment replays like a recorded one. It also segments the
  files.
- **`tsFeedNs` is the venue time** (`venue_timestamp_ns`): when the
  publishers' price was generated. It is earlier than `tsUpdateNs` when the
  price is carried forward.
- **`tsLocalRecvNs`** is the recorder's socket receive time, kept for latency
  analysis. Replay ignores it.
- **The live envelope carries `tsUpdateNs` as its receive time,** so live and
  replay deliver the same packets at the same times.
- See
  [Clock field per venue](../../reference/market-data-spec/README.md#clock-field-per-venue).

## Gaps and Validity

- **Seeding:** none needed; the first fresh quote is a full image.
- **Market sessions.** Equities, FX and metals feeds keep ticking outside
  their sessions, with the last price carried forward and `marketSession`
  set to `closed` (or `preMarket`, `postMarket`, `overNight`). The runtime's
  own staleness check never sees this: carried-forward ticks are published as
  envelopes with no packet, which keeps silence detection quiet, and
  staleness is judged only on packets. So the normalizer clears the book when
  the session is `closed` or the quote is more than 30 s old
  ([The book](#the-book)), which leaves the feed unseeded: every strategy
  reading it evaluates no Actor until a fresh quote seeds it again. **Live
  trading caveat:** resting orders are left alone on an unseeded feed, and
  carried-forward envelopes keep `FeedSilence` from firing `stale_feed`, so a
  live strategy quoting a 24/7 venue against a Pyth reference will not
  auto-cancel resting orders on a market close or stale quote until the
  runtime cancels on seeded-to-unseeded transitions. Pre-market, post-market
  and overnight sessions stay valid while their quotes are fresh. Replay and
  live clear the book on the same tick.
- **Redundant connections.** The recorder opens all three Pyth Pro endpoints
  at once and keeps, per feed, only ticks newer than the newest it has
  already taken; it counts duplicates. It starts on the endpoints that open,
  as long as one does, and logs any that did not, so one endpoint down for a
  Pyth deploy does not stop recording. Once running, if any connection ends,
  the recorder exits and its supervisor restarts it, trying every endpoint
  again: it never carries on with fewer connections than it started with.
- **A silent connection counts as ended.** Pyth sends every fixed-rate tick
  even when no price moved, so a connection that has confirmed its
  subscription and then delivers nothing for ten channel intervals (at least
  10 seconds) ends the recorder, as does one that does not confirm the
  subscription within 15 seconds. An endpoint that does not open within 15
  seconds is left out; if none opens, the recorder exits.
- **Late ticks.** A segment is closed two seconds after its window ends by the
  host clock, while ticks are filed by Pyth's `tsUpdateNs`, so a tick stamped
  just before a boundary that arrives within those two seconds still goes in
  its window. One that arrives later is dropped and counted (the count is
  printed at exit), rather than reopening a finalized window.
- **Connections last at most 24 hours;** Pyth closes them, and the recorder
  restarts. A restart leaves a gap of a few seconds that backfill can fill.
- **Backfill fills gaps** from REST history, one minute at a time; minutes
  with no rows are logged and counted, not treated as errors.
- **Feed validity** (unseeded, stale, crossed, gapped) is common to every
  venue; see [Feed Validity](../../architecture/feed-validity.md).

## Recording and Development

### API key

The recorder needs a Pyth Pro key with WebSocket access, and the backfill
one with REST history access; see
[Pyth's docs](https://docs.pyth.network/pro/acquire-api-key). A key may cover
only some feeds. The recorder subscribes with `ignoreInvalidFeeds`, so Pyth
drops a feed it will not serve (unknown, unstable, not entitled, or not on
the channel) and streams the rest; the recorder logs the dropped feeds by
reason (`refused feeds notEntitled [346]; recording the rest`), and exits only
if Pyth drops every feed. A dropped feed's book never seeds. The backfill
exits naming a feed REST refuses. Put
the key in the environment without echoing it or writing it into the repo:
`read -rs PYTH_PRO_API_KEY && export PYTH_PRO_API_KEY`.

### Recorder

- **Binary:** `pyth_recorder` (`crates/market_data/src/pyth.rs`), one unit
  for every recorded feed. Shared settings are in
  [Live Recording Setup](../../operations/recorder-setup/README.md).
- **`PYTH_PRO_API_KEY`** must be set in the recorder environment. It is sent
  only in the `Authorization: Bearer` header, never in a URL; the recorder
  refuses a `PYTH_PRO_WS_URLS` that carries a token, and never logs the key
  or request headers.
- **`PYTH_PRO_CHANNEL`:** `real_time`, `fixed_rate@50ms`, `fixed_rate@200ms`
  (default) or `fixed_rate@1000ms`. A feed already archived on one channel
  is refused on another: two tick rates in one market directory would replay
  as one series.
- **`PYTH_PRO_WS_URLS`:** comma-separated stream endpoints (default the three
  `wss://pyth-lazer-{0,1,2}.dourolabs.app/v1/stream`).
- **`PYTH_PRO_REST_URL`:** default `https://pyth.dourolabs.app/v1`, for the
  catalogue and history.
- **Recorded instruments:** the file `MARKET_DATA_RECORDED_INSTRUMENTS`
  names lists feed ids and nothing else:

  ```json
  { "instruments": [{ "pyth_lazer_id": 346 }, { "pyth_lazer_id": 1 }] }
  ```

### Transport choice

Pyth Pro serves the same quotes over a websocket stream on three endpoints
and over REST, which answers one point in time per request. Measured on
9 December 2026 from one host in Europe, for two minutes on
`fixed_rate@200ms` with BTC and gold on one subscription, and with the host
clock corrected by its measured NTP offset:

| Option | Delay from tick time to receipt | Notes |
| --- | --- | --- |
| Stream, `pyth-lazer-0` | Median about 140 ms | First for 39 of 609 ticks |
| Stream, `pyth-lazer-1` | Median about 120 ms | First for 232 of 609 ticks |
| Stream, `pyth-lazer-2` | Median about 120 ms | First for 338 of 609 ticks |
| REST, the price at a time | Round trip median 322 ms, p90 361 ms | One request per feed per tick |

- **The recorder uses the stream on all three endpoints.** No endpoint was
  first for every tick; reading all three takes each tick from whichever
  delivers it first (the first led the second by a median of 0 ms, p99
  8 ms), and lets the recorder see any one of them stall.
- **REST is for history only.** At one request per point it would need five
  requests a second per feed on this channel, each slower than the stream.
- **JSON, parsed.** The stream's other delivery formats carry signed
  payloads for on-chain verification (`formats`), which a recorder does not
  need; the recorder asks for none.
- **Channel:** `fixed_rate@200ms` by default, which every recorded feed
  supports; a feed's `min_channel` sets the fastest it can be recorded on.

### Output

```text
MARKET_DATA_ROOT/
  pyth/
    events/
      <pyth_lazer_id>/
        YYYY/MM/DD/<segment_start_ns>_<segment_end_ns>.avro
```

- **The live bus source is `PYTH`,** and the symbol is the instrument's
  symbol (`METAL.XAUUSD`).

### Event schema

`crates/market_data/schemas/pyth_market_event.avsc`, one row per feed per
channel tick:

| Field | Type | Meaning |
| --- | --- | --- |
| `eventType` | enum | Always `Quote`. |
| `sequenceNumber` | long | Live envelope's publisher sequence; a writer-local counter in backfill. Breaks ties in `tsUpdateNs`. |
| `tsUpdateNs` | long | Channel tick time, Unix ns. The replay clock. |
| `tsFeedNs` | long or null | When the price was generated, Unix ns. The venue time. |
| `tsLocalRecvNs` | long or null | Recorder socket receive time; null in backfill. |
| `priceFeedId` | int | `pyth_lazer_id`. |
| `symbol` | string | Pyth symbol, such as `Metal.XAU/USD`. |
| `channel` | string | Channel, such as `fixed_rate@200ms`. |
| `exponent` | int | Decimal exponent of every price in the row. |
| `price` | long or null | Median publisher price (mantissa). Archived only. |
| `bestBidPrice` | long or null | Best publisher bid (mantissa). Experimental. |
| `bestAskPrice` | long or null | Best publisher ask (mantissa). Experimental. |
| `confidence` | long or null | Confidence interval (mantissa). Experimental; archived only. |
| `publisherCount` | int or null | Publishers in the aggregate. |
| `marketSession` | string or null | Session at the tick (`regular`, `closed`, ...). |
| `updateMarketSession` | string or null | Session the price was generated in. |

### Backfill

`pyth_backfill` in `monte-market-data-backfill` backfills a timestamp range:

- **Range:** `WRITE_START_NS` and `WRITE_END_NS`.
- **Feeds:** the ids of the recorded instruments file. None needs a
  recorded segment, but where one has segments, in the root the run writes
  to or in `PYTH_PRO_ARCHIVE_ROOT` (the archive a staged run will be
  promoted into, which `backfill.py` sets), `PYTH_PRO_CHANNEL` must be their
  channel, and no other feed there may hold the feed's instrument ID.
- **Source:** `GET {PYTH_PRO_REST_URL}/{channel}/price/range`, in one-minute
  windows, following the `after` cursor, with `split_adjusted=false`. It
  retries rate limits and server errors with backoff, waiting out a
  `Retry-After` (seconds or a date) of up to ten minutes in full, and fails
  at once, naming the feed, on 401, 403 or 404, or on a longer one.
- **Output:** the same segments as live recording.

Running it through `backfill.py`, and the stage, verify, promote flow, are in
[Data Backfill](../../operations/data-backfill/README.md).
