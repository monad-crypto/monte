# Market Data Viewer

`market_data_viewer` is a lightweight realtime order-book viewer for the
recorders' live stream. It subscribes to Core NATS market-data subjects, applies
normalized envelopes through `MarketDataEngine`, and serves a browser UI with
zero ladders at startup. Users add ladders from the browser. The instrument picker uses the local
instrument metadata catalog and instruments reported by strategy status. It does
not subscribe to book data to find instruments.

## Run Locally

```sh
cargo run -p algo-mm-market-data-viewer --bin market_data_viewer -- \
  --nats-url nats://127.0.0.1:4222 \
  --subject 'md.*.*.*' \
  --bind 127.0.0.1:8787
```

Then open `http://127.0.0.1:8787/`.

The browser UI has a global `Levels` control for the maximum number of visible
price levels per side across all ladders. It can also be initialized with a URL
parameter, for example `http://127.0.0.1:8787/?levels=20`. Added ladders are
also kept in the URL as a comma-separated `markets` parameter, so a URL like
`http://127.0.0.1:8787/?levels=20&markets=KURU.MONUSDC,BINANCE.BTCUSDT` restores
the requested books after a refresh. The frontend cannot show more levels than
the backend sends.

The market picker has searchable multi-select **Exchange** and **Product family**
menus. Exchanges are sorted alphabetically. An empty selection means all values
for that menu; with both menus empty, no market buttons are shown. Select an
exchange or a product family to show matching buttons.
Families are BTC (including CBBTC), ETH (including WETH), MON, SOL, HYPE, GOLD
(including XAU/XAUT), and **Other** for remaining products. Counts reflect the
other menu's selections. Filters affect the picker; already open ladders stay open.

Each menu supports Select All, Deselect All, Only, and a clear button. Reset clears
both picker filters. Selections are saved as repeated `exchange` and `family` URL
parameters, for example `?exchange=HELLOTRADE&family=BTC&family=Other`. An empty
selection is represented by an empty parameter; absent parameters also start empty. Both forms mean all values for that filter.

## Develop the UI Against Live Data

The page is compiled into the binary, so a UI change normally needs a rebuild
and a restart, and a restart loses the books and strategy log lines the viewer
has collected. To work on it locally, forward the production NATS port and run
your checkout with `--ui-from-source`:

```sh
ssh -N -L 4222:127.0.0.1:4222 prod

cargo run -p algo-mm-market-data-viewer --bin market_data_viewer -- \
  --nats-url nats://127.0.0.1:4222 --ui-from-source --read-only
```

`--ui-from-source` reads the page's files (`crates/market_data_viewer/src/ui/`
and `apps/market-data-viewer/market-filters.*`) from the source tree the binary
was built from on every page load, so a CSS, JavaScript, or HTML edit shows on
the next browser refresh. Backend changes still need a rebuild.

Keep `--read-only` whenever the viewer reads a production NATS. Strategy
controls in the strategy table are sent over NATS to the running bots; with
`--read-only` the viewer refuses them instead.

The viewer subscribes only to instruments with open ladders. It combines requests
from all connected browser tabs. When the last tab closes a ladder, the viewer
removes that NATS subscription 10 seconds later. A page reopens its event
stream to change ladders, and the grace keeps the ladders it already shows live
across that gap instead of resetting them. With no open ladders, it requests no
book data.

`--subject` and `MARKET_DATA_VIEWER_SUBJECTS` limit which subjects ladders can
request. The default `md.*.*.*` allows all instruments but does not subscribe to
them. Use `--clear-subjects --subject 'md.kuru.*.*'` to allow only Kuru ladders.
Strategy status and log subscriptions remain separate.

Each `/events` connection supplies a comma-separated `instruments` query
parameter. A connection without this parameter requests no books. Names are
case-insensitive; a malformed name is ignored rather than failing the
connection. The status line names any ladder the `--subject` list excludes. Both viewer
web apps send this parameter when the ladder selection changes. Restart the
viewer server and refresh open browser tabs after this update. A newly opened
ladder, or a NATS reconnect, waits for a new book snapshot before its book is
valid. Other NATS clients can still request data through the same tunnel.

`/events` sends at most 5 snapshots a second, and each carries every open book
and every strategy. The stream is one compressed stream flushed after each
event, so consecutive snapshots, which are nearly identical, cost a small
fraction of their size, and a slow SSH tunnel does not queue seconds of stale
ones. It is zstd with an 8 MB window when the browser accepts it, as Chrome does,
including over plain `http://localhost`, and gzip otherwise.
Gzip only looks back 32 KB, so it stops finding the previous snapshot once one
grows past that: with 22 busy books (about 70 KB a snapshot) zstd sent 13 KB/s
where gzip sent 67 KB/s.

## Strategy Table

The page shows the strategy table above the market ladders, with the selected
log beside the ladders. Click **Strategies** to collapse or expand the table.
The table starts expanded; `?strategies=collapsed` preserves a collapsed view.
It shows one row per strategy that has published `strategy_status`: telemetry freshness, PnL,
position per instrument, fair value, open orders, submits, cancels, a mode control, and a
**Risk** toggle for drawdown limits, high-water mark reset, and per-actor fair
values. A strategy publishing fresh telemetry shows as Online; one that stops publishing
stays listed as Stale, then Offline.

**Risk** also shows the strategy wallet, with a Monadscan link, and its funding
balances. Kuru shows available deposits; KURU2 includes reserved deposits.
Crystal shows deposits or wallet balances, as selected by the strategy config.
Perpl and HelloTrade show deposited collateral and the signed base-asset position.
Perpl collateral includes margin held in open positions. HelloTrade collateral
excludes unrealized PnL. These are account balances, not funds allocated only to
this strategy.

For spot deposits, **Deposit value** is base deposits multiplied by the
instrument's current `pnl_mark_signal`, plus quote deposits. The label names
the quote currency; it does not assume USD. KURU2 deposits include funds
reserved for orders. The bot calculates the value for each status message.
An invalid mark or feed, or stale or failed balance reads, makes the value
unavailable. For perpetual venues, this metric is collateral only; it does
not add position notional or unrealized PnL. Kuru V1 available balances and
Crystal wallet balances do not show a total deposit value.

The bot reads balances in a separate thread, with a 30-second pause between
reads. The view shows the last update time. Failed reads and samples older than
90 seconds show as unavailable. Bots without a signing key cannot report a
wallet. Existing bots and viewer backends must be rebuilt and restarted to send
and receive the new wallet fields; a browser refresh alone is not sufficient.

Click a column header to sort the grid by it, and click it again to reverse
the order. Rows with no value in that column, such as an invalid fair value,
sort last either way. Positions compare instrument by instrument in the order
the column lists them, since they are in different units. The sort is kept in
the `sort` URL parameter, for example `?sort=-pnl` for PnL descending. The actor
table under **Risk** sorts the same way, but its order is not kept in the URL.

Each row's **Log** button switches the log viewer below the grid to that
strategy; pressing it again on the strategy already showing collapses the
viewer. Submit, cancel, and modify acks take the ladder's side colours, bid
blue and ask red, and anything at error level is orange. The line text names
the action either way, so colour is only a scanning aid. The bot publishes `strategy_log` batches on `strategy.<id>.log`, and
the viewer renders them as:

```text
ACK SUB Bid 10000 MON @ 0.034095 USDC
ACK CXL Ask 7500 MON @ 0.034155 USDC
FILL Ask 2500 MON @ 0.034155 USDC
REJ SUB Bid 10000 MON @ 0.034095 USDC: transaction reverted: PostOnlyError()
ERROR fatal venue_error: ...
```

Kuru rejects carry the decoded revert: the venue traces reverted transactions
with `debug_traceTransaction` and names the OrderBook/MarginAccount custom
error, `Error(string)` message, panic code, or tracer error such as
`out of gas`. If the trace fails, the reason stays `transaction reverted`.

The backend keeps the last 2000 lines per strategy. Lines published before the
viewer started are not shown; the bot's own
[strategy log file](../operations/live-strategies.md#strategy-log-file) is the
complete record of a run. `GET /strategy-log?strategy_id=...` returns the
stored lines, and the `strategy_log` server-sent event streams new ones.
The viewer notes skipped batch sequence numbers and bot restarts in the log.
The selected log is kept in the `log` URL parameter.

Useful options:

- `--nats-url nats://HOST:PORT` sets the NATS server. The default is
  `127.0.0.1:4222`.
- `--subject SUBJECT` subscribes to a Core NATS subject. Pass it more than once
  for multiple subjects.
- `--clear-subjects` removes the default `md.*.*.*` subscription before adding
  explicit subjects.
- `--book-depth N` controls the levels sent to the browser. The default is 50.
- `--bind HOST:PORT` controls the HTTP/SSE frontend address. The default is
  `127.0.0.1:8787`.
- `--strategy-subject SUBJECT` and `--clear-strategy-subjects` do the same for
  the strategy subjects.
- `--allowed-origin ORIGIN` adds a browser origin; pass it more than once for
  several.
- `--ui-from-source` serves the page from the source tree instead of the
  copy built into the binary. See
  [Develop the UI Against Live Data](#develop-the-ui-against-live-data).
- `--read-only` refuses strategy control requests.

The same values can be configured with environment variables:

- `NATS_URL` or `NATS_ADDR`
- `MARKET_DATA_VIEWER_BIND`
- `MARKET_DATA_VIEWER_SUBJECTS`, comma-separated
- `MARKET_DATA_VIEWER_BOOK_DEPTH`
- `MARKET_DATA_VIEWER_STRATEGY_SUBJECTS`, comma-separated; defaults to
  `strategy.*.status,strategy.*.log`. Keep the log subject if you override it.
- `MARKET_DATA_VIEWER_ALLOWED_ORIGINS`, comma-separated browser origins allowed
  to call `/events`, `/state.json`, `/strategy-log`, and `/strategy-control`
  with credentials.

## Private Vercel Frontend

The repo also includes a static Vercel frontend under `apps/market-data-viewer/`.
It has the market ladders only; the strategy table is served only by the
viewer server's own page.
Keep the Rust backend on Hetzner and expose it through an authenticated
Cloudflare Access/Tunnel hostname rather than a public port:

```text
viewer.example.com -> Vercel static frontend
md-api.example.com -> Cloudflare Access/Tunnel -> Hetzner 127.0.0.1:8787
```

Configure the Vercel project with:

```sh
MARKET_DATA_BACKEND_URL=https://md-api.example.com
MARKET_DATA_WITH_CREDENTIALS=true
```

Configure the Hetzner viewer service with the frontend origin:

```sh
MARKET_DATA_VIEWER_ALLOWED_ORIGINS=https://viewer.example.com
```

Both `viewer.example.com` and `md-api.example.com` should be protected by
Cloudflare Access. CORS is only a browser boundary; Access is what prevents
direct unauthenticated requests to the backend.

## Recorder Live Stream

Recorders publish the live stream to NATS only when a NATS address is set,
`MARKET_DATA_NATS_URL` first, then `NATS_URL` or `NATS_ADDR`:

```sh
MARKET_DATA_NATS_URL=nats://127.0.0.1:4222
```

Recorders enqueue archive rows before live publication.
Background Avro writes can still be pending when a live message is published.
Rotation and clean shutdown wait for queued archive work.
NATS publication uses a separate bounded, best-effort NATS queue.
An unavailable or slow NATS server does not stop recording.

## Hetzner Shape

On the first Hetzner deployment, run this on the same host as NATS and the
recorders:

```sh
cargo run -p algo-mm-market-data-viewer --bin market_data_viewer -- \
  --nats-url nats://127.0.0.1:4222 \
  --subject 'md.*.*.*' \
  --bind 0.0.0.0:8787
```

Put a reverse proxy with authentication in front of the HTTP port before
exposing it outside the host.

For a managed host, set `viewer_service.enabled` in the deployment config
instead and install the generated `algo-mm-market-data-viewer.service`. See
[Deployment](../operations/deployment.md#market-data-viewer).

## Envelope Contract

The viewer accepts the implemented normalized live envelope:

```json
{
  "schema_version": 1,
  "feed_id": "KURU.MONUSDC.default",
  "exchange": "KURU",
  "instrument": "MONUSDC",
  "channel": "default",
  "publisher_sequence": 42,
  "publisher_session_id": "session-id",
  "packet_type": "Data",
  "event_ts_ns": 1780000000000000000,
  "received_ts_ns": 1780000000000000100,
  "updates": [
    {
      "type": "BookSnapshot",
      "bids": [{ "price": 1.01, "quantity": 10.0 }],
      "asks": [{ "price": 1.02, "quantity": 11.0 }]
    }
  ]
}
```

Update types are `MarketDataUpdate` (a whole normalized update, which every
on-chain venue and HelloTrade send), `BookSnapshot`, `BookDelta`, `Trade`, and
`Status`. The consumer also accepts the typed Kuru, KURU2, Perpl, and Drake
updates and `OrderBookDelta`s that recorders sent before.
See [live_consume.rs](../../crates/market_data/src/live_consume.rs) for all variants.
`Status` updates do not change the engine book.
The parser accepts snake-case spellings such as `book_delta`.

The backend canonicalizes `exchange + instrument` into strategy-style
instrument ids like `KURU.MONUSDC`, then uses `MarketDataEngine::ensure_feed`
and `MarketDataEngine::on_packet` to maintain the same feed state a strategy
would consume.

## MDS design implementation

The Rust viewer uses the [MDS-2026 specification](https://github.com/monad-exp/design.md/blob/b65ce60a95624d148a5165803a107a44512d6fa2/design.md)
(review draft, 12 October 2026). This is a canonical product surface with a
native HTML/CSS implementation. It does not use or claim conformance with the
React package. The separate static frontend in `apps/market-data-viewer` is not
part of this style update; its shared filter component receives scoped styles
only inside the Rust viewer.

The user monitors strategy status, then inspects market ladders and logs. The
strategy table stays first. Its columns stay compact and scroll within the
panel. Markets and the selected log sit beside each other on wide screens and
stack on narrow screens. Loading, empty, stale, offline, error, and selected
states remain in the region they describe. Strategy controls keep their existing
behavior, including the read-only restriction.

| Component | Implementation and source contract |
|---|---|
| Page and panels | MDS light/dark semantic colors, four-pixel spacing scale, square structural frames, neutral dividers. Existing dark default is retained. The theme choice is saved in this browser and applied before first paint. |
| Text and data | Inter for controls and labels; Roboto Mono for numbers and identifiers. Table headings use the canonical Inter 11/14 Regular role. Numeric data uses mono/small 12/16 Medium. No display heading is needed in this monitoring screen, so Britti Sans is not loaded. |
| Actions | Native Small Secondary button adapter: 32px height, 12px side padding, Roboto Mono Regular 12/16, 8% tracking, 4px radius. Layered wash and shadow values come from the source token stylesheet. No unverified React API is used. |
| Status | Native Small Status Badge adapter: 19px height, 9/11 Medium text, 1.5px tracking, 12px side insets, square full inside border and 4px corner brackets. Colors follow the [reconciled badge contract](https://github.com/monad-exp/design.md/blob/b65ce60a95624d148a5165803a107a44512d6fa2/docs/design-review/STATUS-BADGE-SPEC.md). |
| Fields and filters | Native inputs/selects/checkboxes retain browser keyboard behavior. Filters use sentence-case labels, neutral resting borders, purple open/focus borders, and a separate clear control. Selected filter values remain visible in their labels. |
| Theme control | Phosphor Regular sun/moon icons, 36px button, accessible label for the next theme. |

Product exceptions and remaining limits:

- Online telemetry stays blue in both themes, as requested. It uses MDS semantic
  info colors, rather than the purple corners and dark white label of the
  canonical Info Status Badge. This exception is limited to Online telemetry.
- Bid/ask and log side colors keep their trading meanings. Nonzero unread error
  counts remain yellow. Zero counts and the Errors heading use normal text.
- State reserves space for ReducePosition. PnL keeps cent rounding. Existing
  column order and browser-local error counting remain unchanged.
- The single-screen header has no invented navigation or footer destinations.
  Native selects and checkboxes remain platform controls; they are not copies
  of the React components. Dense order-book rows are a domain-specific table.
- Touch controls use at least 44px targets. Their visual height also increases
  in this native adapter, to prevent overlapping hit areas in dense tables.
- Button press scale uses the guide's 0.97 value. The guide records a separate
  0.98 library discrepancy; this viewer does not consume that library behavior.
- Browser inspection is not direct verification against Figma. These adapters
  should be compared again if an approved native component contract changes.

`src/ui/fonts.css` embeds Latin WOFF2 faces from `@fontsource/inter` 5.2.8 and
`@fontsource/roboto-mono` 5.2.7. The page makes no external font requests. Other
characters use the declared system fallbacks. Font and icon licenses are next
to the stylesheet. The reference below reports the fonts actually loaded by
the browser; an unused weight can remain unloaded.

Run the isolated component and simulated-data reference with:

```sh
node apps/market-data-viewer/tests/mds-preview.mjs
```

Open `http://127.0.0.1:8799/reference?theme=light` or `?theme=dark` for component
states. `/viewer` shows simulated strategies and books. `/frame?width=390&height=400&theme=dark`
checks a narrow, short viewport; width 1200 and height 650 are also supported.
The reference has no NATS connection or strategy control endpoint. Its styles,
markup, and application scripts come from the production source files.

Validation for this update: 38 viewer Rust tests and five client tests passed.
Browser checks covered live ladders and logs, both themes, theme persistence,
Small badge geometry, font loading, keyboard focus, and a 390px layout. Reduced
motion and forced-color rules are included; native assistive-technology and
touch-device checks remain manual checks for release.
