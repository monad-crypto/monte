# LiveViewer

- **It shows live ladders and every strategy's status from NATS,** keeping
  the same Feed state a strategy would. Its only writes are the strategy
  controls (mode, drawdown limits, high-water mark reset), sent over NATS to
  the running bots.
- **It binds to `127.0.0.1:8787` by default; do not expose that port.** Reach
  it through an SSH tunnel, or put an authenticating proxy in front.
- **Run a local viewer against production NATS with `--read-only`,**
  otherwise its controls reach the live bots.
- **A ladder shows a book only once it is open and a new snapshot arrives.**
  The viewer subscribes only to instruments with open ladders.
- **It keeps only what it saw live,** the last 2000 log lines per strategy.
  The bot's strategy log file is the complete record of a run.
- **A strategy that stops publishing stays listed,** as Stale, then Offline.

The live stream itself (transport, subjects, envelope):
[Live Deployment Design](../architecture/live-deployment-design.md#envelope).

## Contents

- [How It Works](#how-it-works)
- [Run Locally](#run-locally)
- [Develop the UI Against Live Data](#develop-the-ui-against-live-data)
- [Run On A Host](#run-on-a-host)
- [Market Ladders](#market-ladders)
- [Strategy Table](#strategy-table)
- [Options](#options)
- [Private Vercel Frontend](#private-vercel-frontend)
- [MDS design implementation](#mds-design-implementation)

## How It Works

- The backend subscribes to Core NATS market-data subjects and serves a
  browser UI that starts with zero ladders; users add ladders from the browser.
- It canonicalizes each envelope's `exchange + instrument` into an instrument
  ID such as `KURU.MONUSDC`, then uses `MarketDataEngine::ensure_feed` and
  `MarketDataEngine::on_packet` to keep the same Feed state a strategy would.
- It subscribes only to instruments with open ladders, combining requests
  from all connected browser tabs. With no open ladders it requests no book
  data.
- When the last tab closes a ladder, the subscription is removed 10 seconds
  later. A page reopens its event stream to change ladders, and this grace
  keeps its existing ladders live across that gap instead of resetting them.
- A newly opened ladder, or a NATS reconnect, waits for a new book snapshot
  before its book is valid.
- The instrument picker lists the instruments live on the market-data
  subjects, and those strategy status reports. To find them, a separate
  discovery connection reads every message on the configured `--subject`s
  for 5 seconds each minute and notes the instrument each envelope names; an
  instrument drops off the list 15 minutes after it was last seen. Each pass
  brings the whole live stream across the link for those 5 seconds; narrow
  `--subject` to bound it. A new page gets the list in its first snapshot,
  and an open page an `instruments` event when it changes.
- Strategy status and log subscriptions are separate from book subscriptions.

### The `/events` stream

- Each `/events` connection supplies a comma-separated `instruments` query
  parameter. A connection without it requests no books. Names are
  case-insensitive; a malformed name is ignored rather than failing the
  connection. Both viewer web apps send this parameter when the ladder
  selection changes.
- `--subject` and `LIVE_VIEWER_SUBJECTS` limit which subjects ladders can
  request. The default `md.*.*.*` allows all instruments but subscribes to
  none of them. The status line names any ladder the `--subject` list
  excludes.
- `/events` sends at most 5 snapshots a second, each carrying every open book
  and every strategy.
- It is one compressed stream flushed after each event: zstd with an 8 MB
  window when the browser accepts it (Chrome does, including over plain
  `http://localhost`), gzip otherwise. Consecutive snapshots are nearly
  identical, so they cost a small fraction of their size, and a slow SSH
  tunnel does not queue seconds of stale ones.
- Gzip looks back only 32 KB, so it stops finding the previous snapshot once
  one grows past that: with 22 busy books (about 70 KB a snapshot) zstd sent
  13 KB/s where gzip sent 67 KB/s.

## Run Locally

```sh
cargo run -p algo-mm-live-viewer --bin live_viewer -- \
  --nats-url nats://127.0.0.1:4222 \
  --subject 'md.*.*.*' \
  --bind 127.0.0.1:8787
```

Then open `http://127.0.0.1:8787/`.

## Develop the UI Against Live Data

The page is compiled into the binary, so a UI change normally needs a rebuild
and restart, which loses the books and strategy log lines the viewer has
collected. Instead, forward the production NATS port and run your checkout
with `--ui-from-source`:

```sh
ssh -N -L 4222:127.0.0.1:4222 prod

cargo run -p algo-mm-live-viewer --bin live_viewer -- \
  --nats-url nats://127.0.0.1:4222 --ui-from-source --read-only
```

- `--ui-from-source` reads the page's files (`crates/live_viewer/src/ui/` and
  `apps/live-viewer/market-filters.*`) from the source tree the binary was
  built from on every page load, so a CSS, JavaScript, or HTML edit shows on
  the next browser refresh. Backend changes still need a rebuild.
- Keep `--read-only` whenever the viewer reads a production NATS. Strategy
  controls are sent over NATS to the running bots; `--read-only` refuses them.
  Other NATS clients can still request data through the same tunnel.

## Run On A Host

- Managed host: set `viewer_service.enabled` in the deployment config and
  install the generated `algo-mm-live-viewer.service`. See
  [Deployment](../operations/deployment.md#liveviewer).
- Manual run on the same host as NATS and the recorders:

  ```sh
  cargo run -p algo-mm-live-viewer --bin live_viewer -- \
    --nats-url nats://127.0.0.1:4222 \
    --subject 'md.*.*.*' \
    --bind 0.0.0.0:8787
  ```

  Put an authenticating reverse proxy in front of the HTTP port before
  exposing it outside the host.
- Backend changes, such as new strategy status fields or the `instruments`
  `/events` parameter, need the bots and viewer backend rebuilt and
  restarted, then open tabs refreshed. A browser refresh alone is not enough.

## Market Ladders

- **Levels**: a global control for the maximum visible price levels per side
  across all ladders; also settable by URL, for example `?levels=20`. The
  frontend cannot show more levels than the backend sends (`--book-depth`).
- Open ladders are kept in the `markets` URL parameter, so
  `?levels=20&markets=KURU.MONUSDC,BINANCE.BTCUSDT` restores those books
  after a refresh.
- The market picker has searchable multi-select **Exchange** and **Product
  family** menus:
  - Exchanges are sorted alphabetically.
  - Families: BTC (including CBBTC), ETH (including WETH), MON, SOL, HYPE,
    GOLD (including XAU/XAUT), and **Other** for the rest.
  - An empty selection means all values for that menu, but with both menus
    empty no market buttons are shown; select an exchange or family to show
    matching buttons.
  - Counts reflect the other menu's selections. Filters affect only the
    picker; open ladders stay open.
  - Each menu has Select All, Deselect All, Only, and a clear button; Reset
    clears both.
  - Selections are saved as repeated `exchange` and `family` URL parameters,
    for example `?exchange=HELLOTRADE&family=BTC&family=Other`. An empty
    parameter and an absent one both mean all values.

## Strategy Table

The strategy table sits above the market ladders, with the selected log
beside the ladders.

- Click **Strategies** to collapse or expand it. It starts expanded;
  `?strategies=collapsed` keeps it collapsed.
- One row per strategy that has published `strategy_status`: telemetry
  freshness, PnL, position per instrument, fair value, open orders, submits,
  cancels, markouts, a mode control, and a **Risk** toggle.
- A strategy publishing fresh telemetry shows as Online; one that stops stays
  listed as Stale, then Offline.

### Δ Mid bps

The strategy table's **Δ Mid bps** column shows a browser-local EMA of
`(actor fair value - instrument midpoint) / instrument midpoint * 10,000`,
with a 10-second half-life. Positive values mean above midpoint. It updates
on received snapshots using elapsed time, and starts at the first valid
sample. Equal displayed results for actors on the same instrument share a
line; hover to see the instrument and actor names.

The browser needs the instrument's ladder open to receive its book. A dash
means no valid midpoint or current actor data is available. Invalid data,
stale strategy telemetry, and strategy restarts reset the affected EMA;
refreshing the page resets all EMAs.

### Sorting

- Click a column header to sort by it; click again to reverse.
- Rows with no value in that column, such as an invalid fair value, sort last
  either way.
- Positions compare instrument by instrument in the column's order, since
  they are in different units.
- The sort is kept in the `sort` URL parameter, for example `?sort=-pnl` for
  PnL descending. The actor table under **Risk** sorts the same way, but its
  order is not kept in the URL.

### Markouts

**MO 1s** through **MO 16s** are the strategy's markouts at 1, 2, 4, 8, and
16 seconds since the bot started: each fill marked to its instrument's
`pnl_mark_signal` that long after the bot applied it, as
`signed quantity × (mark − fill price)`, summed in the quote currency. Fees are
not included. A fill counts toward a horizon only once that much time has
passed, so a fill 3 seconds old is in **MO 1s** and **MO 2s** but not yet in
**MO 4s**. A timer clock scores them every 100 ms, which the live loop fires on
the wall clock and only when no packet is waiting, so a packet never pays for
scoring and a quiet feed does not hold it up. A fill is marked to the value in
effect at the first tick at or after its horizon, so a mark is at most one tick
late. While the mark is invalid the fill waits, but only for a quarter of its
horizon; past that the fill goes uncounted at that horizon rather than being
marked at whatever the price is when the mark comes back, which would put the
whole outage's drift in a column that is meant to show a second or two of it.
A column is therefore short of fills after an outage rather than wrong about
them, and since a longer horizon waits longer, a fill can reach **MO 16s**
without reaching **MO 1s**. Fills queue per instrument, so an instrument whose
mark is invalid only ever costs its own fills; the others go on marking. The
bot rounds each total to two decimals before publishing it.

### Risk and balances

**Risk** shows drawdown limits, high-water mark reset, per-actor fair values,
the strategy wallet (with a Monadscan link), and its funding balances. These
are account balances, not funds allocated only to this strategy.

| Venue | Balance shown |
| --- | --- |
| Kuru | Available deposits. No total deposit value for Kuru V1 available balances. |
| KURU2 | Deposits including funds reserved for orders. |
| Crystal | Deposits or wallet balances, as the strategy config selects. No total deposit value for wallet balances. |
| Perpl | Deposited collateral, including margin held in open positions, and the signed base-asset position. |
| HelloTrade | Deposited collateral, excluding unrealized PnL, and the signed base-asset position. |

- **Deposit value** (spot): base deposits times the instrument's current
  `pnl_mark_signal`, plus quote deposits. The label names the quote currency;
  it does not assume USD. The bot calculates it for each status message.
- For perpetual venues the metric is collateral only; it does not add
  position notional or unrealized PnL.
- The value is unavailable when the mark or feed is invalid, or the balance
  read is stale or failed.
- **MON balance (gas)**: the native MON held directly by the strategy wallet,
  read with `eth_getBalance` alongside the funding balances, so you can see
  when it needs topping up for gas. It is not part of the deposit value.
  HelloTrade sends no transactions and does not show it.
- The bot reads balances in a separate thread, pausing 30 seconds between
  reads. The view shows the last update time; failed reads and samples older
  than 90 seconds show as unavailable.
- Bots without a signing key cannot report a wallet.

### Strategy log

- Each row's **Log** button switches the log viewer to that strategy;
  pressing it again on the strategy already showing collapses it. The
  selected log is kept in the `log` URL parameter.
- The bot publishes `strategy_log` batches on `strategy.<id>.log`, rendered
  as:

  ```text
  ACK SUB Bid 10000 MON @ 0.034095 USDC
  ACK CXL Ask 7500 MON @ 0.034155 USDC
  FILL Ask 2500 MON @ 0.034155 USDC
  REJ SUB Bid 10000 MON @ 0.034095 USDC: transaction reverted: PostOnlyError()
  ERROR fatal venue_error: ...
  ```

- Submit, cancel, and modify acks take the ladder's side colours (bid blue,
  ask red); anything at error level is orange. The text names the action
  either way, so colour is only a scanning aid.
- Kuru rejects carry the decoded revert: the venue traces reverted
  transactions with `debug_traceTransaction` and names the
  OrderBook/MarginAccount custom error, `Error(string)` message, panic code,
  or tracer error such as `out of gas`. If the trace fails, the reason stays
  `transaction reverted`.
- The backend keeps the last 2000 lines per strategy and shows nothing
  published before the viewer started. The bot's own
  [strategy log file](../operations/live-strategies.md#strategy-log-file) is
  the complete record of a run.
- `GET /strategy-log?strategy_id=...` returns the stored lines; the
  `strategy_log` server-sent event streams new ones.
- The viewer notes skipped batch sequence numbers and bot restarts in the
  log.

## Options

| Flag | Environment variable | Meaning |
| --- | --- | --- |
| `--nats-url nats://HOST:PORT` | `NATS_URL` or `NATS_ADDR` | NATS server. Default `127.0.0.1:4222`. |
| `--subject SUBJECT` (repeatable) | `LIVE_VIEWER_SUBJECTS`, comma-separated | Core NATS subjects ladders may request. |
| `--clear-subjects` | | Remove the default `md.*.*.*` before adding explicit subjects. |
| `--book-depth N` | `LIVE_VIEWER_BOOK_DEPTH` | Levels sent to the browser. Default 50. |
| `--bind HOST:PORT` | `LIVE_VIEWER_BIND` | HTTP/SSE frontend address. Default `127.0.0.1:8787`. |
| `--strategy-subject SUBJECT`, `--clear-strategy-subjects` | `LIVE_VIEWER_STRATEGY_SUBJECTS`, comma-separated | Strategy subjects. Default `strategy.*.status,strategy.*.log`; keep the log subject if you override it. |
| `--allowed-origin ORIGIN` (repeatable) | `LIVE_VIEWER_ALLOWED_ORIGINS`, comma-separated | Browser origins allowed to call `/events`, `/state.json`, `/strategy-log`, and `/strategy-control` with credentials. |
| `--ui-from-source` | | Serve the page from the source tree; see [Develop the UI Against Live Data](#develop-the-ui-against-live-data). |
| `--read-only` | | Refuse strategy control requests. |

For example, `--clear-subjects --subject 'md.kuru.*.*'` allows only Kuru
ladders.

## Private Vercel Frontend

`apps/live-viewer/` is a static Vercel frontend with the market ladders only;
the strategy table is served only by the viewer server's own page. Keep the
Rust backend on Hetzner behind an authenticated Cloudflare Access/Tunnel
hostname rather than a public port:

```text
viewer.example.com -> Vercel static frontend
md-api.example.com -> Cloudflare Access/Tunnel -> Hetzner 127.0.0.1:8787
```

Vercel project:

```sh
MARKET_DATA_BACKEND_URL=https://md-api.example.com
MARKET_DATA_WITH_CREDENTIALS=true
```

Hetzner viewer service:

```sh
LIVE_VIEWER_ALLOWED_ORIGINS=https://viewer.example.com
```

Protect both hostnames with Cloudflare Access. CORS is only a browser
boundary; Access is what blocks direct unauthenticated requests to the
backend.

## MDS design implementation

The Rust viewer uses the
[MDS-2026 specification](https://github.com/monad-exp/design.md/blob/b65ce60a95624d148a5165803a107a44512d6fa2/design.md)
(review draft, 12 October 2026) as a canonical product surface with a native
HTML/CSS implementation.

- It does not use or claim conformance with the React package.
- The static frontend in `apps/live-viewer` is not part of this style; its
  shared filter component receives scoped styles only inside the Rust viewer.

Layout:

- The user monitors strategy status, then inspects ladders and logs, so the
  strategy table stays first. Its columns stay compact and scroll within the
  panel.
- Markets and the selected log sit side by side on wide screens and stack on
  narrow ones.
- Loading, empty, stale, offline, error, and selected states stay in the
  region they describe. Strategy controls keep their behavior, including the
  read-only restriction.

| Component | Implementation and source contract |
|---|---|
| Page and panels | MDS light/dark semantic colors, four-pixel spacing scale, square structural frames, neutral dividers. Existing dark default is retained. The theme choice is saved in this browser and applied before first paint. |
| Text and data | Inter for controls and labels; Roboto Mono for numbers and identifiers. Table headings use the canonical Inter 11/14 Regular role. Numeric data uses mono/small 12/16 Medium. No display heading is needed in this monitoring screen, so Britti Sans is not loaded. |
| Actions | Native Small Secondary button adapter: 32px height, 12px side padding, Roboto Mono Regular 12/16, 8% tracking, 4px radius. Layered wash and shadow values come from the source token stylesheet. No unverified React API is used. |
| Status | Native Small Status Badge adapter: 19px height, 9/11 Medium text, 1.5px tracking, 12px side insets, square full inside border and 4px corner brackets. Colors follow the [reconciled badge contract](https://github.com/monad-exp/design.md/blob/b65ce60a95624d148a5165803a107a44512d6fa2/docs/design-review/STATUS-BADGE-SPEC.md). |
| Fields and filters | Native inputs/selects/checkboxes retain browser keyboard behavior. Filters use sentence-case labels, neutral resting borders, purple open/focus borders, and a separate clear control. Selected filter values remain visible in their labels. |
| Theme control | Phosphor Regular sun/moon icons, 36px button, accessible label for the next theme. |

Product exceptions and remaining limits:

- Online telemetry stays blue in both themes, as requested. It uses MDS
  semantic info colors rather than the purple corners and dark white label of
  the canonical Info Status Badge. This exception is limited to Online
  telemetry.
- Bid/ask and log side colors keep their trading meanings. Nonzero unread
  error counts stay yellow; zero counts and the Errors heading use normal
  text.
- State reserves space for ReducePosition. PnL keeps cent rounding. Column
  order and browser-local error counting are unchanged.
- The single-screen header has no invented navigation or footer destinations.
  Native selects and checkboxes remain platform controls, not copies of the
  React components. Dense order-book rows are a domain-specific table.
- Touch controls use at least 44px targets. Their visual height also
  increases in this native adapter, to prevent overlapping hit areas in dense
  tables.
- Button press scale uses the guide's 0.97 value. The guide records a
  separate 0.98 library discrepancy; this viewer does not consume that
  library behavior.
- Browser inspection is not direct verification against Figma. Compare these
  adapters again if an approved native component contract changes.

Fonts:

- `src/ui/fonts.css` embeds Latin WOFF2 faces from `@fontsource/inter` 5.2.8
  and `@fontsource/roboto-mono` 5.2.7. The page makes no external font
  requests; other characters use the declared system fallbacks.
- Font and icon licenses are next to the stylesheet.

Reference preview (no NATS connection or strategy control endpoint; styles,
markup, and scripts come from the production source files):

```sh
node apps/live-viewer/tests/mds-preview.mjs
```

- `http://127.0.0.1:8799/reference?theme=light` or `?theme=dark`: component
  states. It reports the fonts the browser actually loaded; an unused weight
  can remain unloaded.
- `/viewer`: simulated strategies and books.
- `/frame?width=390&height=400&theme=dark`: a narrow, short viewport; width
  1200 and height 650 are also supported.

Validation: browser checks covered live ladders and logs, both themes, theme
persistence, Small badge geometry, font loading, keyboard focus, and a 390px
layout. Reduced motion and forced-color rules are included. Native
assistive-technology and touch-device checks remain manual checks for
release.
