# LiveViewer

How to run and use LiveViewer (`live_viewer`), the realtime order-book and
strategy viewer for the live stream. For the live stream itself (transport,
subjects, envelope), see
[Live deployment design](../architecture/live-deployment-design.md#envelope).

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
- It maps each envelope's `exchange + instrument` to an instrument ID such as
  `KURU.MONUSDC` and feeds it through `MarketDataEngine`, so it keeps the same
  Feed state a strategy would.
- It subscribes only to instruments with open ladders across all connected
  tabs. When the last tab closes a ladder, the subscription is removed 10
  seconds later, so a page reopening its event stream keeps its ladders live.
- A newly opened ladder, or a NATS reconnect, waits for a new book snapshot
  before its book is valid.
- The instrument picker uses the local instrument metadata catalog and the
  instruments reported by strategy status, not book subscriptions.

### The `/events` stream

- Each `/events` connection supplies a comma-separated, case-insensitive
  `instruments` query parameter; without it the connection gets no books.
  Malformed names are ignored.
- `--subject` and `LIVE_VIEWER_SUBJECTS` limit which subjects ladders can
  request. The default `md.*.*.*` allows all instruments but subscribes to
  none of them. The status line names any ladder the `--subject` list
  excludes.
- `/events` sends at most 5 snapshots a second, each carrying every open book
  and every strategy, as one compressed stream flushed after each event:
  zstd with an 8 MB window when the browser accepts it, gzip otherwise.
  Consecutive snapshots are nearly identical, so zstd's long window keeps a
  slow SSH tunnel from queueing stale ones; gzip's 32 KB window stops helping
  once a snapshot outgrows it.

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
and restart. Instead, forward the production NATS port and run your checkout
with `--ui-from-source`:

```sh
ssh -N -L 4222:127.0.0.1:4222 prod

cargo run -p algo-mm-live-viewer --bin live_viewer -- \
  --nats-url nats://127.0.0.1:4222 --ui-from-source --read-only
```

- `--ui-from-source` reads the page's files (`crates/live_viewer/src/ui/` and
  `apps/live-viewer/market-filters.*`) from the source tree the binary was
  built from on every page load; a refresh shows UI edits. Backend changes
  still need a rebuild.
- Keep `--read-only` whenever the viewer reads a production NATS: strategy
  controls go over NATS to the running bots, and `--read-only` refuses them.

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
- Backend changes, such as new strategy status fields, need the bots and
  viewer backend rebuilt and restarted, then open tabs refreshed.

## Market Ladders

- **Levels**: a global control for the maximum visible price levels per side
  across all ladders; also settable by URL, for example `?levels=20`. The
  frontend cannot show more levels than the backend sends (`--book-depth`).
- Open ladders are kept in the `markets` URL parameter, so
  `?levels=20&markets=KURU.MONUSDC,BINANCE.BTCUSDT` restores those books
  after a refresh.
- The market picker has searchable multi-select **Exchange** and **Product
  family** menus:
  - Families: BTC (including CBBTC), ETH (including WETH), MON, SOL, HYPE,
    GOLD (including XAU/XAUT), and **Other** for the rest.
  - An empty menu means all values, but with both empty no market buttons
    are shown. Filters affect only the picker; open ladders stay open.
  - Selections are saved as repeated `exchange` and `family` URL parameters,
    for example `?exchange=HELLOTRADE&family=BTC&family=Other`.

## Strategy Table

- Click **Strategies** to collapse or expand the table;
  `?strategies=collapsed` keeps it collapsed.
- One row per strategy that has published `strategy_status`: telemetry
  freshness, PnL, position per instrument, fair value, open orders, submits,
  cancels, a mode control, and a **Risk** toggle.
- A strategy publishing fresh telemetry shows as Online; one that stops stays
  listed as Stale, then Offline.

### Sorting

- Click a column header to sort by it; click again to reverse. Rows with no
  value, such as an invalid fair value, sort last.
- The sort is kept in the `sort` URL parameter, for example `?sort=-pnl` for
  PnL descending.

### Risk and balances

**Risk** shows drawdown limits, high-water mark reset, per-actor fair values,
the strategy wallet, and its account balances (not funds allocated only to
this strategy).

| Venue | Balance shown |
| --- | --- |
| Kuru | Available deposits. No total deposit value for Kuru V1 available balances. |
| KURU2 | Deposits including funds reserved for orders. |
| Crystal | Deposits or wallet balances, as the strategy config selects. No total deposit value for wallet balances. |
| Perpl | Deposited collateral, including margin held in open positions, and the signed base-asset position. |
| HelloTrade | Deposited collateral, excluding unrealized PnL, and the signed base-asset position. |

- **Deposit value** (spot): base deposits times the instrument's current
  `pnl_mark_signal`, plus quote deposits, in the quote currency.
- For perpetual venues it is collateral only, without position notional or
  unrealized PnL.
- It is unavailable when the mark or feed is invalid, or the balance read
  (every 30 seconds) failed or is older than 90 seconds.
- Bots without a signing key cannot report a wallet.

### Strategy log

- Each row's **Log** button switches the log viewer to that strategy, or
  collapses it if already showing. The selected log is kept in the `log` URL
  parameter.
- The bot publishes `strategy_log` batches on `strategy.<id>.log`, rendered
  as:

  ```text
  ACK SUB Bid 10000 MON @ 0.034095 USDC
  FILL Ask 2500 MON @ 0.034155 USDC
  REJ SUB Bid 10000 MON @ 0.034095 USDC: transaction reverted: PostOnlyError()
  ERROR fatal venue_error: ...
  ```

- Kuru rejects carry the revert decoded via `debug_traceTransaction` (custom
  error, `Error(string)`, panic code, or tracer error such as `out of gas`);
  if the trace fails, the reason stays `transaction reverted`.
- The backend keeps the last 2000 lines per strategy since the viewer
  started; the bot's
  [strategy log file](../operations/live-strategies.md#strategy-log-file) is
  the complete record. It notes skipped batch sequence numbers and bot
  restarts.
- `GET /strategy-log?strategy_id=...` returns the stored lines; the
  `strategy_log` server-sent event streams new ones.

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

`apps/live-viewer/` is a static Vercel frontend with the market ladders only
(no strategy table). Keep the Rust backend behind an authenticated Cloudflare
Access/Tunnel hostname rather than a public port:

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

Protect both hostnames with Cloudflare Access; CORS does not block direct
unauthenticated requests.

## MDS design implementation

The Rust viewer uses the
[MDS-2026 specification](https://github.com/monad-exp/design.md/blob/b65ce60a95624d148a5165803a107a44512d6fa2/design.md)
(review draft, 12 October 2026) with a native HTML/CSS implementation, not
the React package. The static frontend in `apps/live-viewer` does not use
this style; its shared filter component is styled only inside the Rust
viewer.

| Component | Implementation and source contract |
|---|---|
| Page and panels | MDS light/dark semantic colors, four-pixel spacing scale, square frames, neutral dividers. Dark by default; the theme choice is saved in the browser and applied before first paint. |
| Text and data | Inter for controls and labels; Roboto Mono for numbers and identifiers. Britti Sans is not loaded (no display headings). |
| Actions | Native Small Secondary button adapter; wash and shadow values come from the source token stylesheet. |
| Status | Native Small Status Badge adapter. Colors follow the [reconciled badge contract](https://github.com/monad-exp/design.md/blob/b65ce60a95624d148a5165803a107a44512d6fa2/docs/design-review/STATUS-BADGE-SPEC.md). |
| Fields and filters | Native inputs/selects/checkboxes keep browser keyboard behavior; filters have a separate clear control. |
| Theme control | Phosphor Regular sun/moon icons, accessible label for the next theme. |

Product exceptions:

- Online telemetry stays blue in both themes, using MDS semantic info colors
  rather than the canonical Info Status Badge.
- Bid/ask and log side colors keep their trading meanings; nonzero unread
  error counts stay yellow.
- Touch controls use at least 44px targets.
- Compare these adapters again if an approved native component contract
  changes.

Fonts: `src/ui/fonts.css` embeds Latin WOFF2 faces from `@fontsource/inter`
and `@fontsource/roboto-mono`, so the page makes no external font requests.
Font and icon licenses are next to the stylesheet.

Reference preview from the production source files, without NATS:

```sh
node apps/live-viewer/tests/mds-preview.mjs
```

- `http://127.0.0.1:8799/reference?theme=light` or `?theme=dark`: component
  states and loaded fonts.
- `/viewer`: simulated strategies and books.
- `/frame?width=390&height=400&theme=dark`: a narrow, short viewport.

Assistive-technology and touch-device checks are manual before release.
