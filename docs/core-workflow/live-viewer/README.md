# LiveViewer

- **It shows live ladders and every strategy's status from NATS,** keeping
  the same Feed state a strategy would. Its only writes are the strategy
  controls (mode, drawdown limits, high-water mark reset), sent over NATS to
  the running strategy processes.
- **It binds to `127.0.0.1:8787` by default; do not expose that port.** Reach
  it through an SSH tunnel, or put an authenticating proxy in front.
- **It is not read-only: whoever can use it can control the live strategy processes.**
  The viewer has no login, so who may use it is decided at the edge
  (loopback, SSH tunnel, authenticating proxy). It does reject cross-origin
  requests unless their origin is listed with `--allowed-origin`.
- **Pass `--read-only` for a viewer that must not send controls,** such as a
  local or development viewer pointed at production NATS (see
  [LiveViewer Development](development.md)).
- **A ladder shows a book only once it is open and a new snapshot arrives.**
  The viewer subscribes only to instruments with open ladders.
- **It keeps only what it saw live,** the last 2000 log lines per strategy.
  The strategy log file is the complete record of a run.
- **A strategy that stops publishing stays listed,** as Stale, then Offline.

Changing the viewer or its UI: [LiveViewer Development](development.md). The
live stream itself (transport, subjects, envelope):
[Live Deployment Design](../../architecture/live-deployment-design.md#envelope).

## Contents

- [How It Works](#how-it-works)
- [Run Locally](#run-locally)
- [Run On A Host](#run-on-a-host)
- [Market Ladders](#market-ladders)
- [Strategy Table](#strategy-table)
- [Options](#options)

## How It Works

- The backend subscribes to Core NATS market-data subjects and serves a
  browser UI that starts with zero ladders; users add ladders from the browser.
- It canonicalizes each envelope's `exchange + instrument` into an instrument
  ID such as `KURU2.MONUSDC`, then uses `MarketDataEngine::ensure_feed` and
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

## Run Locally

```sh
cargo run -p algo-mm-live-viewer --bin live_viewer -- \
  --nats-url nats://127.0.0.1:4222 \
  --subject 'md.*.*.*' \
  --bind 127.0.0.1:8787
```

Then open `http://127.0.0.1:8787/`.

## Run On A Host

- Managed host: set `viewer_service.enabled` in the deployment config and
  install the generated `algo-mm-live-viewer.service`. See
  [Deployment](../../operations/deployment.md#liveviewer).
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
  `/events` parameter, need the strategy processes and viewer backend rebuilt and
  restarted, then open tabs refreshed. A browser refresh alone is not enough.

## Market Ladders

- **Levels**: a global control for the maximum visible price levels per side
  across all ladders; also settable by URL, for example `?levels=20`. The
  frontend cannot show more levels than the backend sends (`--book-depth`).
- Open ladders are kept in the `markets` URL parameter, so
  `?levels=20&markets=KURU2.MONUSDC,BINANCE.BTCUSDT` restores those books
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
  cancels, markouts, a mode control, and **Chart**, **Risk**, and **Ladder**
  toggles.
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
16 seconds since the strategy process started: each fill marked to its instrument's
`pnl_mark_signal` that long after the strategy process applied it, as
`signed quantity × (mark − fill price)`, summed in the quote currency, less the
fees of the fills in it. A fill counts toward a horizon only once that much time has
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
strategy process rounds each total to two decimals before publishing it.

The columns and the chart are net of fees. The strategy process publishes each horizon's
markout before fees (`markout_quote`) and the fees of the fills in it
(`fee_quote`), each as the venue reported it, so a maker rebate counts
negative and adds to the markout. A horizon counts a fill's fee when it marks
the fill, so a horizon that has not reached a fill yet, or gave up on it, does
not carry its fee either, and every column is net of the same fills it counts.
A strategy process from before fees were counted sends no `fee_quote`, and its markouts
show before fees. Gas is in neither.

**MO fill** marks each fill to the mark in effect when the strategy process applied it: how
far on the wrong side of the mark fills already were, before the market moved.
The strategy process looks the mark up as it records the fill rather than on the timer, so
it is not a tick late; if the mark is invalid then, the fill waits for the
timer like the other horizons. A strategy process built before this column shows it blank.

### Charts

**Chart** opens a panel above the ladders with the strategy's PnL, and its
cumulative markout at each horizon, over the run it is on. Press it again, or
**Close**, to close it; the open chart is kept in the `chart` URL parameter.

- The history is the viewer server's: it keeps one point per 5 seconds of
  each strategy's status and starts over when the strategy restarts (a new
  session). The page adds the statuses it receives live.
- A run of any length is charted whole in at most 5,000 points: past that,
  every other point is dropped and the interval doubles (5s, 10s, 20s, …),
  so a day-long run is at 20s. Detail between the kept points, such as a PnL
  dip shorter than the interval, is not shown.
- It starts when the viewer server first sees the run, so a viewer restart
  loses the earlier part of a run that is still going. The strategy process keeps no
  history of its own.
- Hover for every value at that time. Each horizon keeps its colour, and the
  legend prints each line's current value.

### Risk and balances

**Risk** shows drawdown limits, high-water mark reset, per-actor fair values,
and each venue's wallet (with a Monadscan link) and its funding balances.
These are account balances, not funds allocated only to this strategy.

| Venue | Balance shown |
| --- | --- |
| KURU2 | Deposits including funds reserved for orders. |
| Crystal | Deposits or wallet balances, as the strategy config selects. No total deposit value for wallet balances. |
| Perpl | Deposited collateral, including margin held in open positions, and the signed base-asset position. |
| HelloTrade | Deposited collateral, excluding unrealized PnL, and the signed base-asset position. |
| Hyperliquid | Deposited collateral (account value less unrealized PnL) and the signed base-asset position. |
| Lighter | USDC collateral and the signed base-asset position. |

- **Deposit value** (spot): base deposits times the instrument's current
  `pnl_mark_signal`, plus quote deposits. The label names the quote currency;
  it does not assume USD. The strategy process calculates it for each status message.
- For perpetual venues the metric is collateral only; it does not add
  position notional or unrealized PnL.
- The value is unavailable when the mark or feed is invalid, or the balance
  read is stale or failed.
- **MON balance (gas)**: the native MON held directly by the strategy wallet,
  read with `eth_getBalance` alongside the funding balances, so you can see
  when it needs topping up for gas. It is not part of the deposit value.
  HelloTrade, Hyperliquid, and Lighter send no transactions and do not show
  it.
- The strategy process reads balances in a separate thread, pausing 30 seconds between
  reads. The view shows the last update time; failed reads and samples older
  than 90 seconds show as unavailable.
- Strategy processes without a signing key cannot report a wallet.

### Strategy log

- Each row's **Log** button switches the log viewer to that strategy;
  pressing it again on the strategy already showing collapses it. The
  selected log is kept in the `log` URL parameter.
- The strategy process publishes `strategy_log` batches on `strategy.<id>.log`, rendered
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
- The strategy table's **Errors** column counts error-level lines that
  arrived while another log was showing, until that strategy's log is
  opened. It leaves out a cancel or modify refused because the order had
  already filled: a `cancel_reject` or `modify_reject` whose `reject_reason`
  is `order_already_filled`, or `replaced_order_gone` (the order a modify
  replaced had already left the book). Racing its own fills is routine for a
  quoting strategy. Every other reject counts, and these still show at error
  level in the log and under **Errors only**.
- Kuru rejects carry the decoded revert: the venue traces reverted
  transactions with `debug_traceTransaction` and names the
  OrderBook/MarginAccount custom error, `Error(string)` message, panic code,
  or tracer error such as `out of gas`. If the trace fails, the reason stays
  `transaction reverted`.
- The backend keeps the last 2000 lines per strategy and shows nothing
  published before the viewer started. The strategy process's own
  [strategy log file](../../operations/live-strategies.md#strategy-log-file) is
  the complete record of a run.
- `GET /strategy-log?strategy_id=...` returns the stored lines; the
  `strategy_log` server-sent event streams new ones.
- The viewer notes skipped batch sequence numbers and strategy process restarts in the
  log.

## Options

| Flag | Environment variable | Meaning |
| --- | --- | --- |
| `--nats-url nats://HOST:PORT` | `NATS_URL` or `NATS_ADDR` | NATS server. Default `127.0.0.1:4222`. Credentials go in the URL (`nats://user:pass@HOST:PORT` or `nats://token@HOST:PORT`); prefer the variable, since a flag shows in `ps`. See [NATS authentication](../../operations/nats-server.md#authentication). |
| `--subject SUBJECT` (repeatable) | `LIVE_VIEWER_SUBJECTS`, comma-separated | Core NATS subjects ladders may request. |
| `--clear-subjects` | | Remove the default `md.*.*.*` before adding explicit subjects. |
| `--book-depth N` | `LIVE_VIEWER_BOOK_DEPTH` | Levels sent to the browser. Default 50. |
| `--bind HOST:PORT` | `LIVE_VIEWER_BIND` | HTTP/SSE frontend address. Default `127.0.0.1:8787`. |
| `--strategy-subject SUBJECT`, `--clear-strategy-subjects` | `LIVE_VIEWER_STRATEGY_SUBJECTS`, comma-separated | Strategy subjects. Default `strategy.*.status,strategy.*.log`; keep the log subject if you override it. |
| `--allowed-origin ORIGIN` (repeatable) | `LIVE_VIEWER_ALLOWED_ORIGINS`, comma-separated | Browser origins allowed to call `/events`, `/state.json`, `/strategy-log`, and `/strategy-control` with credentials. |
| `--ui-from-source` | | Serve the page from the source tree; see [Develop the UI Against Live Data](development.md#develop-the-ui-against-live-data). |
| `--read-only` | | Refuse strategy control requests. |

For example, `--clear-subjects --subject 'md.kuru.*.*'` allows only Kuru
ladders.
