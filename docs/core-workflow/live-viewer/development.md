# LiveViewer Development

For changing the viewer's backend or UI. Using it: [LiveViewer](README.md).

- **Each page holds one `/events` stream** naming the ladders it wants in its
  `instruments` parameter; the backend subscribes to NATS only for those. It
  sends at most 5 snapshots a second, compressed with zstd where the browser
  accepts it.
- **Edit the UI without a rebuild** by running your checkout with
  `--ui-from-source` against a forwarded production NATS: page changes show
  on the next refresh. Backend changes still need a rebuild.
- **Always add `--read-only` against production NATS,** or the strategy
  controls reach the running strategy processes.
- **The Rust viewer's UI follows the MDS-2026 design specification** in native
  HTML and CSS; the static frontend in `apps/live-viewer` does not.

## Contents

- [The `/events` Stream](#the-events-stream)
- [Develop the UI Against Live Data](#develop-the-ui-against-live-data)
- [Private Vercel Frontend](#private-vercel-frontend)
- [MDS Design Implementation](#mds-design-implementation)

## The `/events` Stream

- Each `/events` connection supplies a comma-separated `instruments` query
  parameter. A connection without it requests no books. Names are
  case-insensitive; a malformed name is ignored rather than failing the
  connection. Both viewer web apps send this parameter when the ladder
  selection changes.
- `--subject` and `LIVE_VIEWER_SUBJECTS` limit which subjects ladders can
  request. The default `md.*.*.*` allows all instruments but subscribes to
  none of them. The status line names any ladder the `--subject` list
  excludes.
- A ladder reads one channel: `default` whenever the subjects allow it, else
  the one they name, so `--subject 'md.kuru2.*.proposed'` shows on-chain
  books built from proposed blocks. A ladder never reads both: that would
  apply each on-chain update twice.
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
  controls are sent over NATS to the running strategy processes; `--read-only` refuses them.
  Other NATS clients can still request data through the same tunnel.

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

## MDS Design Implementation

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
