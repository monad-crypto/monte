# Signal Viewer

Signal Viewer displays a signal sampling trace in a local browser.
Use it to inspect unexpected signal values.
Step through market updates, book state, packet-end frames, and signal notifications.

## Contents

- [Quick Start](#quick-start)
- [Python Usage](#python-usage)
- [Simulation Events](#simulation-events)
- [Reading The Viewer](#reading-the-viewer)
- [Troubleshooting](#troubleshooting)

## Quick Start

From the repo root:

```sh
PYTHONPATH=src python3 examples/signal_viewer.py
```

The example builds a `PriceForSize` signal for `KURU.MONUSDC`, replays one
minute of historical data, prints a local URL, and opens the browser. The
server blocks the Python process; press Ctrl-C to stop it when you are done.

The default command runs the Rust `signal_sampling` binary through Cargo:

```sh
cargo run -q -p algo-mm-signal-sampling --bin signal_sampling -- \
  --trace-json \
  --viewer-instrument KURU.MONUSDC \
  --book-depth 8 \
  --viewer-instrument-depth KURU.MONUSDC=20 \
  --spec /tmp/spec.json \
  --output-path /tmp/trace.json
```

The Python helper writes the temporary spec and trace paths for you.
When you want to inspect more than one order book, pass more than one viewer
instrument; the CLI form repeats `--viewer-instrument` once per book.

## Python Usage

```python
from algo_trading.signal_sampling import build_signal_viewer
from algo_trading.signals import PriceForSize

instrument = "KURU.MONUSDC"
signal = PriceForSize(instrument, target_qty=10_000, metric="mean")

build_signal_viewer(
    instrument,
    [signal],
    "2026-06-29 01:00:00Z",
    "2026-06-29 01:01:00Z",
    book_depth=50,
)
```

The first argument controls which order books are displayed. Pass a string for
one book or a list of strings for multiple books:

```python
build_signal_viewer(
    ["COINBASE.MONUSD", "BINANCE.MONUSDTP"],
    [signal],
    "2026-06-30 01:00:00Z",
    "2026-06-30 01:05:00Z",
    init_time="2026-06-30 01:00:00Z",
    source_from_cloud=True,
)
```

The equivalent direct `signal_sampling` invocation repeats `--viewer-instrument`:

```sh
cargo run -q -p algo-mm-signal-sampling --bin signal_sampling -- \
  --trace-json \
  --viewer-instrument COINBASE.MONUSD \
  --viewer-instrument BINANCE.MONUSDTP \
  --book-depth 8 \
  --viewer-instrument-depth COINBASE.MONUSD=20 \
  --spec /tmp/spec.json \
  --output-path /tmp/trace.json
```

Useful options:

- `init_time`: warm up signals before the displayed start time.
- `market_data_root`: override `MARKET_DATA_ROOT` for this run.
- `market_data_config_path`: override `MARKET_DATA_CONFIG` for this run.
- `binary_path`: use a prebuilt `signal_sampling` binary or command.
- `book_depth`: record this many book levels for every book. If omitted,
  traded books get `traded_book_depth` (default 20) and the rest get
  `reference_book_depth` (default 8). The traded books are those named by
  `traded_instruments`, else those in the simulation CSVs, else the first
  instrument.
- `actions_csv`: overlay a strategy simulation's `actions.csv` on the trace.
  If a sibling `responses.csv` (or, failing that, `fills.csv`) exists, the
  viewer loads its fill rows automatically.
- `fills_csv`: explicitly overlay a strategy simulation's fills when they are
  not next to `actions_csv`. This may point at either a legacy `fills.csv` or a
  current `responses.csv`.
- `source_from_cloud=True`: fetch the required partitions from object
  storage before building the trace. The helper uses the same manifest and
  rclone-backed fetch path as the historical research tooling.
- `remote`: rclone remote, for example `hetzner:team-market-data`. If omitted,
  the helper uses `MARKET_DATA_RCLONE_REMOTE` or builds a temporary rclone S3
  config from `MARKET_DATA_S3_*` environment variables.
- `catalog_root`: local cache for fetched partition manifests. If omitted, the
  helper uses `MARKET_DATA_CATALOG_ROOT` or a sibling `algo-mm-catalog`
  directory next to `MARKET_DATA_ROOT`.
- `open_browser=False`: print the URL without opening a browser.
- `block=False`: return a `SignalViewerServer` instead of blocking the current
  process.

For faster repeated local runs, prebuild the binary once:

```sh
cargo build -p algo-mm-signal-sampling --bin signal_sampling
```

Then pass it to the helper:

```python
build_signal_viewer(
    instrument,
    [signal],
    starttime,
    endtime,
    binary_path="target/debug/signal_sampling",
)
```

## Simulation Events

To debug a simulated strategy decision, run the simulation for the same window
you want to inspect, then open the signal viewer on the strategy's top-level
valuation signal or signals:

```python
result = simulation.run(repo)

build_signal_viewer(
    ["KURU.MONUSDC", "COINBASE.MONUSD"],
    [valuation],
    "2026-06-29 01:00:00Z",
    "2026-06-29 01:14:57Z",
    actions_csv=result.actions_csv,
)
```

For an existing simulation fixture or output directory, the helper script can
infer the strategy, time window, traded instrument, market-data root, and
simulation CSV overlays:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru_monusdc_20260628 --port 8765
```

The script accepts either a fixture name under `tests/fixtures/simulations` or
a path to a simulation directory. It serves the traded book first, followed by
reference books from `simulation.json`, auto-uses `target/release/signal_sampling`
or `target/debug/signal_sampling` when available, preferring release over debug,
and caches generated traces under `target/signal-viewer-traces`.
Use `--refresh-cache` after changing market data, strategy JSON, or viewer
options.

Before opening a focused trace, list the simulation events to find the relevant
IDs:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru_monusdc_20260628 \
  --list-actions --list-limit 20

PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru_monusdc_20260628 \
  --list-fills --list-limit 20
```

Use `--list-json` for machine-readable output, or `--list-limit 0` to show the
full list. The list commands respect the same `--start`, `--end`, `--around`,
`--around-action`, and `--around-fill` window options as the viewer.

For faster inspection, focus the visible trace around an action, fill, or
timestamp. The script keeps the original simulation start as `init` so stateful
signals warm up before the focused window:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru_monusdc_20260628 \
  --around-fill 50 --before 1s --after 250ms --port 8765
```

The viewer reads the runtime simulation `actions.csv` and, when available, the
matching `responses.csv`. It associates each simulation event inside the trace
window with the nearest end-of-packet frame and leaves events outside the trace
window unmatched. This keeps the usual signal-debugging workflow intact while
showing simulated submits, cancels, fills, actor metadata, position, fair value,
and book context beside the packet that produced them.

## Reading The Viewer

The viewer shows one frame at a time:

- `market_update` frames appear after each normalized market-data update.
- `end_of_packet` frames appear after signal sampling runs the before-end-of-packet
  signal phase for a packet.
- Each order book panel shows bid quantity, price, and ask quantity. Multiple
  panels are shown side by side in a horizontal strip. When dense ladders for
  multiple instruments have close midpoints and the same inferred price
  granularity, their price rows share one aligned grid and one vertical scroll.
  Quantity columns infer a compact decimal precision and round away tiny
  floating-point artifacts from the trace. Bid and ask quantities align on the
  decimal point, including whole-number quantities with an implicit decimal.
- The order book updated by the current market update, or by the packet shown
  on an end-of-packet frame, gets a subtle yellow highlight.
- Signal rows highlight when the end-of-packet notification list says a signal
  changed.
- Nested signal rows include the child's role in its parent, such as `s0` under
  an `Expression` or `input` under an `EMA`.
- The timeline above the signal tree plots the first displayed book's best bid,
  best ask, and the first top-level signal value at each end-of-packet frame.
  Series are drawn as step lines, holding each value until the next packet
  sample.
  If `actions_csv` is supplied, the timeline also marks simulation submits and
  cancels. New orders are triangles, cancels are squares, bid-side order events
  are blue, and offer-side order events are red. When fills are loaded, they are
  triangles at the fill price and packet time, green for buys and purple for
  sells.
  Scrolling over the timeline zooms horizontally around the cursor. Horizontal
  trackpad scrolling or dragging the main chart pans the zoomed range side to
  side. The chart fills the available panel width and redraws after browser or
  panel resizes. A bottom zoom pane previews the full trace with a draggable
  visible-window selector and resize handles.
- The timeline draws dotted y-grid lines and left-edge ticks at visible book
  price levels. Hovering snaps a target indicator to the nearest packet and
  shows the packet number, valuation value, and
  timestamp that a click will navigate to. The hovered packet's valuation value
  is labeled as plain text next to its plotted point, falling back to the
  selected packet when the cursor is outside the chart.
- The Timeline, Signals, and Update panels can be collapsed by clicking their
  headers.
- When simulation events are loaded, the Simulation Events panel lists the
  current packet's actions and fills. The traded order book also shows active
  simulated orders. Orders submitted on the current packet use a heavier marker;
  orders cancelled on the current packet use a lighter dashed marker at their
  previous price. The relevant order book header shows the current strategy
  position, with a tooltip identifying it as the current position.
- Price-valued signals are drawn as horizontal markers on each visible book
  when their value falls inside that book's visible price window.

Navigation:

- The viewer opens on the end-of-packet frame for packet 0 unless the URL asks
  for a specific packet and update.
- Left/right arrows move to the previous or next packet.
- Up/down arrows move between updates within the current packet.
- The double-arrow buttons jump between packets.
- The single-arrow buttons move between updates within the current packet.
- `Compact view`, on by default, shows only populated levels; turn it off for a
  dense price ladder. Compact view disables shared price-grid alignment.

The URL includes `packet` and `update` query parameters, so refreshing or
sharing the local URL keeps the same trace position while the server is
running.

## Troubleshooting

- If the trace fails before the browser opens, read the raised command, stdout,
  and stderr. The Python helper includes all three in the exception.
- If no market data is found, set `market_data_root` or export
  `MARKET_DATA_ROOT` to the local historical data directory.
- If your spec spans multiple instruments, pass the instrument or list of
  instruments you want to inspect as the first `build_signal_viewer` argument.
  The helper forwards each one as a repeated `--viewer-instrument` flag.
- If a trace JSON file is consumed by older tooling, use the legacy
  `viewer_instrument` and `book` fields. Newer traces also include
  `viewer_instruments` and per-frame `books`.
- Keep windows short while debugging. The viewer materializes every market
  update and end-of-packet frame into one JSON trace.

See [Signal Sampling](signal-sampling.md) and
[Signals](../concepts/signals.md) for the sampling model behind the viewer.
