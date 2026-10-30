# Signal Viewer

Signal Viewer shows a signal sampling trace in a local browser, so you can step
through market updates, book state, end-of-packet frames, and Signal
notifications to explain an unexpected value or simulated decision.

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

- Builds a `PriceForSize` Signal for `KURU.MONUSDC`, replays one minute of
  historical data, prints a local URL, and opens the browser. Ctrl-C stops
  the server.
- It runs the Rust `signal_sampling` binary with one `--viewer-instrument` per
  order book to display:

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

The first argument selects the order books to display: a string for one, a
list for several:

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

| Option | Effect |
| --- | --- |
| `init_time` | Warm up Signals before the displayed start time. |
| `market_data_root` | Override `MARKET_DATA_ROOT` for this run. |
| `market_data_config_path` | Override `MARKET_DATA_CONFIG` for this run. |
| `binary_path` | Use a prebuilt `signal_sampling` binary or command. |
| `book_depth` | Book levels recorded for every book. If omitted, traded books get `traded_book_depth` (default 20) and the rest `reference_book_depth` (default 8). Traded books are those named by `traded_instruments`, else those in the simulation CSVs, else the first instrument. |
| `actions_csv` | Overlay a strategy simulation's `actions.csv`. Fills load from a sibling `responses.csv`, else `fills.csv`. |
| `fills_csv` | Overlay fills (`responses.csv` or `fills.csv`) not next to `actions_csv`. |
| `source_from_cloud=True` | Fetch the required partitions from object storage first. |
| `remote` | rclone remote, for example `hetzner:team-market-data`. Defaults to `MARKET_DATA_RCLONE_REMOTE`, else a temporary rclone S3 config from `MARKET_DATA_S3_*`. |
| `catalog_root` | Local cache for fetched partition manifests. Defaults to `MARKET_DATA_CATALOG_ROOT`, else `algo-mm-catalog` next to `MARKET_DATA_ROOT`. |
| `open_browser=False` | Print the URL without opening a browser. |
| `block=False` | Return a `SignalViewerServer` instead of blocking. |

For faster repeated runs, prebuild once and pass the binary:

```sh
cargo build -p algo-mm-signal-sampling --bin signal_sampling
```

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

To debug a simulated decision, run the simulation for the window, then open
the viewer on the strategy's top-level valuation Signal(s):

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

For an existing simulation fixture (name under `tests/fixtures/simulations`)
or output directory, the helper script infers the strategy, window, traded
instrument, market-data root, and CSV overlays:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru_monusdc_20260628 --port 8765
```

- Shows the traded book first, then reference books from `simulation.json`.
- Uses `target/release/signal_sampling`, else `target/debug/signal_sampling`,
  when available.
- Caches traces under `target/signal-viewer-traces`; pass `--refresh-cache`
  after changing market data, strategy JSON, or viewer options.

List simulation events to find IDs (`--list-json` for machine-readable output,
`--list-limit 0` for all; the window options below also apply):

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru_monusdc_20260628 \
  --list-actions --list-limit 20

PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru_monusdc_20260628 \
  --list-fills --list-limit 20
```

Focus the trace with `--start`, `--end`, `--around`, `--around-action`, or
`--around-fill`. The simulation start stays the `init` time so stateful
Signals warm up first:

```sh
PYTHONPATH=src python3 scripts/signal_sampling/signal_viewer_sim.py kuru_monusdc_20260628 \
  --around-fill 50 --before 1s --after 250ms --port 8765
```

Each action and fill inside the trace window attaches to the nearest
end-of-packet frame, so orders, fills, actor metadata, position, and fair value
appear beside the packet that produced them.

## Reading The Viewer

- Frames: `market_update` after each normalized market-data update;
  `end_of_packet` after the before-end-of-packet Signal phase.
- Order books: one panel per instrument (bid quantity, price, ask quantity).
  The book touched by the current frame is highlighted yellow; price-valued
  Signals are drawn as horizontal markers. With simulation events, the traded
  book shows active simulated orders (heavier marker for orders submitted on
  this packet, dashed for orders cancelled on it) and the header shows the
  strategy position.
- Signals: rows highlight when the end-of-packet notification list says the
  Signal changed. Nested rows show the child's role, such as `s0` under an
  `Expression` or `input` under an `EMA`.
- Timeline: the first book's best bid and ask and the first top-level Signal
  per end-of-packet frame. With `actions_csv`, new orders are triangles and
  cancels squares (bid blue, offer red); fills are triangles at fill price
  (buys green, sells purple). Click to navigate; scroll zooms; drag pans.
- Navigation: left/right arrows step packets, up/down step updates within a
  packet. The URL's `packet` and `update` parameters keep the position across
  refreshes and shared links. `Compact view` (default on) shows only
  populated levels; turn it off for a dense price ladder.

## Troubleshooting

- **Trace fails before the browser opens**: the Python exception includes the
  command, stdout, and stderr.
- **No market data found**: set `market_data_root` or export
  `MARKET_DATA_ROOT`.
- **Spec spans several instruments**: pass the instrument(s) to inspect as the
  first `build_signal_viewer` argument.
- **Slow or huge traces**: keep windows short; every update and end-of-packet
  frame is materialized into one JSON trace.
