# Interactive Signal Viewer Demo

A static, browser-based replay of this repository's real **Signal Viewer**, generated directly from the Rust `signal_sampling --trace-json` and `strategy_simulation` binaries.

It replays a 2.2-second window (`2026-12-04T15:02:30.2Z` – `15:02:32.4Z`) of a multi-venue market-making strategy quoting `KURU2.MONUSDC` using signals from `COINBASE.MONUSD`, `BINANCE.MONUSDTP`, `BYBIT.MONUSDTP`, and `BYBIT.MONUSDT`, overlaid with real simulated order submits, accepts, cancels, and 4 fills (2 buys and 2 sells).

## Run Locally

From the repository root:

```sh
python3 -m http.server 8000 --directory demo
```

Open `http://localhost:8000/`. Use the left/right arrow keys (`←` / `→`) to step between packets, up/down (`↑` / `↓`) to step within a packet, or click anywhere on the timeline.

## Static Hosting

`demo/` contains only static files (`index.html` and `trace.json`) with relative fetch paths, so it can be deployed directly to Vercel, GitHub Pages, or any static file host without a backend.

## Regenerate

To rebuild `demo/index.html` and `demo/trace.json` from the Rust `signal_sampling` binary and simulation fixtures (`tests/fixtures/simulations/kuru2_monusdc_20261204/`):

```sh
python3 scripts/build_demo.py
```

See [Signal Viewer](../docs/core-workflow/signal-viewer.md) for running Signal Viewer on your own datasets and simulations.
