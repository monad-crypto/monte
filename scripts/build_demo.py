"""Build the static interactive Signal Viewer demo in `demo/`.

Generates `demo/index.html` and `demo/trace.json` directly from this
repository's Rust `signal_sampling --trace-json` binary and the real
`strategy_simulation` outputs in `tests/fixtures/simulations/kuru2_monusdc_20261204/`,
focused on a 2.2-second window with multi-venue order books, a fitted valuation
signal tree, and 4 simulated fills (2 buys + 2 sells) on `KURU2.MONUSDC`.

Usage:
    python3 scripts/build_demo.py
    python3 -m http.server 8000 --directory demo
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from algo_trading.fitting import load_signal
from algo_trading.signal_sampling import SignalSamplingSpec
from algo_trading.signal_sampling.sampling import _sampling_command, _sampling_env
from algo_trading.signal_sampling.signal_viewer._builder import (
    _viewer_book_depths,
    _viewer_output_signals,
)
from algo_trading.signal_sampling.signal_viewer._html import _viewer_html
from algo_trading.signal_sampling.signal_viewer._simulation import _annotate_viewer_trace

MARKET_DATA_ROOT = REPO_ROOT / "tests" / "fixtures" / "market_data"
SIMULATION_DIR = REPO_ROOT / "tests" / "fixtures" / "simulations" / "kuru2_monusdc_20261204"
DEFAULT_OUTPUT_DIR = REPO_ROOT / "demo"

# 2.2-second action-packed slice from the 15-minute simulation (4 fills: 2 buys + 2 sells)
# warmed up from the exact simulation start so stateful EMAs match.
INIT_NS = 1_796_396_400_000_000_000
START_NS = 1_796_396_550_200_000_000
END_NS = 1_796_396_552_400_000_000

VIEWER_INSTRUMENTS = [
    "KURU2.MONUSDC",
    "COINBASE.MONUSD",
    "BINANCE.MONUSDTP",
    "BYBIT.MONUSDTP",
    "BYBIT.MONUSDT",
]
TRADED_INSTRUMENTS = ["KURU2.MONUSDC"]
DEMO_TITLE = "Algo Trading — Signal Viewer Demo (KURU2.MONUSDC)"


def build_demo(output_dir: Path) -> tuple[Path, Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    strategy_path = SIMULATION_DIR / "strategy.json"
    valuation = load_signal(strategy_path)
    signals = [valuation]
    output_signals = _viewer_output_signals(signals)

    spec = SignalSamplingSpec(
        signals=signals,
        samplers=[],
        output_signals=output_signals,
        init_ts=INIT_NS,
        start_ts=START_NS,
        end_ts=END_NS,
    )
    spec_payload = spec.to_dict()
    default_book_depth, viewer_book_depths = _viewer_book_depths(
        VIEWER_INSTRUMENTS,
        TRADED_INSTRUMENTS,
        book_depth=None,
        reference_book_depth=5,
        traded_book_depth=10,
    )

    trace_path = output_dir / "trace.json"
    html_path = output_dir / "index.html"
    trace_env = _sampling_env({"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)})

    with tempfile.TemporaryDirectory(prefix="algo-mm-demo-spec-") as tmp:
        spec_path = Path(tmp) / "spec.json"
        spec_path.write_text(f"{json.dumps(spec_payload, indent=2)}\n", encoding="utf-8")

        command = [
            *_sampling_command(None),
            "--trace-json",
            "--book-depth",
            str(default_book_depth),
            "--spec",
            str(spec_path),
            "--output-path",
            str(trace_path),
        ]
        for instrument in VIEWER_INSTRUMENTS:
            command.extend(["--viewer-instrument", instrument])
        for instrument, depth in viewer_book_depths.items():
            command.extend(["--viewer-instrument-depth", f"{instrument}={depth}"])

        completed = subprocess.run(
            command,
            text=True,
            capture_output=True,
            check=False,
            cwd=REPO_ROOT,
            env=trace_env,
        )
        if completed.returncode != 0:
            raise RuntimeError(
                "signal_sampling --trace-json failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}"
            )

    _annotate_viewer_trace(
        trace_path,
        signals,
        actions_csv=SIMULATION_DIR / "actions.csv",
        responses_csv=SIMULATION_DIR / "responses.csv",
        fills_csv=SIMULATION_DIR / "fills.csv",
        traded_instruments=TRADED_INSTRUMENTS,
        signal_specs=spec_payload.get("signals", []),
        strategy_source=strategy_path,
    )

    # Compact JSON to keep the static demo fast to load and small in Git.
    trace_data = json.loads(trace_path.read_text(encoding="utf-8"))
    trace_path.write_text(
        json.dumps(trace_data, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    html_path.write_text(_viewer_html(DEMO_TITLE), encoding="utf-8")

    return html_path, trace_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the static Signal Viewer demo.")
    parser.add_argument(
        "--out",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="Output directory for index.html and trace.json (default: demo/).",
    )
    args = parser.parse_args(argv)
    html_path, trace_path = build_demo(args.out)
    print(f"Wrote {html_path} ({html_path.stat().st_size / 1024:.1f} KiB)")
    print(f"Wrote {trace_path} ({trace_path.stat().st_size / 1024:.1f} KiB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
