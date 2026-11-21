from __future__ import annotations

import csv
from collections.abc import Sequence
from datetime import datetime
import json
from pathlib import Path
import subprocess
import tempfile
import webbrowser

from algo_trading.market_data.venue_names import canonical_instrument_id
from algo_trading.signal_sampling.cloud_prefetch import Runner
from algo_trading.signal_sampling.sampling import (
    SignalSamplingSpec,
    _sampling_command,
    _sampling_env,
    _repo_root,
)
from algo_trading.signals import Signal

from ._prefetch import _prefetch_viewer_market_data
from ._server import SignalViewerServer, _viewer_timestamp
from ._simulation import _annotate_viewer_trace

DEFAULT_REFERENCE_BOOK_DEPTH = 8
DEFAULT_TRADED_BOOK_DEPTH = 20

def build_signal_viewer(
    instrument: str | Sequence[str],
    signals: Sequence[Signal],
    starttime: int | str | datetime,
    endtime: int | str | datetime,
    *,
    init_time: int | str | datetime | None = None,
    market_data_root: str | Path | None = None,
    binary_path: str | Path | Sequence[str | Path] | None = None,
    book_depth: int | None = None,
    reference_book_depth: int = DEFAULT_REFERENCE_BOOK_DEPTH,
    traded_book_depth: int = DEFAULT_TRADED_BOOK_DEPTH,
    traded_instruments: Sequence[str] | None = None,
    actions_csv: str | Path | None = None,
    fills_csv: str | Path | None = None,
    strategy_source: str | Path | None = None,
    source_from_cloud: bool = False,
    remote: str | None = None,
    catalog_root: str | Path | None = None,
    data_prefix: str | None = None,
    catalog_prefix: str | None = None,
    channel: str = "default",
    refresh_manifest: bool = False,
    rclone_bin: str = "rclone",
    rclone_config_path: str | Path | None = None,
    fetch_runner: Runner | None = None,
    host: str = "127.0.0.1",
    port: int = 0,
    open_browser: bool = True,
    block: bool = True,
) -> "SignalViewerServer":
    """Build a packet-level signal trace and serve it in a local browser UI."""

    if book_depth is not None and book_depth <= 0:
        raise ValueError("book_depth must be positive")
    if reference_book_depth <= 0:
        raise ValueError("reference_book_depth must be positive")
    if traded_book_depth <= 0:
        raise ValueError("traded_book_depth must be positive")
    if not signals:
        raise ValueError("signals must include at least one signal")
    viewer_instruments = _viewer_instruments(instrument)
    traded_viewer_instruments = _viewer_traded_instruments(
        viewer_instruments,
        actions_csv=actions_csv,
        fills_csv=fills_csv,
        traded_instruments=traded_instruments,
    )
    default_book_depth, viewer_book_depths = _viewer_book_depths(
        viewer_instruments,
        traded_viewer_instruments,
        book_depth=book_depth,
        reference_book_depth=reference_book_depth,
        traded_book_depth=traded_book_depth,
    )
    output_signals = _viewer_output_signals(signals)

    spec = SignalSamplingSpec(
        signals=list(signals),
        samplers=[],
        output_signals=output_signals,
        init_ts=_viewer_timestamp(init_time) if init_time is not None else None,
        start_ts=_viewer_timestamp(starttime),
        end_ts=_viewer_timestamp(endtime),
    )
    env: dict[str, str | Path] = {}
    if market_data_root is not None:
        env["MARKET_DATA_ROOT"] = market_data_root
    trace_env = _sampling_env(env)
    spec_payload = spec.to_dict()

    temp_dir = tempfile.TemporaryDirectory(prefix="algo-mm-signal-viewer-")
    root = Path(temp_dir.name)
    spec_path = root / "spec.json"
    trace_path = root / "trace.json"
    try:
        if source_from_cloud or remote is not None:
            _prefetch_viewer_market_data(
                spec_payload,
                start=spec_payload.get("init_ts") or spec_payload["start_ts"],
                end=spec_payload["end_ts"],
                env=trace_env,
                temp_root=root,
                remote=remote,
                catalog_root=catalog_root,
                data_prefix=data_prefix,
                catalog_prefix=catalog_prefix,
                channel=channel,
                refresh_manifest=refresh_manifest,
                rclone_bin=rclone_bin,
                rclone_config_path=rclone_config_path,
                runner=fetch_runner,
            )
        spec_path.write_text(
            f"{json.dumps(spec_payload, indent=2)}\n",
            encoding="utf-8",
        )
    except Exception:
        temp_dir.cleanup()
        raise

    command = [
        *_sampling_command(binary_path),
        "--trace-json",
        "--book-depth",
        str(default_book_depth),
        "--spec",
        str(spec_path),
        "--output-path",
        str(trace_path),
    ]
    for viewer_instrument in viewer_instruments:
        command.extend(["--viewer-instrument", viewer_instrument])
    for viewer_instrument, depth in viewer_book_depths.items():
        command.extend(["--viewer-instrument-depth", f"{viewer_instrument}={depth}"])
    result = subprocess.run(
        command,
        text=True,
        capture_output=True,
        check=False,
        cwd=_repo_root(),
        env=trace_env,
    )
    if result.returncode != 0:
        temp_dir.cleanup()
        raise RuntimeError(
            "signal viewer trace failed\n"
            f"command: {' '.join(command)}\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}"
        )
    if not trace_path.is_file():
        temp_dir.cleanup()
        raise FileNotFoundError(f"signal viewer trace was not written: {trace_path}")
    try:
        _annotate_viewer_trace(
            trace_path,
            signals,
            actions_csv=actions_csv,
            fills_csv=fills_csv,
            traded_instruments=traded_viewer_instruments,
            signal_specs=spec_payload.get("signals", []),
            strategy_source=strategy_source,
        )
    except Exception:
        temp_dir.cleanup()
        raise

    server = SignalViewerServer(
        temp_dir=temp_dir,
        trace_path=trace_path,
        host=host,
        port=port,
        title=_viewer_title(viewer_instruments, signals),
    )
    server.start(background=not block)
    if open_browser:
        webbrowser.open(server.url)
    print(f"signal viewer: {server.url}", flush=True)
    if block:
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
    return server


def _viewer_instruments(instrument: str | Sequence[str]) -> list[str]:
    if isinstance(instrument, str):
        instruments = [instrument]
    else:
        instruments = [str(item) for item in instrument]
    if not instruments:
        raise ValueError("instrument must include at least one instrument")
    if any(not item for item in instruments):
        raise ValueError("instrument entries must be non-empty")
    # Simulation output names a renamed venue by its current name; match it.
    return [canonical_instrument_id(item) for item in instruments]


def _viewer_output_signals(signals: Sequence[Signal]) -> list[Signal]:
    output_signals: dict[str, Signal] = {}
    for signal in signals:
        for closure_signal in signal.closure():
            output_signals.setdefault(closure_signal.id, closure_signal)
    return list(output_signals.values())


def _viewer_traded_instruments(
    viewer_instruments: Sequence[str],
    *,
    actions_csv: str | Path | None,
    fills_csv: str | Path | None,
    traded_instruments: Sequence[str] | None,
) -> list[str]:
    viewer_set = set(viewer_instruments)
    if traded_instruments is not None:
        traded = [
            canonical_instrument_id(str(item))
            for item in traded_instruments
            if canonical_instrument_id(str(item)) in viewer_set
        ]
        return list(dict.fromkeys(traded))

    inferred = _simulation_instruments(actions_csv, fills_csv)
    traded = [instrument for instrument in viewer_instruments if instrument in inferred]
    if traded:
        return traded
    return [viewer_instruments[0]] if viewer_instruments else []


def _viewer_book_depths(
    viewer_instruments: Sequence[str],
    traded_instruments: Sequence[str],
    *,
    book_depth: int | None,
    reference_book_depth: int,
    traded_book_depth: int,
) -> tuple[int, dict[str, int]]:
    if book_depth is not None:
        return book_depth, {}

    traded = set(traded_instruments)
    overrides = {
        instrument: traded_book_depth
        for instrument in viewer_instruments
        if instrument in traded and traded_book_depth != reference_book_depth
    }
    return reference_book_depth, overrides


def _simulation_instruments(
    actions_csv: str | Path | None,
    fills_csv: str | Path | None,
) -> set[str]:
    paths: list[Path] = []
    if actions_csv is not None:
        action_path = Path(actions_csv)
        paths.append(action_path)
        if fills_csv is None:
            responses_sibling = action_path.with_name("responses.csv")
            fills_sibling = action_path.with_name("fills.csv")
            if responses_sibling.is_file():
                paths.append(responses_sibling)
            elif fills_sibling.is_file():
                paths.append(fills_sibling)
    if fills_csv is not None:
        paths.append(Path(fills_csv))

    instruments: set[str] = set()
    for path in paths:
        if path.is_file():
            instruments.update(_csv_instruments(path))
    return instruments


def _csv_instruments(path: Path) -> set[str]:
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if "instrument" not in (reader.fieldnames or []):
            return set()
        return {
            canonical_instrument_id(instrument)
            for row in reader
            if (instrument := (row.get("instrument") or "").strip())
        }


def _viewer_title(viewer_instruments: Sequence[str], signals: Sequence[Signal]) -> str:
    instruments = ", ".join(viewer_instruments)
    signal_labels = ", ".join(signal.readable_str() for signal in signals)
    return f"Signal viewer: {instruments} {signal_labels}"
