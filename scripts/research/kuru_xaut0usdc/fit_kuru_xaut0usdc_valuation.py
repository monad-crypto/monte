#!/usr/bin/env python3
from __future__ import annotations

from collections.abc import Mapping, Sequence
import argparse
import json
import os
from pathlib import Path
import sys
import time


def find_repo_root(start: Path) -> Path:
    current = start.resolve()
    for candidate in [current, *current.parents]:
        if (candidate / "src" / "algo_trading" / "signal_sampling" / "sampling.py").exists():
            return candidate
    raise RuntimeError("Run this script from inside the algo-mm repo.")


REPO_ROOT = find_repo_root(Path.cwd())
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pandas as pd

from algo_trading.signal_sampling import (
    BookSampler,
    ClockSampler,
    SignalSampling,
    SignalSamplingSpec,
    TimeLookahead,
    TradeSampler,
)
from algo_trading.signal_sampling.historical_research import (
    RemoteHistoricalResearchClient,
    RemoteHistoricalResearchConfig,
)
from algo_trading.market_data.availability import (
    AvailabilityWindow,
    copy_remote_manifests_to_local_catalog,
    select_available_window,
)
from algo_trading.fit_signals import FitSignal, SpreadFilteredMidpointFitSignal
from algo_trading.fitting import (
    add_price_change_targets,
    build_regression_features,
    build_target_columns,
    fit_feature_summary_frame,
    fit_results_summary_frame,
    fit_target_horizons,
    fitted_delta_signal,
    read_labeled_sample_table,
    save_signal,
    short_family_label,
    signal_sampling_timestamp,
)
from algo_trading.signal_families.book import get_midpoint_signal, get_pfn_signals, get_pfrq_signals
from algo_trading.signal_families.relative_price import get_relative_price_signals_static_ratio
from algo_trading.signal_families.trade_price import get_event_weighted_ema_trade_price_signals
from algo_trading.signals import LinearCombination, Signal


TARGET_INSTRUMENT = "KURU1.XAUT0USDC"
FIT_INSTRUMENT_NAME = "kuru"
REFERENCE_INSTRUMENTS = {
    "okx-p": "OKX.XAUUSDTP",
    "bin-p": "BINANCE.XAUTUSDTP",
}

FIT_LOOKAHEAD_SECONDS = [1.0, 2.0, 4.0, 8.0, 16.0]
STRATEGY_FIT_INDEX = 0
MAX_SIGNAL_INVALID_FRACTION = 0.05
MAX_SELECTED_VALUATION_INVALID_FRACTION = 0.02
VALUATION_INVALIDITY_CLOCK_MS = 1_000
DEFAULT_MIN_AVAILABILITY_DAYS = 1.0
DEFAULT_REFERENCE_TIME = "2026-07-12 12:00:00"
NS_PER_DAY = 86_400 * 1_000_000_000

PFN_NOTIONALS = [10_000, 25_000, 50_000, 100_000, 250_000]
PFRQ_MAX_LEVELS = 2
PFRQ_MAX_SIZE = 10
TRADE_EMA_LENGTHS = [5, 10, 20, 40, 100]
RELATIVE_NOTIONALS = [10_000]
RELATIVE_EMA_LENGTHS = [2, 20, 100]


def find_deploy_dir(repo_root: Path) -> Path:
    candidates = []
    if os.environ.get("ALGO_DEPLOY_DIR"):
        candidates.append(Path(os.environ["ALGO_DEPLOY_DIR"]))
    candidates.extend(
        [
            repo_root / "deploy",
            repo_root.parent / "algo-trading" / "deploy",
        ]
    )
    for candidate in candidates:
        if (
            (candidate / "production-host.json").exists()
            and (candidate / "production-services.json").exists()
        ):
            return candidate
    checked = ", ".join(str(candidate) for candidate in candidates)
    raise FileNotFoundError(f"Could not find production deploy files; checked: {checked}")


def utc_timestamp(value: str | None) -> pd.Timestamp:
    if value is None:
        timestamp = pd.Timestamp(DEFAULT_REFERENCE_TIME)
    else:
        timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    else:
        timestamp = timestamp.tz_convert("UTC")
    return timestamp


def fit_window(reference_time: str | None) -> tuple[pd.Timestamp, pd.Timestamp, pd.Timestamp]:
    t_ref = utc_timestamp(reference_time)
    return t_ref, t_ref - pd.Timedelta(days=20), t_ref - pd.Timedelta(days=10)


def timestamp_ns(timestamp: pd.Timestamp) -> int:
    timestamp = pd.Timestamp(timestamp)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    else:
        timestamp = timestamp.tz_convert("UTC")
    return int(timestamp.value)


def timestamp_from_ns(timestamp_ns: int) -> pd.Timestamp:
    return pd.to_datetime(timestamp_ns, unit="ns", utc=True)


def required_fit_instruments() -> tuple[str, ...]:
    return (TARGET_INSTRUMENT, *REFERENCE_INSTRUMENTS.values())


def lookahead_labels() -> dict[float, str]:
    return {
        seconds: f"{seconds:g}".replace(".", "p") + "s"
        for seconds in FIT_LOOKAHEAD_SECONDS
    }


def build_reference_signals(
    name: str,
    traded: str,
    instrument: str,
    *,
    include_midpoint: bool,
) -> tuple[list[Signal], list[Signal], dict[str, str], dict[str, FitSignal]]:
    signal_families = []
    if include_midpoint:
        signal_families.append(get_midpoint_signal(instrument))
    signal_families.extend(
        [
            get_pfn_signals(instrument, notionals=PFN_NOTIONALS),
            get_pfrq_signals(
                instrument,
                max_depth_bps=25,
                max_levels=PFRQ_MAX_LEVELS,
                max_size=PFRQ_MAX_SIZE,
            ),
            get_event_weighted_ema_trade_price_signals(instrument, lengths=TRADE_EMA_LENGTHS),
            get_relative_price_signals_static_ratio(
                traded,
                instrument,
                traded_size=RELATIVE_NOTIONALS,
                ref_size=RELATIVE_NOTIONALS,
                ema_length=RELATIVE_EMA_LENGTHS,
            ),
        ]
    )

    fit_signals = [fit_signal for family in signal_families for fit_signal in family]
    output_signals = [fit_signal.get_signal() for fit_signal in fit_signals]
    labels = {
        signal.id: short_family_label(name, fit_signal.name, instrument)
        for fit_signal, signal in zip(fit_signals, output_signals, strict=True)
    }
    if include_midpoint:
        labels[output_signals[0].id] = f"{name}_midpoint"
    fit_signals_by_label = {
        labels[signal.id]: fit_signal
        for fit_signal, signal in zip(fit_signals, output_signals, strict=True)
    }
    return output_signals, output_signals, labels, fit_signals_by_label


def build_sampling_spec(
    *,
    fit_start: pd.Timestamp,
    fit_end: pd.Timestamp,
    output_path: Path,
) -> tuple[SignalSamplingSpec, dict[str, str], dict[str, Signal], dict[str, FitSignal]]:
    baseline_fit_signal = SpreadFilteredMidpointFitSignal(TARGET_INSTRUMENT)
    baseline_signal = baseline_fit_signal.get_signal()
    baseline_label = f"{FIT_INSTRUMENT_NAME}_midpoint"

    labels_by_seconds = lookahead_labels()
    lookaheads = []
    lookahead_column_labels = {}
    for seconds, label in labels_by_seconds.items():
        lookahead = TimeLookahead(baseline_signal, seconds=seconds)
        lookaheads.append(lookahead)
        lookahead_column_labels[lookahead.id] = f"{baseline_label}_lookahead_{label}"

    signals = [baseline_signal]
    output_signals = [baseline_signal]
    labels = {baseline_signal.id: baseline_label, **lookahead_column_labels}
    signals_by_label = {baseline_label: baseline_signal}
    fit_signals_by_label = {baseline_label: baseline_fit_signal}

    for ref_name, instrument in REFERENCE_INSTRUMENTS.items():
        (
            instrument_signals,
            instrument_output_signals,
            instrument_labels,
            instrument_fit_signals_by_label,
        ) = build_reference_signals(
            ref_name,
            TARGET_INSTRUMENT,
            instrument,
            include_midpoint=True,
        )
        signals.extend(instrument_signals)
        output_signals.extend(instrument_output_signals)
        labels.update(instrument_labels)
        fit_signals_by_label.update(instrument_fit_signals_by_label)
        signals_by_label.update(
            {instrument_labels[signal.id]: signal for signal in instrument_output_signals}
        )

    samplers = [BookSampler(instrument=TARGET_INSTRUMENT, bbo_price_only=True)]
    for instrument in REFERENCE_INSTRUMENTS.values():
        samplers.extend(
            [
                BookSampler(instrument=instrument, bbo_price_only=True),
                TradeSampler(instrument=instrument),
            ]
        )

    spec = SignalSamplingSpec(
        name="kuru_xaut0usdc_valuation_fit",
        signals=signals,
        output_signals=output_signals,
        lookaheads=lookaheads,
        samplers=samplers,
        start_ts=signal_sampling_timestamp(fit_start),
        end_ts=signal_sampling_timestamp(fit_end),
        output_path=output_path,
        output_format="csv",
    )
    return spec, labels, signals_by_label, fit_signals_by_label


def build_fitted_valuation(
    fit_result: Mapping[str, object],
    *,
    feature_columns: Sequence[str],
    feature_specs: Mapping[str, object],
    signals_by_label: Mapping[str, Signal],
    target_source_col: str,
) -> LinearCombination:
    predicted_change = fitted_delta_signal(
        fit_result,
        feature_columns=feature_columns,
        feature_specs=feature_specs,
        signals_by_label=signals_by_label,
    )
    valuation_base = signals_by_label[target_source_col]
    valuation_terms: dict[str, list[object]] = {valuation_base.id: [1.0, valuation_base]}

    if isinstance(predicted_change, LinearCombination):
        predicted_terms = zip(predicted_change.weights, predicted_change.signals, strict=True)
    elif predicted_change.name == "Constant" and predicted_change.params.get("value") == 0.0:
        predicted_terms = []
    else:
        predicted_terms = [(1.0, predicted_change)]

    for weight, signal in predicted_terms:
        current_weight, _signal = valuation_terms.get(signal.id, [0.0, signal])
        valuation_terms[signal.id] = [float(current_weight) + float(weight), signal]

    valuation_weights = []
    valuation_signals = []
    for weight, signal in valuation_terms.values():
        if float(weight) == 0.0:
            continue
        valuation_weights.append(float(weight))
        valuation_signals.append(signal)
    if not valuation_weights:
        valuation_weights = [0.0]
        valuation_signals = [valuation_base]
    return LinearCombination(weights=valuation_weights, signals=valuation_signals)


def unique_signals(signals: Sequence[Signal]) -> list[Signal]:
    unique: dict[str, Signal] = {}
    for signal in signals:
        unique.setdefault(signal.id, signal)
    return list(unique.values())


def build_valuation_invalidity_spec(
    valuations_by_seconds: Mapping[float, Signal],
    *,
    fit_start: pd.Timestamp,
    fit_end: pd.Timestamp,
    output_path: Path,
) -> SignalSamplingSpec:
    valuations = unique_signals(list(valuations_by_seconds.values()))
    return SignalSamplingSpec(
        name="kuru_xaut0usdc_valuation_invalidity",
        signals=valuations,
        output_signals=valuations,
        samplers=[ClockSampler(interval_ms=VALUATION_INVALIDITY_CLOCK_MS)],
        start_ts=signal_sampling_timestamp(fit_start),
        end_ts=signal_sampling_timestamp(fit_end),
        output_path=output_path,
        output_format="csv",
    )


def summarize_valuation_invalidity(
    sampling_path: Path,
    valuations_by_seconds: Mapping[float, Signal],
    labels_by_seconds: Mapping[float, str],
) -> pd.DataFrame:
    frame = pd.read_csv(sampling_path)
    if frame.empty:
        raise RuntimeError(f"valuation invalidity sampling produced no rows: {sampling_path}")

    rows = []
    for seconds in FIT_LOOKAHEAD_SECONDS:
        valuation = valuations_by_seconds[seconds]
        if valuation.id not in frame.columns:
            raise RuntimeError(
                "valuation invalidity sampling is missing column "
                f"{valuation.id!r} for lookahead {labels_by_seconds[seconds]}"
            )
        invalid_rows = int(frame[valuation.id].isna().sum())
        total_rows = int(len(frame))
        rows.append(
            {
                "lookahead_seconds": seconds,
                "lookahead_label": labels_by_seconds[seconds],
                "valuation_id": valuation.id,
                "rows": total_rows,
                "invalid_rows": invalid_rows,
                "invalid_fraction": invalid_rows / total_rows,
            }
        )
    return pd.DataFrame(rows)


def print_valuation_invalidity(invalidity_summary: pd.DataFrame) -> None:
    for row in invalidity_summary.itertuples(index=False):
        print(
            f"valuation_invalidity[{row.lookahead_label}]="
            f"{row.invalid_fraction:.6f} ({row.invalid_fraction:.2%}) "
            f"invalid_rows={row.invalid_rows} rows={row.rows}"
        )


def select_data_available_fit_window(
    args: argparse.Namespace,
    *,
    requested_start: pd.Timestamp,
    requested_end: pd.Timestamp,
    output_dir: Path,
) -> AvailabilityWindow:
    requested_start_ns = timestamp_ns(requested_start)
    requested_end_ns = timestamp_ns(requested_end)
    min_duration_ns = int(float(args.min_availability_days) * NS_PER_DAY)
    instruments = required_fit_instruments()

    if args.skip_availability_check:
        return AvailabilityWindow(
            requested_start_ns=requested_start_ns,
            requested_end_ns=requested_end_ns,
            start_ns=requested_start_ns,
            end_ns=requested_end_ns,
            common_intervals=((requested_start_ns, requested_end_ns),),
            instruments=(),
        )

    if args.local_market_data_root:
        catalog_root = args.availability_catalog_root or (
            Path(args.local_market_data_root).expanduser().parent / "algo-mm-catalog"
        )
    else:
        deploy_dir = find_deploy_dir(REPO_ROOT)
        remote_sampling = RemoteHistoricalResearchClient(
            RemoteHistoricalResearchConfig.from_deployment_files(
                deploy_dir / "production-host.json",
                deploy_dir / "production-services.json",
            )
        )
        catalog_root = copy_remote_manifests_to_local_catalog(
            remote_config=remote_sampling.config,
            instruments=instruments,
            start=signal_sampling_timestamp(requested_start),
            end=signal_sampling_timestamp(requested_end),
            output_dir=output_dir,
            refresh_manifests=not args.no_refresh_manifest and not args.no_prefetch,
        )

    print(f"availability_catalog_root={catalog_root}")
    return select_available_window(
        catalog_root=catalog_root,
        instruments=instruments,
        start_ns=requested_start_ns,
        end_ns=requested_end_ns,
        min_duration_ns=min_duration_ns,
    )


def run_sampling(
    args: argparse.Namespace,
    spec: SignalSamplingSpec,
    *,
    output_path: Path,
    allow_skip_sampling: bool = True,
    force_refresh: bool = False,
) -> None:
    if allow_skip_sampling and args.skip_sampling:
        if force_refresh:
            raise RuntimeError("--skip-sampling requested but the sampling spec changed")
        if not output_path.exists():
            raise FileNotFoundError(f"--skip-sampling requested but {output_path} does not exist")
        print(f"using_existing_sampling={output_path}")
        return
    if output_path.exists() and not (args.refresh_sampling or force_refresh):
        print(f"using_existing_sampling={output_path}")
        return

    if args.local_market_data_root:
        print(f"local_market_data_root={args.local_market_data_root}")
        SignalSampling.run(
            spec,
            env={"MARKET_DATA_ROOT": args.local_market_data_root},
        )
        return

    deploy_dir = find_deploy_dir(REPO_ROOT)
    remote_sampling = RemoteHistoricalResearchClient(
        RemoteHistoricalResearchConfig.from_deployment_files(
            deploy_dir / "production-host.json",
            deploy_dir / "production-services.json",
        )
    )
    print(f"remote_host={remote_sampling.config.ssh_target}")
    print(f"remote_market_data_root={remote_sampling.config.market_data_root}")
    remote_sampling.sample_signals(
        spec,
        output_path=output_path,
        prefetch=not args.no_prefetch,
        refresh_manifest=not args.no_refresh_manifest,
    )


def write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{json.dumps(payload, indent=2, sort_keys=True)}\n", encoding="utf-8")


def existing_json(path: Path) -> object | None:
    if not path.exists():
        return None
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Fit a KURU1.XAUT0USDC valuation from OKX and Binance XAU/XAUT references."
    )
    parser.add_argument(
        "--reference-time",
        help=(
            "UTC timestamp to use as T. "
            f"Defaults to the fixed reference time {DEFAULT_REFERENCE_TIME}."
        ),
    )
    parser.add_argument(
        "--today",
        help=(
            "Compatibility alias for --reference-time. Date-only values still resolve "
            "to UTC midnight."
        ),
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=REPO_ROOT / "target" / "valuations" / "kuru_xaut0usdc",
    )
    parser.add_argument("--sampling-path", type=Path)
    parser.add_argument("--valuation-path", type=Path)
    parser.add_argument("--refresh-sampling", action="store_true")
    parser.add_argument("--skip-sampling", action="store_true")
    parser.add_argument("--skip-availability-check", action="store_true")
    parser.add_argument(
        "--availability-catalog-root",
        type=Path,
        help="Catalog root to use for local availability checks.",
    )
    parser.add_argument(
        "--min-availability-days",
        type=float,
        default=DEFAULT_MIN_AVAILABILITY_DAYS,
        help="Minimum shared data-availability window required for fitting.",
    )
    parser.add_argument(
        "--local-market-data-root",
        type=Path,
        help="Run signal_sampling locally against this market-data root instead of remote sampling.",
    )
    parser.add_argument("--no-prefetch", action="store_true")
    parser.add_argument("--no-refresh-manifest", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    output_dir = args.output_dir.expanduser()
    output_dir.mkdir(parents=True, exist_ok=True)

    reference_time_arg = args.reference_time or args.today
    t_ref, fit_start, fit_end = fit_window(reference_time_arg)
    sampling_path = (args.sampling_path or output_dir / "fit_sampling.csv").expanduser()
    valuation_path = (
        args.valuation_path or output_dir / "kuru_xaut0usdc_valuation.json"
    ).expanduser()
    spec_path = output_dir / "sampling_spec.json"
    labels_path = output_dir / "column_labels.json"
    invalidity_sampling_path = output_dir / "valuation_invalidity_sampling.csv"
    invalidity_spec_path = output_dir / "valuation_invalidity_spec.json"
    invalidity_summary_path = output_dir / "valuation_invalidity.csv"
    availability_path = output_dir / "availability_window.json"

    requested_fit_start = fit_start
    requested_fit_end = fit_end
    availability_window = select_data_available_fit_window(
        args,
        requested_start=requested_fit_start,
        requested_end=requested_fit_end,
        output_dir=output_dir,
    )
    write_json(availability_path, availability_window.to_dict())
    fit_start = timestamp_from_ns(availability_window.start_ns)
    fit_end = timestamp_from_ns(availability_window.end_ns)

    spec, column_labels, signals_by_label, fit_signals_by_label = build_sampling_spec(
        fit_start=fit_start,
        fit_end=fit_end,
        output_path=sampling_path,
    )
    spec_payload = spec.to_dict()
    sampling_spec_changed = existing_json(spec_path) != spec_payload
    write_json(spec_path, spec_payload)
    write_json(labels_path, column_labels)

    print(f"T_utc_reference={t_ref.isoformat()}")
    print(f"requested_fit_start={requested_fit_start.isoformat()}")
    print(f"requested_fit_end={requested_fit_end.isoformat()}")
    print(f"fit_start={fit_start.isoformat()}")
    print(f"fit_end={fit_end.isoformat()}")
    print(f"fit_window_adjusted_for_availability={availability_window.adjusted}")
    print(f"target_instrument={TARGET_INSTRUMENT}")
    print(f"reference_instruments={REFERENCE_INSTRUMENTS}")
    print(f"sampling_path={sampling_path}")
    print(f"valuation_path={valuation_path}")
    print(f"spec_path={spec_path}")
    print(f"availability_path={availability_path}")

    before = time.perf_counter()
    run_sampling(
        args,
        spec,
        output_path=sampling_path,
        force_refresh=sampling_spec_changed,
    )
    print(f"sampling_elapsed_seconds={time.perf_counter() - before:.3f}")

    raw_df = read_labeled_sample_table(sampling_path, column_labels)
    signal_columns = [col for col in signals_by_label if col in raw_df.columns]
    signal_quality = (
        raw_df[signal_columns]
        .isna()
        .agg(["sum", "mean"])
        .T.rename(columns={"sum": "invalid_rows", "mean": "invalid_fraction"})
    )
    signal_quality["dropped_for_fit"] = (
        signal_quality["invalid_fraction"] > MAX_SIGNAL_INVALID_FRACTION
    )
    fit_signal_columns = signal_quality.index[~signal_quality["dropped_for_fit"]].tolist()
    df = raw_df.dropna(subset=fit_signal_columns).copy()

    labels_by_seconds = lookahead_labels()
    selected_seconds = FIT_LOOKAHEAD_SECONDS[STRATEGY_FIT_INDEX]
    target_columns = build_target_columns(
        FIT_INSTRUMENT_NAME,
        labels_by_seconds,
        selected_seconds=selected_seconds,
    )
    model_df, target_row_counts = add_price_change_targets(df, target_columns)
    regression_data = build_regression_features(
        model_df,
        signal_columns=fit_signal_columns,
        target_cols=target_columns.target_cols,
        target_source_col=target_columns.source_col,
        signals_by_label=signals_by_label,
        fit_signals_by_label=fit_signals_by_label,
    )
    fit_results = fit_target_horizons(
        regression_data.dataframe,
        feature_columns=regression_data.feature_columns,
        target_cols_by_horizon=target_columns.target_cols_by_horizon,
        fit_lookahead_labels=labels_by_seconds,
        fit_lookahead_seconds=FIT_LOOKAHEAD_SECONDS,
    )

    selected_result = fit_results[selected_seconds]
    valuations_by_seconds = {
        seconds: build_fitted_valuation(
            fit_results[seconds],
            feature_columns=regression_data.feature_columns,
            feature_specs=regression_data.feature_specs,
            signals_by_label=signals_by_label,
            target_source_col=target_columns.source_col,
        )
        for seconds in FIT_LOOKAHEAD_SECONDS
    }
    valuation = valuations_by_seconds[selected_seconds]
    metadata = {
        "target_instrument": TARGET_INSTRUMENT,
        "reference_instruments": REFERENCE_INSTRUMENTS,
        "t_utc_reference": t_ref.isoformat(),
        "requested_fit_start": requested_fit_start.isoformat(),
        "requested_fit_end": requested_fit_end.isoformat(),
        "fit_start": fit_start.isoformat(),
        "fit_end": fit_end.isoformat(),
        "strategy_fit_index": STRATEGY_FIT_INDEX,
        "strategy_fit_lookahead_seconds": selected_seconds,
        "strategy_fit_lookahead_label": labels_by_seconds[selected_seconds],
        "raw_rows": int(len(raw_df)),
        "fit_rows": int(len(df)),
        "feature_columns": list(regression_data.feature_columns),
        "script": str(Path(__file__).resolve().relative_to(REPO_ROOT)),
    }
    signal_quality.to_csv(output_dir / "signal_quality.csv")
    target_row_counts.to_csv(output_dir / "target_row_counts.csv", index=False)
    fit_results_summary_frame(fit_results).to_csv(output_dir / "fit_results.csv", index=False)
    fit_feature_summary_frame(selected_result, regression_data.feature_columns).to_csv(
        output_dir / "selected_fit_features.csv",
        index=False,
    )

    invalidity_spec = build_valuation_invalidity_spec(
        valuations_by_seconds,
        fit_start=fit_start,
        fit_end=fit_end,
        output_path=invalidity_sampling_path,
    )
    write_json(invalidity_spec_path, invalidity_spec.to_dict())
    print(f"valuation_invalidity_sampling_path={invalidity_sampling_path}")
    print(f"valuation_invalidity_spec_path={invalidity_spec_path}")
    before = time.perf_counter()
    run_sampling(
        args,
        invalidity_spec,
        output_path=invalidity_sampling_path,
        allow_skip_sampling=False,
        force_refresh=True,
    )
    print(f"valuation_invalidity_sampling_elapsed_seconds={time.perf_counter() - before:.3f}")
    invalidity_summary = summarize_valuation_invalidity(
        invalidity_sampling_path,
        valuations_by_seconds,
        labels_by_seconds,
    )
    invalidity_summary.to_csv(invalidity_summary_path, index=False)
    print(f"valuation_invalidity_summary_path={invalidity_summary_path}")
    print_valuation_invalidity(invalidity_summary)
    selected_invalid_fraction = float(
        invalidity_summary.loc[
            invalidity_summary["lookahead_seconds"] == selected_seconds,
            "invalid_fraction",
        ].iloc[0]
    )
    if selected_invalid_fraction > MAX_SELECTED_VALUATION_INVALID_FRACTION:
        raise RuntimeError(
            "selected valuation invalid fraction "
            f"{selected_invalid_fraction:.2%} exceeds "
            f"{MAX_SELECTED_VALUATION_INVALID_FRACTION:.2%}"
        )

    save_signal(valuation_path, valuation, metadata=metadata)

    print(f"raw_rows={len(raw_df)}")
    print(f"fit_rows={len(df)}")
    print(f"features_used={len(regression_data.feature_columns)}")
    print(f"selected_horizon={labels_by_seconds[selected_seconds]}")
    print(f"selected_r2={selected_result['r2']:.6f}")
    print(f"saved_valuation={valuation_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
