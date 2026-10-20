from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
import json
from pathlib import Path
import shlex
import subprocess
import tempfile
from typing import Any, Callable, Sequence

from algo_trading.signal_sampling import SignalSamplingSpec, TradeSampler
from algo_trading.signal_sampling.historical_research import HistoricalResearchClient, HistoricalResearchConfig
from algo_trading.signals import TradeAttrImpulse

JsonObject = dict[str, Any]
Runner = Callable[[list[str]], object]
UTC = timezone.utc
HOUR_NS = 60 * 60 * 1_000_000_000
DAY_HOURS = 24
DEFAULT_CHANNEL = "default"


@dataclass(frozen=True)
class HourlyVolumeRow:
    instrument: str
    hour_start_ns: int
    hour_start: str
    trade_count: int
    base_volume: float
    notional_volume: float

    def to_dict(self, *, volume_decimals: int | None = None) -> JsonObject:
        return {
            "instrument": self.instrument,
            "hour_start_ns": self.hour_start_ns,
            "hour_start": self.hour_start,
            "trade_count": self.trade_count,
            "base_volume": rounded_volume(self.base_volume, volume_decimals),
            "notional_volume": rounded_volume(self.notional_volume, volume_decimals),
        }


@dataclass(frozen=True)
class InstrumentVolumeSummary:
    instrument: str
    trade_count: int
    base_volume: float
    notional_volume: float

    def to_dict(self, *, volume_decimals: int | None = None) -> JsonObject:
        return {
            "instrument": self.instrument,
            "trade_count": self.trade_count,
            "base_volume": rounded_volume(self.base_volume, volume_decimals),
            "notional_volume": rounded_volume(self.notional_volume, volume_decimals),
        }


@dataclass(frozen=True)
class DailyHourlyVolumeResult:
    date: date
    start_ns: int
    end_ns: int
    instruments: tuple[str, ...]
    rows: tuple[HourlyVolumeRow, ...]

    @property
    def daily(self) -> tuple[InstrumentVolumeSummary, ...]:
        summaries = []
        for instrument in self.instruments:
            rows = [row for row in self.rows if row.instrument == instrument]
            summaries.append(
                InstrumentVolumeSummary(
                    instrument=instrument,
                    trade_count=sum(row.trade_count for row in rows),
                    base_volume=sum(row.base_volume for row in rows),
                    notional_volume=sum(row.notional_volume for row in rows),
                )
            )
        return tuple(summaries)

    def to_dict(self, *, volume_decimals: int | None = None) -> JsonObject:
        return {
            "date": self.date.isoformat(),
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "start": ns_to_iso(self.start_ns),
            "end": ns_to_iso(self.end_ns),
            "instrument_count": len(self.instruments),
            "instruments": list(self.instruments),
            "daily": [
                summary.to_dict(volume_decimals=volume_decimals)
                for summary in self.daily
            ],
            "hourly": [
                row.to_dict(volume_decimals=volume_decimals) for row in self.rows
            ],
        }


def compute_daily_hourly_volume(
    *,
    day: date,
    instruments: Sequence[str] | None = None,
    market_data_root: str | Path,
    catalog_root: str | Path | None = None,
    remote: str | None = None,
    data_prefix: str = "market-data/v1",
    catalog_prefix: str = "catalog/v1",
    market_data_config_path: str | Path | None = None,
    signal_sampling_binary_path: str | Path | Sequence[str | Path] | None = None,
    fetch: bool = False,
    refresh_manifest: bool = False,
    fetch_runner: Runner | None = None,
) -> DailyHourlyVolumeResult:
    market_data_root = Path(market_data_root)
    catalog_root_path = Path(catalog_root) if catalog_root is not None else None
    selected_instruments = tuple(
        normalize_instrument(instrument)
        for instrument in (
            instruments
            if instruments
            else discover_instruments(catalog_root_path, day, channel=DEFAULT_CHANNEL)
        )
    )
    if not selected_instruments:
        raise ValueError(
            "no instruments provided or discovered; pass --instrument or --catalog-root"
        )

    start_ns = day_start_ns(day)
    end_ns = start_ns + DAY_HOURS * HOUR_NS
    client = HistoricalResearchClient(
        HistoricalResearchConfig(
            market_data_root=market_data_root,
            catalog_root=catalog_root_path or market_data_root.parent / "algo-mm-catalog",
            remote=remote,
            data_prefix=data_prefix,
            catalog_prefix=catalog_prefix,
            market_data_config_path=market_data_config_path,
            signal_sampling_binary_path=signal_sampling_binary_path,
        )
    )

    rows: list[HourlyVolumeRow] = []
    with tempfile.TemporaryDirectory(prefix="algo-mm-hourly-volume-") as tmpdir:
        tmpdir_path = Path(tmpdir)
        for instrument in selected_instruments:
            output_path = tmpdir_path / f"{safe_name(instrument)}.csv"
            spec = volume_signal_sampling_spec(
                instrument=instrument,
                start_ns=start_ns,
                end_ns=end_ns,
                output_path=output_path,
            )
            client.sample_signals(
                spec,
                output_path=output_path,
                fetch=fetch,
                refresh_manifest=refresh_manifest,
                fetch_runner=fetch_runner,
            )
            rows.extend(
                aggregate_sampling_csv(
                    output_path,
                    instrument=instrument,
                    day=day,
                    start_ns=start_ns,
                )
            )

    return DailyHourlyVolumeResult(
        date=day,
        start_ns=start_ns,
        end_ns=end_ns,
        instruments=selected_instruments,
        rows=tuple(rows),
    )


def volume_signal_sampling_spec(
    *,
    instrument: str,
    start_ns: int,
    end_ns: int,
    output_path: str | Path,
) -> SignalSamplingSpec:
    trade_quantity = TradeAttrImpulse(instrument, "quantity")
    trade_price = TradeAttrImpulse(instrument, "price")
    return SignalSamplingSpec(
        signals=[trade_quantity, trade_price],
        output_signals=[trade_quantity, trade_price],
        samplers=[TradeSampler(instrument, intra_packet=True)],
        start_ts=start_ns,
        end_ts=end_ns,
        output_path=output_path,
        output_format="csv",
    )


def aggregate_sampling_csv(
    path: str | Path,
    *,
    instrument: str,
    day: date,
    start_ns: int,
) -> list[HourlyVolumeRow]:
    buckets = [
        {"trade_count": 0, "base_volume": 0.0, "notional_volume": 0.0}
        for _ in range(DAY_HOURS)
    ]
    with Path(path).open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            timestamp_raw = row.get("timestamp")
            quantity_raw = row.get("trade_quantity")
            price_raw = row.get("trade_price")
            if not timestamp_raw or not quantity_raw:
                continue
            timestamp_ns = int(timestamp_raw)
            bucket_index = (timestamp_ns - start_ns) // HOUR_NS
            if bucket_index < 0 or bucket_index >= DAY_HOURS:
                continue
            quantity = float(quantity_raw)
            price = float(price_raw) if price_raw else 0.0
            bucket = buckets[int(bucket_index)]
            bucket["trade_count"] += 1
            bucket["base_volume"] += quantity
            bucket["notional_volume"] += quantity * price

    return [
        HourlyVolumeRow(
            instrument=instrument,
            hour_start_ns=start_ns + hour * HOUR_NS,
            hour_start=hour_start_iso(day, hour),
            trade_count=int(bucket["trade_count"]),
            base_volume=float(bucket["base_volume"]),
            notional_volume=float(bucket["notional_volume"]),
        )
        for hour, bucket in enumerate(buckets)
    ]


def discover_instruments(
    catalog_root: Path | None,
    day: date,
    *,
    channel: str,
) -> list[str]:
    if catalog_root is None:
        return []
    date_text = day.isoformat()
    instruments: list[str] = []
    for manifest_path in sorted(catalog_root.glob(f"*/*/{channel}/{date_text}/manifest.json")):
        try:
            with manifest_path.open(encoding="utf-8") as handle:
                manifest = json.load(handle)
        except (OSError, json.JSONDecodeError):
            continue
        instrument_id = manifest.get("instrument_id")
        if isinstance(instrument_id, str) and instrument_id:
            instruments.append(normalize_instrument(instrument_id))
            continue
        parts = manifest_path.parts
        if len(parts) >= 5:
            instruments.append(normalize_instrument(f"{parts[-5]}.{parts[-4]}"))
    return sorted(dict.fromkeys(instruments))


def render_csv(result: DailyHourlyVolumeResult, *, volume_decimals: int | None) -> str:
    lines = [
        "date,hour_start,hour_start_ns,instrument,trade_count,base_volume,notional_volume"
    ]
    for row in result.rows:
        lines.append(
            ",".join(
                [
                    result.date.isoformat(),
                    row.hour_start,
                    str(row.hour_start_ns),
                    row.instrument,
                    str(row.trade_count),
                    float_to_text(row.base_volume, volume_decimals=volume_decimals),
                    float_to_text(row.notional_volume, volume_decimals=volume_decimals),
                ]
            )
        )
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    args = arg_parser().parse_args(argv)
    day = parse_date_arg(args.date)
    if args.remote_host:
        return run_remote(args, day)

    result = compute_daily_hourly_volume(
        day=day,
        instruments=args.instrument,
        market_data_root=args.market_data_root,
        catalog_root=args.catalog_root,
        remote=args.remote,
        data_prefix=args.data_prefix,
        catalog_prefix=args.catalog_prefix,
        market_data_config_path=args.market_data_config,
        signal_sampling_binary_path=args.signal_sampling_binary,
        fetch=args.fetch,
        refresh_manifest=args.refresh_manifest,
    )
    output = (
        render_csv(result, volume_decimals=args.volume_decimals)
        if args.format == "csv"
        else f"{json.dumps(result.to_dict(volume_decimals=args.volume_decimals), indent=2, sort_keys=True)}\n"
    )
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(output, encoding="utf-8")
    else:
        print(output, end="")
    return 0


def arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hourly-volume",
        description=(
            "Compute hourly trade volume for a UTC day by running SignalSampling "
            "over TradeAttrImpulse price/quantity signals."
        ),
    )
    parser.add_argument(
        "--date",
        help="UTC date to compute, YYYY-MM-DD. Defaults to yesterday UTC.",
    )
    parser.add_argument(
        "--instrument",
        action="append",
        help=(
            "instrument to compute, e.g. COINBASE.MONUSD. Repeat for multiple; "
            "if omitted, instruments are discovered from catalog manifests."
        ),
    )
    parser.add_argument(
        "--market-data-root",
        default=default_market_data_root(),
        help="local market data root used by signal_sampling",
    )
    parser.add_argument(
        "--catalog-root",
        default=default_catalog_root(),
        help="catalog root used for instrument discovery and optional prefetch",
    )
    parser.add_argument("--remote", help="rclone remote, e.g. hetzner:algo-trading")
    parser.add_argument("--data-prefix", default="market-data/v1")
    parser.add_argument("--catalog-prefix", default="catalog/v1")
    parser.add_argument(
        "--market-data-config",
        help="optional market data config path passed through to signal_sampling",
    )
    parser.add_argument(
        "--signal-sampling-binary",
        help="optional signal_sampling binary path; defaults to the repo build path",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="prefetch required market-data partitions before running signal_sampling",
    )
    parser.add_argument(
        "--refresh-manifest",
        action="store_true",
        help="refresh object-store manifests during prefetch",
    )
    parser.add_argument("--output", help="write results to this file instead of stdout")
    parser.add_argument("--format", choices=["json", "csv"], default="json")
    parser.add_argument(
        "--volume-decimals",
        type=int,
        default=0,
        help="decimal places for printed base_volume and notional_volume; use -1 for unrounded",
    )
    parser.add_argument(
        "--remote-host",
        help="SSH host on which to run the volume job, e.g. hetzner",
    )
    parser.add_argument(
        "--remote-user",
        help="optional SSH user. Omit this when --remote-host is an SSH alias.",
    )
    parser.add_argument(
        "--remote-repo-path",
        default="/srv/algo-mm",
        help="repo path on the remote host",
    )
    parser.add_argument(
        "--remote-python-bin",
        default="python3",
        help="Python executable to use on the remote host",
    )
    parser.add_argument(
        "--remote-signal-sampling-binary",
        default="target/release/signal_sampling",
        help="signal_sampling command/path to use on the remote host",
    )
    parser.add_argument(
        "--remote-market-data-root",
        help="remote market data root. Defaults to --market-data-root.",
    )
    parser.add_argument(
        "--remote-catalog-root",
        help="remote catalog root. Defaults to --catalog-root.",
    )
    parser.add_argument(
        "--ssh-arg",
        action="append",
        default=[],
        help="extra argument passed to ssh; may be repeated",
    )
    return parser


def run_remote(args: argparse.Namespace, day: date) -> int:
    command = remote_hourly_volume_command(args, day)
    result = subprocess.run(command, text=True, capture_output=True, check=False)
    if result.returncode != 0:
        if result.stdout:
            print(result.stdout, end="")
        if result.stderr:
            import sys

            print(result.stderr, end="", file=sys.stderr)
        return result.returncode
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(result.stdout, encoding="utf-8")
    else:
        print(result.stdout, end="")
    return 0


def remote_hourly_volume_command(args: argparse.Namespace, day: date) -> list[str]:
    target = str(args.remote_host)
    if args.remote_user:
        target = f"{args.remote_user}@{target}"
    remote_args = [
        str(args.remote_python_bin),
        "scripts/market_data/hourly_volume.py",
        "--date",
        day.isoformat(),
        "--market-data-root",
        str(args.remote_market_data_root or args.market_data_root),
        "--catalog-root",
        str(args.remote_catalog_root or args.catalog_root),
        "--signal-sampling-binary",
        str(args.remote_signal_sampling_binary),
        "--format",
        str(args.format),
        "--volume-decimals",
        str(args.volume_decimals),
    ]
    for instrument in args.instrument or []:
        remote_args.extend(["--instrument", instrument])
    if args.remote:
        remote_args.extend(["--remote", args.remote])
    if args.data_prefix != "market-data/v1":
        remote_args.extend(["--data-prefix", args.data_prefix])
    if args.catalog_prefix != "catalog/v1":
        remote_args.extend(["--catalog-prefix", args.catalog_prefix])
    if args.market_data_config:
        remote_args.extend(["--market-data-config", args.market_data_config])
    if args.fetch:
        remote_args.append("--fetch")
    if args.refresh_manifest:
        remote_args.append("--refresh-manifest")

    remote_command = " ".join(
        [
            "cd",
            shlex.quote(str(args.remote_repo_path)),
            "&&",
            "PYTHONPATH=src",
            *[shlex.quote(str(part)) for part in remote_args],
        ]
    )
    return ["ssh", *args.ssh_arg, target, remote_command]


def parse_date_arg(value: str | None) -> date:
    if value is None:
        return datetime.now(UTC).date() - timedelta(days=1)
    return date.fromisoformat(value)


def day_start_ns(day: date) -> int:
    return int(datetime.combine(day, time.min, tzinfo=UTC).timestamp() * 1_000_000_000)


def ns_to_iso(timestamp_ns: int) -> str:
    dt = datetime.fromtimestamp(timestamp_ns / 1_000_000_000, UTC)
    return dt.isoformat().replace("+00:00", "Z")


def hour_start_iso(day: date, hour: int) -> str:
    return ns_to_iso(day_start_ns(day) + hour * HOUR_NS)


def normalize_instrument(value: str) -> str:
    value = value.strip().upper()
    if "." not in value:
        raise ValueError(f"instrument must include exchange prefix: {value}")
    return value


def safe_name(value: str) -> str:
    return "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in value)


def rounded_volume(value: float, volume_decimals: int | None) -> float | int:
    if volume_decimals is None or volume_decimals < 0:
        return value
    rounded = round(value, volume_decimals)
    if volume_decimals == 0:
        return int(rounded)
    return rounded


def float_to_text(value: float, *, volume_decimals: int | None) -> str:
    rounded = rounded_volume(value, volume_decimals)
    if isinstance(rounded, int):
        return str(rounded)
    if volume_decimals is not None and volume_decimals >= 0:
        return f"{rounded:.{volume_decimals}f}"
    return f"{rounded:.12g}"


def default_market_data_root() -> str:
    import os

    return os.environ.get("MARKET_DATA_ROOT", "/data/market_data")


def default_catalog_root() -> str:
    import os

    return os.environ.get("CATALOG_ROOT", "/data/algo-mm-catalog")


if __name__ == "__main__":
    raise SystemExit(main())
