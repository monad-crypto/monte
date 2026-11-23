from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
from dataclasses import dataclass
from datetime import date
import json
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
from typing import Any, Mapping, Sequence

from algo_trading.signal_sampling import EndSampler, SignalSamplingSpec
from algo_trading.signal_sampling.historical_research import HistoricalResearchClient, HistoricalResearchConfig
from algo_trading.market_stats.hourly_volume import (
    DAY_HOURS,
    DEFAULT_CHANNEL,
    HOUR_NS,
    Runner,
    day_start_ns,
    default_catalog_root,
    default_market_data_root,
    discover_instruments,
    float_to_text,
    normalize_instrument,
    parse_date_arg,
    safe_name,
)
from algo_trading.signals import (
    Aggregate,
    BookField,
    Expression,
    MarketDataCounter,
    PriceForNotional,
    Signal,
    TimeClock,
    TradePacketAccumulatorImpulse,
)

JsonObject = dict[str, Any]
DEFAULT_SAMPLE_INTERVAL_MS = 60_000
# Replay starts this long before each hour, so its first clock sample has a
# book; a fresh replay has none until data arrives.
DEFAULT_WARMUP_SECONDS = 900
# One segment window, fetched before the first replay so it can seed its book.
SEED_WINDOW_NS = 900 * 1_000_000_000
DEFAULT_JOBS = 4
TARGET_NOTIONALS = (100, 1_000, 10_000, 25_000, 50_000, 100_000)
SPREAD_BPS_EXPRESSION = "(s1-s0)/((s1+s0)/2)*10000"
MIDPOINT_EXPRESSION = "(s0+s1)/2"
# Enough of signal_sampling's stderr to show the error and the file it names.
FAILURE_DETAIL_CHARS = 2_000


@dataclass(frozen=True)
class HourlyMarketStatsRow:
    instrument: str
    date: date
    hour: int
    trade_count: int
    base_volume: float
    notional: float
    buy_notional: float
    sell_notional: float
    avg_bbo_spread_bps: float | None
    spread_bps_100: float | None
    spread_bps_1000: float | None
    spread_bps_10000: float | None
    spread_bps_25000: float | None
    spread_bps_50000: float | None
    spread_bps_100000: float | None
    start_price: float | None
    min_trade_price: float | None
    max_trade_price: float | None
    packet_count: int
    update_count: int

    def to_dict(
        self,
        *,
        volume_decimals: int | None = None,
        spread_decimals: int | None = None,
        bps_decimals: int | None = None,
        price_decimals: int | None = None,
    ) -> JsonObject:
        return {
            "instrument": self.instrument,
            "date": self.date.isoformat(),
            "hour": self.hour,
            "trade_count": self.trade_count,
            "base_volume": rounded_optional(self.base_volume, volume_decimals),
            "notional": rounded_optional(self.notional, volume_decimals),
            "buy_notional": rounded_optional(self.buy_notional, volume_decimals),
            "sell_notional": rounded_optional(self.sell_notional, volume_decimals),
            "avg_bbo_spread_bps": rounded_optional(
                self.avg_bbo_spread_bps, bps_decimals
            ),
            "spread_bps_100": rounded_optional(self.spread_bps_100, bps_decimals),
            "spread_bps_1000": rounded_optional(self.spread_bps_1000, bps_decimals),
            "spread_bps_10000": rounded_optional(self.spread_bps_10000, bps_decimals),
            "spread_bps_25000": rounded_optional(self.spread_bps_25000, bps_decimals),
            "spread_bps_50000": rounded_optional(self.spread_bps_50000, bps_decimals),
            "spread_bps_100000": rounded_optional(
                self.spread_bps_100000, bps_decimals
            ),
            "start_price": rounded_optional(self.start_price, price_decimals),
            "min_trade_price": rounded_optional(self.min_trade_price, price_decimals),
            "max_trade_price": rounded_optional(self.max_trade_price, price_decimals),
            "packet_count": self.packet_count,
            "update_count": self.update_count,
        }


@dataclass(frozen=True)
class InstrumentStatsFailure:
    instrument: str
    error: str
    hour: int | None = None


@dataclass(frozen=True)
class DailyHourlyMarketStatsResult:
    date: date
    start_ns: int
    end_ns: int
    instruments: tuple[str, ...]
    rows: tuple[HourlyMarketStatsRow, ...]
    # Instrument-hours skipped under `keep_going`; their rows are absent.
    failures: tuple[InstrumentStatsFailure, ...] = ()

    def to_dict(
        self,
        *,
        volume_decimals: int | None = None,
        spread_decimals: int | None = None,
        bps_decimals: int | None = None,
        price_decimals: int | None = None,
    ) -> JsonObject:
        return {
            "date": self.date.isoformat(),
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "instrument_count": len(self.instruments),
            "instruments": list(self.instruments),
            "failures": [
                {"instrument": failure.instrument, "hour": failure.hour, "error": failure.error}
                for failure in self.failures
            ],
            "hourly": [
                row.to_dict(
                    volume_decimals=volume_decimals,
                    spread_decimals=spread_decimals,
                    bps_decimals=bps_decimals,
                    price_decimals=price_decimals,
                )
                for row in self.rows
            ],
        }


# Each hour's statistic, in output order, and how its signal computes it.
STAT_NAMES = (
    "trade_count",
    "base_volume",
    "notional",
    "buy_notional",
    "sell_notional",
    "avg_bbo_spread_bps",
    *(f"spread_bps_{target}" for target in TARGET_NOTIONALS),
    "start_price",
    "min_trade_price",
    "max_trade_price",
    "packet_count",
    "update_count",
)


def market_stats_signals(
    *, instrument: str, start_ns: int, sample_interval_ms: int
) -> dict[str, Aggregate]:
    """One `Aggregate` per statistic, counting from `start_ns`.

    Trade statistics sum or bound each packet's trades. Spreads and the start
    price sample on a `TimeClock` every `sample_interval_ms`; spreads are in
    basis points, since signal sampling writes six decimals.
    """
    clock = TimeClock(sample_interval_ms / 1000)
    bid = BookField(instrument, "bid", "price", 0)
    ask = BookField(instrument, "ask", "price", 0)

    def window(signal: Signal, mode: str, sample_signal: Signal | None = None) -> Aggregate:
        return Aggregate(signal, mode, sample_signal, start_ns=start_ns)

    def packet(attr: str) -> TradePacketAccumulatorImpulse:
        return TradePacketAccumulatorImpulse(instrument, attr)

    def spread_bps(bid_signal: Signal, ask_signal: Signal) -> Aggregate:
        return window(Expression(SPREAD_BPS_EXPRESSION, [bid_signal, ask_signal]), "mean", clock)

    signals = {
        "trade_count": window(packet("count"), "sum"),
        "base_volume": window(packet("quantity"), "sum"),
        "notional": window(packet("notional"), "sum"),
        "buy_notional": window(packet("buy_notional"), "sum"),
        "sell_notional": window(packet("sell_notional"), "sum"),
        "avg_bbo_spread_bps": spread_bps(bid, ask),
        **{
            f"spread_bps_{target}": spread_bps(
                PriceForNotional(
                    instrument=instrument,
                    target_notional=target,
                    metric="bid",
                    invalid_if_out_of_size=True,
                ),
                PriceForNotional(
                    instrument=instrument,
                    target_notional=target,
                    metric="ask",
                    invalid_if_out_of_size=True,
                ),
            )
            for target in TARGET_NOTIONALS
        },
        "start_price": window(Expression(MIDPOINT_EXPRESSION, [bid, ask]), "first", clock),
        "min_trade_price": window(packet("min_price"), "min"),
        "max_trade_price": window(packet("max_price"), "max"),
        "packet_count": window(MarketDataCounter(instrument, "packets"), "delta"),
        "update_count": window(MarketDataCounter(instrument, "updates"), "delta"),
    }
    assert tuple(signals) == STAT_NAMES
    return signals


def market_stats_signal_sampling_spec(
    *,
    start_ns: int,
    end_ns: int,
    warmup_ns: int,
    output_path: str | Path,
    signals: Mapping[str, Aggregate],
) -> SignalSamplingSpec:
    """One `EndSampler` row holding the window's statistics.

    Replay starts `warmup_ns` early so the book is built by the window's first
    clock sample; the `Aggregate`s leave the warmup out.
    """
    return SignalSamplingSpec(
        signals=list(signals.values()),
        output_signals=list(signals.values()),
        samplers=[EndSampler()],
        init_ts=start_ns - warmup_ns,
        start_ts=start_ns,
        end_ts=end_ns,
        output_path=output_path,
        output_format="csv",
    )


def compute_daily_hourly_market_stats(
    *,
    day: date,
    instruments: Sequence[str] | None = None,
    market_data_root: str | Path,
    catalog_root: str | Path | None = None,
    remote: str | None = None,
    data_prefix: str = "market-data/v1",
    catalog_prefix: str = "catalog/v1",
    signal_sampling_binary_path: str | Path | Sequence[str | Path] | None = None,
    fetch: bool = False,
    refresh_manifest: bool = False,
    fetch_runner: Runner | None = None,
    sample_interval_ms: int = DEFAULT_SAMPLE_INTERVAL_MS,
    warmup_seconds: int = DEFAULT_WARMUP_SECONDS,
    jobs: int = DEFAULT_JOBS,
    keep_going: bool = False,
) -> DailyHourlyMarketStatsResult:
    """Replay each instrument-hour on its own, `jobs` at a time.

    Each replay writes one row, so nothing larger than that is ever on disk.
    """
    if sample_interval_ms <= 0:
        raise ValueError("sample_interval_ms must be positive")
    if warmup_seconds < 0:
        raise ValueError("warmup_seconds must not be negative")
    if jobs <= 0:
        raise ValueError("jobs must be positive")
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
    warmup_ns = warmup_seconds * 1_000_000_000
    client = HistoricalResearchClient(
        HistoricalResearchConfig(
            market_data_root=market_data_root,
            catalog_root=catalog_root_path or market_data_root.parent / "algo-mm-catalog",
            remote=remote,
            data_prefix=data_prefix,
            catalog_prefix=catalog_prefix,
            signal_sampling_binary_path=signal_sampling_binary_path,
        )
    )
    if fetch:
        # One fetch covers every hour's replay, warmup included. The warmup
        # reaches into the previous day, so fetch only the segments that
        # overlap the replays, not that whole day: about as much again. One
        # more window before the first replay holds the book image that seeds
        # it, which an on-chain recorder writes just after a minute boundary.
        fetch_start_ns = start_ns - warmup_ns - SEED_WINDOW_NS
        client.prefetch(
            list(selected_instruments),
            start=fetch_start_ns,
            end=end_ns,
            execute=True,
            refresh_manifest=refresh_manifest,
            runner=fetch_runner,
            segment_window_start=fetch_start_ns,
            segment_window_end=end_ns,
        )

    tasks = [(instrument, hour) for instrument in selected_instruments for hour in range(DAY_HOURS)]
    rows: dict[tuple[str, int], HourlyMarketStatsRow] = {}
    failures: list[InstrumentStatsFailure] = []
    with (
        tempfile.TemporaryDirectory(prefix="algo-mm-hourly-market-stats-") as tmpdir,
        ThreadPoolExecutor(max_workers=jobs) as executor,
    ):
        futures = {
            executor.submit(
                compute_hour,
                client=client,
                instrument=instrument,
                day=day,
                hour=hour,
                warmup_ns=warmup_ns,
                sample_interval_ms=sample_interval_ms,
                output_path=Path(tmpdir) / f"{safe_name(instrument)}-{hour:02d}.csv",
            ): (instrument, hour)
            for instrument, hour in tasks
        }
        for future in as_completed(futures):
            instrument, hour = futures[future]
            try:
                rows[(instrument, hour)] = future.result()
            except Exception as error:
                if not keep_going:
                    for pending in futures:
                        pending.cancel()
                    raise
                failures.append(
                    InstrumentStatsFailure(
                        instrument, f"{instrument} hour {hour}: {failure_detail(error)}", hour
                    )
                )

    return DailyHourlyMarketStatsResult(
        date=day,
        start_ns=start_ns,
        end_ns=end_ns,
        instruments=selected_instruments,
        rows=tuple(rows[task] for task in tasks if task in rows),
        failures=tuple(sorted(failures, key=lambda failure: (failure.instrument, failure.hour))),
    )


def compute_hour(
    *,
    client: HistoricalResearchClient,
    instrument: str,
    day: date,
    hour: int,
    warmup_ns: int,
    sample_interval_ms: int,
    output_path: Path,
) -> HourlyMarketStatsRow:
    start_ns = day_start_ns(day) + hour * HOUR_NS
    signals = market_stats_signals(
        instrument=instrument, start_ns=start_ns, sample_interval_ms=sample_interval_ms
    )
    spec = market_stats_signal_sampling_spec(
        start_ns=start_ns,
        end_ns=start_ns + HOUR_NS,
        warmup_ns=warmup_ns,
        output_path=output_path,
        signals=signals,
    )
    try:
        client.sample_signals(spec, output_path=output_path, fetch=False)
        return hourly_row(output_path, instrument=instrument, day=day, hour=hour, signals=signals)
    finally:
        output_path.unlink(missing_ok=True)


def hourly_row(
    path: str | Path,
    *,
    instrument: str,
    day: date,
    hour: int,
    signals: Mapping[str, Signal],
) -> HourlyMarketStatsRow:
    """The statistics in an hour's single `EndSampler` row."""
    with Path(path).open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    if len(rows) != 1:
        raise ValueError(f"expected one EndSampler row in {path}, got {len(rows)}")
    row = rows[0]

    def number(name: str) -> float | None:
        raw = row[signals[name].id]
        return float(raw) if raw else None

    def total(name: str) -> float:
        return number(name) or 0.0

    return HourlyMarketStatsRow(
        instrument=instrument,
        date=day,
        hour=hour,
        trade_count=round(total("trade_count")),
        base_volume=total("base_volume"),
        notional=total("notional"),
        buy_notional=total("buy_notional"),
        sell_notional=total("sell_notional"),
        avg_bbo_spread_bps=number("avg_bbo_spread_bps"),
        spread_bps_100=number("spread_bps_100"),
        spread_bps_1000=number("spread_bps_1000"),
        spread_bps_10000=number("spread_bps_10000"),
        spread_bps_25000=number("spread_bps_25000"),
        spread_bps_50000=number("spread_bps_50000"),
        spread_bps_100000=number("spread_bps_100000"),
        start_price=number("start_price"),
        min_trade_price=number("min_trade_price"),
        max_trade_price=number("max_trade_price"),
        packet_count=round(total("packet_count")),
        update_count=round(total("update_count")),
    )


def failure_detail(error: BaseException) -> str:
    """The error with signal_sampling's stderr, which names the file it rejected.

    `check=True` keeps that output on the exception but out of its message,
    so a traceback alone does not say why the replay failed.
    """
    if not isinstance(error, subprocess.CalledProcessError):
        return str(error)
    output = (error.stderr or error.stdout or "").strip()
    if not output:
        return str(error)
    return f"{error}\n{output[-FAILURE_DETAIL_CHARS:]}"


def render_csv(
    result: DailyHourlyMarketStatsResult,
    *,
    volume_decimals: int | None,
    spread_decimals: int | None,
    bps_decimals: int | None,
    price_decimals: int | None,
) -> str:
    lines = [
        "instrument,date,hour,trade_count,base_volume,notional,buy_notional,sell_notional,avg_bbo_spread_bps,spread_bps_100,spread_bps_1000,spread_bps_10000,spread_bps_25000,spread_bps_50000,spread_bps_100000,start_price,min_trade_price,max_trade_price,packet_count,update_count"
    ]
    for row in result.rows:
        lines.append(
            ",".join(
                [
                    row.instrument,
                    row.date.isoformat(),
                    str(row.hour),
                    str(row.trade_count),
                    float_to_text(row.base_volume, volume_decimals=volume_decimals),
                    float_to_text(row.notional, volume_decimals=volume_decimals),
                    float_to_text(row.buy_notional, volume_decimals=volume_decimals),
                    float_to_text(row.sell_notional, volume_decimals=volume_decimals),
                    optional_number_to_text(
                        row.avg_bbo_spread_bps,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_100,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_1000,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_10000,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_25000,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_50000,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.spread_bps_100000,
                        decimals=bps_decimals,
                    ),
                    optional_number_to_text(
                        row.start_price,
                        decimals=price_decimals,
                    ),
                    optional_number_to_text(
                        row.min_trade_price,
                        decimals=price_decimals,
                    ),
                    optional_number_to_text(
                        row.max_trade_price,
                        decimals=price_decimals,
                    ),
                    str(row.packet_count),
                    str(row.update_count),
                ]
            )
        )
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    args = arg_parser().parse_args(argv)
    day = parse_date_arg(args.date)
    if args.remote_host:
        return run_remote(args, day)

    try:
        result = compute_daily_hourly_market_stats(
            day=day,
            instruments=args.instrument,
            market_data_root=args.market_data_root,
            catalog_root=args.catalog_root,
            remote=args.remote,
            data_prefix=args.data_prefix,
            catalog_prefix=args.catalog_prefix,
            signal_sampling_binary_path=args.signal_sampling_binary,
            fetch=args.fetch,
            refresh_manifest=args.refresh_manifest,
            sample_interval_ms=args.sample_interval_ms,
            warmup_seconds=args.warmup_seconds,
            jobs=args.jobs,
            keep_going=args.keep_going,
        )
    except subprocess.CalledProcessError as error:
        print(f"hourly-market-stats: {failure_detail(error)}", file=sys.stderr)
        return error.returncode or 1
    output = (
        render_csv(
            result,
            volume_decimals=args.volume_decimals,
            spread_decimals=args.spread_decimals,
            bps_decimals=args.bps_decimals,
            price_decimals=args.price_decimals,
        )
        if args.format == "csv"
        else f"{json.dumps(result.to_dict(volume_decimals=args.volume_decimals, spread_decimals=args.spread_decimals, bps_decimals=args.bps_decimals, price_decimals=args.price_decimals), indent=2, sort_keys=True)}\n"
    )
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(output, encoding="utf-8")
    else:
        print(output, end="")
    # The rows that did compute are written above; a nonzero exit still marks
    # the day incomplete for whoever runs this.
    for failure in result.failures:
        print(f"hourly-market-stats: skipped {failure.error}", file=sys.stderr)
    return 1 if result.failures else 0


def arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="hourly-market-stats",
        description=(
            "Compute hourly market statistics by running one signal sampling job per "
            "instrument-hour, each writing that hour's statistics as one row."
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
            "instrument to compute, e.g. KURU2.MONUSDC. Repeat for multiple; "
            "if omitted, instruments are discovered from catalog manifests."
        ),
    )
    parser.add_argument(
        "--sample-interval-ms",
        type=int,
        default=DEFAULT_SAMPLE_INTERVAL_MS,
        help="TimeClock interval for spread and start-price samples; defaults to 60000",
    )
    parser.add_argument(
        "--warmup-seconds",
        type=int,
        default=DEFAULT_WARMUP_SECONDS,
        help=(
            "replay this long before each hour so its first samples have a book; "
            f"defaults to {DEFAULT_WARMUP_SECONDS}"
        ),
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=DEFAULT_JOBS,
        help=f"instrument-hours to replay at once; defaults to {DEFAULT_JOBS}",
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
    parser.add_argument(
        "--keep-going",
        action="store_true",
        help=(
            "skip an instrument-hour whose replay fails, write the others, and exit 1; "
            "without it the first failure aborts the whole day"
        ),
    )
    parser.add_argument("--output", help="write results to this file instead of stdout")
    parser.add_argument("--format", choices=["json", "csv"], default="json")
    parser.add_argument("--volume-decimals", type=int, default=0)
    parser.add_argument("--spread-decimals", type=int, default=8)
    parser.add_argument("--bps-decimals", type=int, default=2)
    parser.add_argument("--price-decimals", type=int, default=8)
    parser.add_argument(
        "--remote-host",
        help="SSH host on which to run the stats job, e.g. hetzner",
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
    command = remote_hourly_market_stats_command(args, day)
    result = subprocess.run(command, text=True, capture_output=True, check=False)
    # Under --keep-going a nonzero exit still carries the rows that computed.
    partial = args.keep_going and result.returncode == 1 and bool(result.stdout)
    if result.returncode != 0 and not partial:
        if result.stdout:
            print(result.stdout, end="")
        if result.stderr:
            print(result.stderr, end="", file=sys.stderr)
        return result.returncode
    if partial and result.stderr:
        print(result.stderr, end="", file=sys.stderr)
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(result.stdout, encoding="utf-8")
    else:
        print(result.stdout, end="")
    return result.returncode


def remote_hourly_market_stats_command(args: argparse.Namespace, day: date) -> list[str]:
    target = str(args.remote_host)
    if args.remote_user:
        target = f"{args.remote_user}@{target}"
    remote_args = [
        str(args.remote_python_bin),
        "scripts/market_data/hourly_market_stats.py",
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
        "--sample-interval-ms",
        str(args.sample_interval_ms),
        "--volume-decimals",
        str(args.volume_decimals),
        "--spread-decimals",
        str(args.spread_decimals),
        "--bps-decimals",
        str(args.bps_decimals),
        "--price-decimals",
        str(args.price_decimals),
    ]
    for instrument in args.instrument or []:
        remote_args.extend(["--instrument", instrument])
    if args.remote:
        remote_args.extend(["--remote", args.remote])
    if args.data_prefix != "market-data/v1":
        remote_args.extend(["--data-prefix", args.data_prefix])
    if args.catalog_prefix != "catalog/v1":
        remote_args.extend(["--catalog-prefix", args.catalog_prefix])
    if args.fetch:
        remote_args.append("--fetch")
    if args.refresh_manifest:
        remote_args.append("--refresh-manifest")
    if args.keep_going:
        remote_args.append("--keep-going")
    if args.warmup_seconds != DEFAULT_WARMUP_SECONDS:
        remote_args.extend(["--warmup-seconds", str(args.warmup_seconds)])
    if args.jobs != DEFAULT_JOBS:
        remote_args.extend(["--jobs", str(args.jobs)])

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


def rounded_optional(value: float | None, decimals: int | None) -> float | int | None:
    if value is None:
        return None
    if decimals is None or decimals < 0:
        return value
    rounded = round(value, decimals)
    if decimals == 0:
        return int(rounded)
    return rounded


def optional_number_to_text(value: float | None, *, decimals: int | None) -> str:
    if value is None:
        return ""
    rounded = rounded_optional(value, decimals)
    if isinstance(rounded, int):
        return str(rounded)
    if decimals is not None and decimals >= 0:
        return f"{rounded:.{decimals}f}"
    return f"{rounded:.12g}"


if __name__ == "__main__":
    raise SystemExit(main())
