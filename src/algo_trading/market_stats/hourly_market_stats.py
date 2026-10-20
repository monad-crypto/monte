from __future__ import annotations

import argparse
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

from algo_trading.signal_sampling import BookSampler, ClockSampler, SignalSamplingSpec, TradeSampler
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
    BookField,
    Expression,
    MarketDataCounter,
    PriceForNotional,
    Signal,
    TradeAttrImpulse,
)

JsonObject = dict[str, Any]
DEFAULT_SAMPLE_INTERVAL_MS = 60_000
TARGET_NOTIONALS = (100, 1_000, 10_000, 25_000, 50_000, 100_000)
SPREAD_EXPRESSION = "(s1-s0)/((s1+s0)/2)"
MIDPOINT_EXPRESSION = "(s0+s1)/2"
TRADE_SIDE_COLUMN = "trade_side"
TRADE_QUANTITY_COLUMN = "trade_quantity"
TRADE_PRICE_COLUMN = "trade_price"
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


@dataclass(frozen=True)
class DailyHourlyMarketStatsResult:
    date: date
    start_ns: int
    end_ns: int
    instruments: tuple[str, ...]
    rows: tuple[HourlyMarketStatsRow, ...]
    # Instruments skipped under `keep_going`; their rows are absent.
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
                {"instrument": failure.instrument, "error": failure.error}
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


@dataclass(frozen=True)
class MarketStatsSignals:
    trade_side: TradeAttrImpulse
    trade_quantity: TradeAttrImpulse
    trade_price: TradeAttrImpulse
    bbo_bid: BookField
    bbo_ask: BookField
    bbo_midpoint: Expression
    bbo_spread: Expression
    notional_bids: tuple[PriceForNotional, ...]
    notional_asks: tuple[PriceForNotional, ...]
    notional_spreads: tuple[Expression, ...]
    packet_counter: MarketDataCounter
    update_counter: MarketDataCounter

    @property
    def all_signals(self) -> list[Signal]:
        return [
            self.trade_side,
            self.trade_quantity,
            self.trade_price,
            self.bbo_bid,
            self.bbo_ask,
            self.bbo_midpoint,
            self.bbo_spread,
            *self.notional_bids,
            *self.notional_asks,
            *self.notional_spreads,
            self.packet_counter,
            self.update_counter,
        ]

    @property
    def output_signals(self) -> list[Signal]:
        return [
            self.trade_side,
            self.trade_quantity,
            self.trade_price,
            self.bbo_midpoint,
            self.bbo_spread,
            *self.notional_spreads,
            self.packet_counter,
            self.update_counter,
        ]


@dataclass(frozen=True)
class MarketStatsSamplers:
    book: BookSampler
    trade: TradeSampler
    clock: ClockSampler

    @property
    def all_samplers(self) -> list[object]:
        return [self.book, self.trade, self.clock]


@dataclass(frozen=True)
class MarketStatsColumns:
    trade_sampler: str
    clock_sampler: str
    bbo_midpoint: str
    bbo_spread: str
    notional_spreads: Mapping[int, str]
    packet_counter: str
    update_counter: str


def compute_daily_hourly_market_stats(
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
    sample_interval_ms: int = DEFAULT_SAMPLE_INTERVAL_MS,
    keep_going: bool = False,
) -> DailyHourlyMarketStatsResult:
    if sample_interval_ms <= 0:
        raise ValueError("sample_interval_ms must be positive")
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

    rows: list[HourlyMarketStatsRow] = []
    failures: list[InstrumentStatsFailure] = []
    with tempfile.TemporaryDirectory(prefix="algo-mm-hourly-market-stats-") as tmpdir:
        tmpdir_path = Path(tmpdir)
        for instrument in selected_instruments:
            output_path = tmpdir_path / f"{safe_name(instrument)}.csv"
            signals = market_stats_signals(instrument=instrument)
            samplers = MarketStatsSamplers(
                book=BookSampler(instrument),
                trade=TradeSampler(instrument, intra_packet=True),
                clock=ClockSampler(sample_interval_ms),
            )
            spec = market_stats_signal_sampling_spec(
                start_ns=start_ns,
                end_ns=end_ns,
                output_path=output_path,
                signals=signals,
                samplers=samplers,
            )
            try:
                client.sample_signals(
                    spec,
                    output_path=output_path,
                    fetch=fetch,
                    refresh_manifest=refresh_manifest,
                    fetch_runner=fetch_runner,
                )
                instrument_rows = aggregate_sampling_csv(
                    output_path,
                    instrument=instrument,
                    day=day,
                    start_ns=start_ns,
                    columns=market_stats_columns(signals=signals, samplers=samplers),
                )
            except Exception as error:
                if not keep_going:
                    raise
                failures.append(
                    InstrumentStatsFailure(instrument, f"{instrument}: {failure_detail(error)}")
                )
                continue
            rows.extend(instrument_rows)

    return DailyHourlyMarketStatsResult(
        date=day,
        start_ns=start_ns,
        end_ns=end_ns,
        instruments=selected_instruments,
        rows=tuple(rows),
        failures=tuple(failures),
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


def market_stats_signals(*, instrument: str) -> MarketStatsSignals:
    trade_side = TradeAttrImpulse(instrument, "side")
    trade_quantity = TradeAttrImpulse(instrument, "quantity")
    trade_price = TradeAttrImpulse(instrument, "price")
    bbo_bid = BookField(instrument, "bid", "price", 0)
    bbo_ask = BookField(instrument, "ask", "price", 0)
    bbo_midpoint = Expression(MIDPOINT_EXPRESSION, [bbo_bid, bbo_ask])
    bbo_spread = Expression(SPREAD_EXPRESSION, [bbo_bid, bbo_ask])
    notional_bids = tuple(
        PriceForNotional(
            instrument=instrument,
            target_notional=target,
            metric="bid",
            invalid_if_out_of_size=True,
        )
        for target in TARGET_NOTIONALS
    )
    notional_asks = tuple(
        PriceForNotional(
            instrument=instrument,
            target_notional=target,
            metric="ask",
            invalid_if_out_of_size=True,
        )
        for target in TARGET_NOTIONALS
    )
    notional_spreads = tuple(
        Expression(SPREAD_EXPRESSION, [bid, ask])
        for bid, ask in zip(notional_bids, notional_asks, strict=True)
    )
    packet_counter = MarketDataCounter(instrument, "packets")
    update_counter = MarketDataCounter(instrument, "updates")
    return MarketStatsSignals(
        trade_side=trade_side,
        trade_quantity=trade_quantity,
        trade_price=trade_price,
        bbo_bid=bbo_bid,
        bbo_ask=bbo_ask,
        bbo_midpoint=bbo_midpoint,
        bbo_spread=bbo_spread,
        notional_bids=notional_bids,
        notional_asks=notional_asks,
        notional_spreads=notional_spreads,
        packet_counter=packet_counter,
        update_counter=update_counter,
    )


def market_stats_signal_sampling_spec(
    *,
    start_ns: int,
    end_ns: int,
    output_path: str | Path,
    signals: MarketStatsSignals,
    samplers: MarketStatsSamplers,
) -> SignalSamplingSpec:
    return SignalSamplingSpec(
        signals=signals.all_signals,
        output_signals=signals.output_signals,
        samplers=samplers.all_samplers,
        init_ts=start_ns,
        start_ts=start_ns,
        end_ts=end_ns,
        output_path=output_path,
        output_format="csv",
    )


def market_stats_columns(
    *,
    signals: MarketStatsSignals,
    samplers: MarketStatsSamplers,
) -> MarketStatsColumns:
    return MarketStatsColumns(
        trade_sampler=samplers.trade.id,
        clock_sampler=samplers.clock.id,
        bbo_midpoint=signals.bbo_midpoint.id,
        bbo_spread=signals.bbo_spread.id,
        notional_spreads={
            target: signal.id
            for target, signal in zip(
                TARGET_NOTIONALS, signals.notional_spreads, strict=True
            )
        },
        packet_counter=signals.packet_counter.id,
        update_counter=signals.update_counter.id,
    )


def aggregate_sampling_csv(
    path: str | Path,
    *,
    instrument: str,
    day: date,
    start_ns: int,
    columns: MarketStatsColumns,
) -> list[HourlyMarketStatsRow]:
    buckets = [
        {
            "trade_count": 0,
            "base_volume": 0.0,
            "notional": 0.0,
            "buy_notional": 0.0,
            "sell_notional": 0.0,
            "start_price": None,
            "min_trade_price": None,
            "max_trade_price": None,
            "bbo_spread_sum": 0.0,
            "bbo_spread_count": 0,
            **{
                f"{notional_spread_prefix(target)}_sum": 0.0
                for target in TARGET_NOTIONALS
            },
            **{
                f"{notional_spread_prefix(target)}_count": 0
                for target in TARGET_NOTIONALS
            },
            "last_packet_counter": None,
            "last_update_counter": None,
        }
        for _ in range(DAY_HOURS)
    ]

    with Path(path).open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            timestamp_raw = row.get("timestamp")
            if not timestamp_raw:
                continue
            timestamp_ns = int(timestamp_raw)
            bucket_index = (timestamp_ns - start_ns) // HOUR_NS
            if bucket_index < 0 or bucket_index >= DAY_HOURS:
                continue
            bucket = buckets[int(bucket_index)]

            if is_sampler_fired(row.get(columns.trade_sampler)):
                add_trade(bucket, row)

            if is_sampler_fired(row.get(columns.clock_sampler)):
                add_start_price(bucket, row.get(columns.bbo_midpoint))
                add_average_sample(bucket, "bbo_spread", row.get(columns.bbo_spread))
                for target in TARGET_NOTIONALS:
                    add_average_sample(
                        bucket,
                        notional_spread_prefix(target),
                        row.get(columns.notional_spreads[target]),
                    )

            packet_counter = integer_or_none(row.get(columns.packet_counter))
            update_counter = integer_or_none(row.get(columns.update_counter))
            if packet_counter is not None:
                bucket["last_packet_counter"] = packet_counter
            if update_counter is not None:
                bucket["last_update_counter"] = update_counter

    rows: list[HourlyMarketStatsRow] = []
    previous_packet_counter = 0
    previous_update_counter = 0
    for hour, bucket in enumerate(buckets):
        last_packet_counter = (
            int(bucket["last_packet_counter"])
            if bucket["last_packet_counter"] is not None
            else previous_packet_counter
        )
        last_update_counter = (
            int(bucket["last_update_counter"])
            if bucket["last_update_counter"] is not None
            else previous_update_counter
        )
        avg_bbo = average_or_none(bucket["bbo_spread_sum"], bucket["bbo_spread_count"])
        spread_bps_by_notional = {
            target: bps_or_none(
                average_or_none(
                    bucket[f"{notional_spread_prefix(target)}_sum"],
                    bucket[f"{notional_spread_prefix(target)}_count"],
                )
            )
            for target in TARGET_NOTIONALS
        }
        rows.append(
            HourlyMarketStatsRow(
                instrument=instrument,
                date=day,
                hour=hour,
                trade_count=int(bucket["trade_count"]),
                base_volume=float(bucket["base_volume"]),
                notional=float(bucket["notional"]),
                buy_notional=float(bucket["buy_notional"]),
                sell_notional=float(bucket["sell_notional"]),
                avg_bbo_spread_bps=avg_bbo * 10_000 if avg_bbo is not None else None,
                spread_bps_100=spread_bps_by_notional[100],
                spread_bps_1000=spread_bps_by_notional[1_000],
                spread_bps_10000=spread_bps_by_notional[10_000],
                spread_bps_25000=spread_bps_by_notional[25_000],
                spread_bps_50000=spread_bps_by_notional[50_000],
                spread_bps_100000=spread_bps_by_notional[100_000],
                start_price=optional_float(bucket["start_price"]),
                min_trade_price=optional_float(bucket["min_trade_price"]),
                max_trade_price=optional_float(bucket["max_trade_price"]),
                packet_count=last_packet_counter - previous_packet_counter,
                update_count=last_update_counter - previous_update_counter,
            )
        )
        previous_packet_counter = last_packet_counter
        previous_update_counter = last_update_counter
    return rows


def add_trade(bucket: dict[str, object], row: Mapping[str, str]) -> None:
    side_raw = row.get(TRADE_SIDE_COLUMN)
    quantity_raw = row.get(TRADE_QUANTITY_COLUMN)
    price_raw = row.get(TRADE_PRICE_COLUMN)
    if not quantity_raw:
        return
    quantity = float(quantity_raw)
    if quantity == 0:
        return
    price = float(price_raw) if price_raw else 0.0
    notional = quantity * price
    bucket["trade_count"] = int(bucket["trade_count"]) + 1
    bucket["base_volume"] = float(bucket["base_volume"]) + quantity
    bucket["notional"] = float(bucket["notional"]) + notional
    side = float(side_raw) if side_raw else 0.0
    if side > 0:
        bucket["buy_notional"] = float(bucket["buy_notional"]) + notional
    elif side < 0:
        bucket["sell_notional"] = float(bucket["sell_notional"]) + notional
    if price_raw:
        bucket["min_trade_price"] = min_optional(bucket["min_trade_price"], price)
        bucket["max_trade_price"] = max_optional(bucket["max_trade_price"], price)


def add_start_price(bucket: dict[str, object], raw: str | None) -> None:
    if bucket["start_price"] is not None or not raw:
        return
    bucket["start_price"] = float(raw)


def add_average_sample(bucket: dict[str, object], prefix: str, raw: str | None) -> None:
    if not raw:
        return
    bucket[f"{prefix}_sum"] = float(bucket[f"{prefix}_sum"]) + float(raw)
    bucket[f"{prefix}_count"] = int(bucket[f"{prefix}_count"]) + 1


def notional_spread_prefix(target_notional: int) -> str:
    return f"spread_{target_notional}"


def bps_or_none(value: float | None) -> float | None:
    return value * 10_000 if value is not None else None


def average_or_none(total: object, count: object) -> float | None:
    count_int = int(count)
    if count_int == 0:
        return None
    return float(total) / count_int


def min_optional(current: object, candidate: float) -> float:
    return candidate if current is None else min(float(current), candidate)


def max_optional(current: object, candidate: float) -> float:
    return candidate if current is None else max(float(current), candidate)


def optional_float(value: object) -> float | None:
    return None if value is None else float(value)


def integer_or_none(value: str | None) -> int | None:
    if not value:
        return None
    return int(float(value))


def is_sampler_fired(value: str | None) -> bool:
    return value == "1"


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
            market_data_config_path=args.market_data_config,
            signal_sampling_binary_path=args.signal_sampling_binary,
            fetch=args.fetch,
            refresh_manifest=args.refresh_manifest,
            sample_interval_ms=args.sample_interval_ms,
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
            "instrument over trades, spreads, and market-data counters."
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
            "instrument to compute, e.g. KURU.MONUSDC. Repeat for multiple; "
            "if omitted, instruments are discovered from catalog manifests."
        ),
    )
    parser.add_argument(
        "--sample-interval-ms",
        type=int,
        default=DEFAULT_SAMPLE_INTERVAL_MS,
        help="ClockSampler interval for spread samples; defaults to 60000",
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
    parser.add_argument(
        "--keep-going",
        action="store_true",
        help=(
            "skip an instrument whose replay fails, write the others, and exit 1; "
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
    if args.market_data_config:
        remote_args.extend(["--market-data-config", args.market_data_config])
    if args.fetch:
        remote_args.append("--fetch")
    if args.refresh_manifest:
        remote_args.append("--refresh-manifest")
    if args.keep_going:
        remote_args.append("--keep-going")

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
