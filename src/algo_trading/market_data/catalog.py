from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import os
import tempfile
from typing import Any

JsonObject = dict[str, Any]
DEFAULT_CHANNEL = "default"
UTC = timezone.utc
CATALOG_SCHEMA_VERSION = 1


@dataclass(frozen=True)
class PartitionKey:
    exchange: str
    instrument: str
    channel: str
    date: str

    @property
    def instrument_id(self) -> str:
        return f"{self.exchange}.{self.instrument}"

    def catalog_dir(self, root: Path) -> Path:
        return root / self.exchange / self.instrument / self.channel / self.date


@dataclass(frozen=True)
class Segment:
    partition: PartitionKey
    source_stream: str
    path: str
    start_ns: int
    end_ns: int | None
    closed: bool
    byte_size: int
    sha256: str

    def to_dict(self) -> JsonObject:
        return {
            "path": self.path,
            "source_stream": self.source_stream,
            "start_ns": self.start_ns,
            "end_ns": self.end_ns,
            "closed": self.closed,
            "byte_size": self.byte_size,
            "sha256": self.sha256,
        }


@dataclass(frozen=True)
class CatalogBuildSummary:
    scanned_files: int
    cataloged_segments: int
    skipped_files: int
    manifests_written: int
    catalog_root: Path

    def to_dict(self) -> JsonObject:
        return {
            "scanned_files": self.scanned_files,
            "cataloged_segments": self.cataloged_segments,
            "skipped_files": self.skipped_files,
            "manifests_written": self.manifests_written,
            "catalog_root": str(self.catalog_root),
        }


class UnresolvedMarketError(ValueError):
    """A market identifier has no configured symbol."""


class MarketConfigIndex:
    def __init__(self) -> None:
        self.config_paths: list[Path] = []
        self.kuru_by_address: dict[str, str] = {}
        self.kuru2_by_address: dict[str, str] = {}
        self.crystal_by_address: dict[str, str] = {}
        self.hyperliquid_by_coin: dict[str, str] = {}
        self.coinbase_by_product: dict[str, str] = {}
        self.kraken_by_market_dir: dict[str, str] = {}
        self.okx_by_category_inst_id: dict[tuple[str, str], str] = {}
        self.perpl_by_id: dict[str, str] = {}
        self.drake_by_id: dict[str, str] = {}
        self.lighter_by_category_symbol: dict[tuple[str, str], str] = {}
        self.databento_by_raw_symbol: dict[str, str] = {}
        self.hellotrade_by_raw_symbol: dict[str, str] = {}

    def resolve(self, exchange: str, identifier: object, symbol: str | None) -> str:
        if symbol:
            return symbol
        expected = _repo_root() / "crates" / "market_data" / "config" / f"{exchange}-market-data.json"
        paths = ", ".join(str(path) for path in self.config_paths) or "none"
        raise UnresolvedMarketError(
            f"unresolved {exchange.upper()} market {identifier}; config paths: {paths}; "
            f"default config: {expected}"
        )

    @classmethod
    def from_paths(cls, paths: list[Path]) -> "MarketConfigIndex":
        index = cls()
        index.config_paths = list(paths)
        for path in paths:
            if path.exists():
                index.load(path)
        return index

    def load(self, path: Path) -> None:
        with path.open(encoding="utf-8") as handle:
            data = json.load(handle)
        name = path.name.lower()
        # Before "kuru", which "kuru2" also contains.
        if "kuru2" in name:
            self.kuru2_by_address.update(_symbols_by_address(data))
        elif "kuru" in name:
            self._load_kuru(data)
        elif "crystal" in name:
            self.crystal_by_address.update(_symbols_by_address(data))
        elif "hellotrade" in name:
            for market in _markets(data):
                raw, symbol = market.get("raw_symbol"), market.get("symbol")
                if isinstance(raw, str) and isinstance(symbol, str):
                    self.hellotrade_by_raw_symbol[raw.strip().upper()] = normalize_symbol(symbol)
        elif "hyperliquid" in name:
            self._load_hyperliquid(data)
        elif "coinbase" in name:
            self._load_coinbase(data)
        elif "kraken" in name:
            self._load_kraken(data)
        elif "okx" in name:
            self._load_okx(data)
        elif "perpl" in name:
            self._load_perpl(data)
        elif "drake" in name:
            self._load_drake(data)
        elif "lighter" in name:
            self._load_lighter(data)
        elif "databento" in name:
            self._load_databento(data)

    def _load_kuru(self, data: JsonObject) -> None:
        self.kuru_by_address.update(_symbols_by_address(data))

    def _load_hyperliquid(self, data: JsonObject) -> None:
        for market in _markets(data):
            coin = market.get("coin")
            symbol = market.get("symbol") or coin
            if isinstance(coin, str) and isinstance(symbol, str):
                self.hyperliquid_by_coin[coin.strip().upper()] = normalize_symbol(symbol)

    def _load_coinbase(self, data: JsonObject) -> None:
        for market in _markets(data):
            product_id = market.get("product_id") or market.get("productId")
            symbol = market.get("symbol") or product_id
            if isinstance(product_id, str) and isinstance(symbol, str):
                self.coinbase_by_product[_normalize_product_id(product_id)] = normalize_symbol(
                    symbol
                )

    def _load_kraken(self, data: JsonObject) -> None:
        # The recorder writes each pair under its websocket symbol with "-"
        # for "/": USDC/USD under USDC-USD.
        for market in _markets(data):
            pair = market.get("pair")
            symbol = market.get("symbol") or pair
            if isinstance(pair, str) and isinstance(symbol, str):
                self.kraken_by_market_dir[_kraken_market_dir(pair)] = normalize_symbol(symbol)

    def _load_okx(self, data: JsonObject) -> None:
        for market in _markets(data):
            category = _okx_category(str(market.get("category", "swap")))
            inst_id = market.get("inst_id") or market.get("instId")
            symbol = market.get("symbol") or inst_id
            if isinstance(inst_id, str) and isinstance(symbol, str):
                self.okx_by_category_inst_id[(category, _normalize_inst_id(inst_id))] = (
                    _category_instrument_symbol(category, normalize_okx_symbol(symbol))
                )

    def _load_perpl(self, data: JsonObject) -> None:
        _load_symbols_by_id(data, self.perpl_by_id)

    def _load_drake(self, data: JsonObject) -> None:
        _load_symbols_by_id(data, self.drake_by_id)

    def _load_lighter(self, data: JsonObject) -> None:
        for market in _markets(data):
            market_index = (
                market["market_index"]
                if "market_index" in market
                else market.get("marketIndex")
            )
            symbol = market.get("symbol")
            market_type = _lighter_market_type(str(market.get("market_type", "perp")))
            if market_index is not None and isinstance(symbol, str):
                normalized = normalize_symbol(symbol)
                self.lighter_by_category_symbol[(market_type, normalized)] = (
                    _lighter_instrument_symbol(market_type, normalized)
                )

    def _load_databento(self, data: JsonObject) -> None:
        for market in _markets(data):
            raw_symbol = market.get("raw_symbol") or market.get("rawSymbol") or market.get("symbol")
            symbol = market.get("symbol") or raw_symbol
            if isinstance(raw_symbol, str) and isinstance(symbol, str):
                self.databento_by_raw_symbol[raw_symbol.strip().upper()] = normalize_symbol(symbol)


def build_catalog(
    *,
    market_data_root: str | Path,
    catalog_root: str | Path,
    config_paths: list[str | Path] | None = None,
    include_default_configs: bool = True,
    closed_only: bool = False,
) -> CatalogBuildSummary:
    market_data_root = Path(market_data_root)
    catalog_root = Path(catalog_root)
    config_index = MarketConfigIndex.from_paths(
        _catalog_config_paths(config_paths or [], include_default_configs=include_default_configs)
    )

    manifests: dict[PartitionKey, list[Segment]] = defaultdict(list)
    scanned_files = 0
    skipped_files = 0
    for path in sorted(market_data_root.rglob("*.avro")):
        scanned_files += 1
        segment = segment_from_path(
            market_data_root,
            path,
            config_index,
            closed_only=closed_only,
        )
        if segment is None:
            skipped_files += 1
            continue
        manifests[segment.partition].append(segment)

    for key, segments in manifests.items():
        write_manifest(
            catalog_root=catalog_root,
            market_data_root=market_data_root,
            key=key,
            segments=segments,
        )

    return CatalogBuildSummary(
        scanned_files=scanned_files,
        cataloged_segments=sum(len(segments) for segments in manifests.values()),
        skipped_files=skipped_files,
        manifests_written=len(manifests),
        catalog_root=catalog_root,
    )


def segment_from_path(
    market_data_root: Path,
    path: Path,
    config_index: MarketConfigIndex,
    *,
    closed_only: bool = False,
) -> Segment | None:
    try:
        relative = path.relative_to(market_data_root)
    except ValueError:
        return None
    parts = relative.parts
    if len(parts) < 6:
        return None
    year, month, day = parts[-4:-1]
    if not (_is_date_component(year, 4) and _is_date_component(month, 2) and _is_date_component(day, 2)):
        return None
    window = parse_avro_window(path)
    if window is None:
        return None
    start_ns, end_ns = window
    closed = end_ns is not None
    if closed_only and not closed:
        return None

    prefix = parts[:-4]
    classified = classify_partition(prefix, config_index)
    if classified is None:
        return None
    key, source_stream = classified
    dated_key = PartitionKey(
        exchange=key.exchange,
        instrument=key.instrument,
        channel=key.channel,
        date=f"{year}-{month}-{day}",
    )
    return Segment(
        partition=dated_key,
        source_stream=source_stream,
        path=relative.as_posix(),
        start_ns=start_ns,
        end_ns=end_ns,
        closed=closed,
        byte_size=path.stat().st_size,
        sha256=file_sha256(path),
    )


def classify_partition(
    prefix: tuple[str, ...],
    config_index: MarketConfigIndex,
) -> tuple[PartitionKey, str] | None:
    if not prefix:
        return None
    exchange = prefix[0].lower()
    if exchange == "crystal" and len(prefix) >= 3 and prefix[1] in {"incremental", "snapshot"}:
        address = _normalize_address(prefix[2])
        instrument = config_index.resolve("crystal", address, config_index.crystal_by_address.get(address))
        return _key("CRYSTAL", instrument), prefix[1]

    if exchange == "coinbase" and len(prefix) >= 3 and prefix[1] == "events":
        product_id = _normalize_product_id(prefix[2])
        instrument = config_index.resolve("coinbase", product_id, config_index.coinbase_by_product.get(product_id))
        return _key("COINBASE", instrument), "events"

    if exchange == "kraken" and len(prefix) >= 3 and prefix[1] == "events":
        market_dir = _kraken_market_dir(prefix[2])
        instrument = config_index.resolve("kraken", market_dir, config_index.kraken_by_market_dir.get(market_dir))
        return _key("KRAKEN", instrument), "events"

    if exchange == "databento" and len(prefix) >= 3 and prefix[1] == "events":
        raw_symbol = prefix[2].strip().upper()
        instrument = config_index.resolve("databento", raw_symbol, config_index.databento_by_raw_symbol.get(raw_symbol))
        return _key("DATABENTO", instrument), "events"

    if exchange == "hellotrade" and len(prefix) >= 3 and prefix[1] == "events":
        raw_symbol = prefix[2].strip().upper()
        instrument = config_index.resolve("hellotrade", raw_symbol, config_index.hellotrade_by_raw_symbol.get(raw_symbol))
        return _key("HELLOTRADE", instrument), "events"

    if exchange == "hyperliquid" and len(prefix) >= 3 and prefix[1] == "events":
        coin = prefix[2].strip().upper()
        instrument = config_index.resolve("hyperliquid", coin, config_index.hyperliquid_by_coin.get(coin))
        return _key("HYPERLIQUID", instrument), "events"

    if exchange == "binance" and len(prefix) >= 4 and prefix[2] == "events":
        category = _binance_category(prefix[1])
        symbol = normalize_symbol(prefix[3])
        return _key("BINANCE", _category_instrument_symbol(category, symbol)), "events"

    if exchange == "bybit" and len(prefix) >= 4 and prefix[2] == "events":
        category = _bybit_category(prefix[1])
        symbol = normalize_symbol(prefix[3])
        return _key("BYBIT", _category_instrument_symbol(category, symbol)), "events"

    if exchange == "okx" and len(prefix) >= 4 and prefix[2] == "events":
        category = _okx_category(prefix[1])
        inst_id = _normalize_inst_id(prefix[3])
        instrument = config_index.resolve(
            "okx", (category, inst_id), config_index.okx_by_category_inst_id.get((category, inst_id))
        )
        return _key("OKX", instrument), "events"

    if exchange == "kuru2" and len(prefix) >= 3 and prefix[1] in {"incremental", "snapshot"}:
        address = _normalize_address(prefix[2])
        instrument = config_index.resolve("kuru2", address, config_index.kuru2_by_address.get(address))
        return _key("KURU2", instrument), prefix[1]

    if exchange == "kuru" and len(prefix) >= 3 and prefix[1] in {"incremental", "snapshot"}:
        address = _normalize_address(prefix[2])
        instrument = config_index.resolve("kuru", address, config_index.kuru_by_address.get(address))
        return _key("KURU", instrument), prefix[1]

    if exchange == "perpl" and len(prefix) >= 3 and prefix[1] in {
        "order_events",
        "orderbook_snapshots",
    }:
        market_id = prefix[2]
        instrument = config_index.resolve("perpl", market_id, config_index.perpl_by_id.get(market_id))
        return _key("PERPL", instrument), prefix[1]

    if exchange == "drake" and len(prefix) >= 3 and prefix[1] in {
        "order_events",
        "orderbook_snapshots",
    }:
        market_id = prefix[2]
        instrument = config_index.resolve("drake", market_id, config_index.drake_by_id.get(market_id))
        return _key("DRAKE", instrument), prefix[1]

    if exchange == "lighter" and len(prefix) >= 4 and prefix[2] == "events":
        market_type = _lighter_market_type(prefix[1])
        symbol = normalize_symbol(prefix[3])
        instrument = config_index.resolve(
            "lighter", (market_type, symbol),
            config_index.lighter_by_category_symbol.get((market_type, symbol)),
        )
        return _key("LIGHTER", instrument), "events"

    return None


def write_manifest(
    *,
    catalog_root: Path,
    market_data_root: Path,
    key: PartitionKey,
    segments: list[Segment],
) -> Path:
    manifest_dir = key.catalog_dir(catalog_root)
    manifest_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = manifest_dir / "manifest.json"
    payload = {
        "schema_version": CATALOG_SCHEMA_VERSION,
        "exchange": key.exchange,
        "instrument": key.instrument,
        "instrument_id": key.instrument_id,
        "channel": key.channel,
        "date": key.date,
        "market_data_root": str(market_data_root),
        "generated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "segment_count": len(segments),
        "closed_segment_count": sum(1 for segment in segments if segment.closed),
        "active_segment_count": sum(1 for segment in segments if not segment.closed),
        "segments": [
            segment.to_dict()
            for segment in sorted(
                segments,
                key=lambda segment: (
                    segment.start_ns,
                    segment.end_ns if segment.end_ns is not None else 2**63 - 1,
                    segment.source_stream,
                    segment.path,
                ),
            )
        ],
    }
    _atomic_write_json(manifest_path, payload)
    return manifest_path


def parse_avro_window(path: Path) -> tuple[int, int | None] | None:
    if path.suffix != ".avro":
        return None
    stem = path.stem
    if "_" in stem:
        start_raw, end_raw = stem.split("_", 1)
        try:
            return int(start_raw), int(end_raw)
        except ValueError:
            return None
    try:
        return int(stem), None
    except ValueError:
        return None


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def normalize_symbol(value: str) -> str:
    return value.strip().upper().replace("/", "").replace("-", "").replace("_", "")


def _kraken_market_dir(value: str) -> str:
    return value.strip().upper().replace("/", "-")


def normalize_okx_symbol(value: str) -> str:
    return normalize_symbol(value.strip().upper().removesuffix("-SWAP"))


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    if args.command == "build":
        summary = build_catalog(
            market_data_root=args.market_data_root,
            catalog_root=args.catalog_root,
            config_paths=args.market_data_config,
            include_default_configs=not args.no_default_configs,
            closed_only=args.closed_only,
        )
        print(json.dumps(summary.to_dict(), indent=2))
        return 0
    parser.error("a command is required")
    return 2


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="market-data-catalog",
        description="Build local market-data catalog manifests from Avro files.",
    )
    subparsers = parser.add_subparsers(dest="command")
    build = subparsers.add_parser("build", help="scan a market-data root and write manifests")
    build.add_argument("--market-data-root", required=True, help="market data root to scan")
    build.add_argument("--catalog-root", required=True, help="catalog root to write")
    build.add_argument(
        "--market-data-config",
        action="append",
        default=[],
        help="exchange market-data config JSON; may be repeated",
    )
    build.add_argument(
        "--no-default-configs",
        action="store_true",
        help="do not load checked-in crates/market_data/config/*.json files",
    )
    build.add_argument(
        "--closed-only",
        action="store_true",
        help="skip active STARTNS.avro files that do not include an end timestamp",
    )
    return parser


def _catalog_config_paths(
    config_paths: list[str | Path],
    *,
    include_default_configs: bool,
) -> list[Path]:
    paths: list[Path] = []
    if include_default_configs:
        config_dir = _repo_root() / "crates" / "market_data" / "config"
        paths.extend(sorted(config_dir.glob("*-market-data.json")))
    paths.extend(Path(path) for path in config_paths)
    return paths


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _markets(data: JsonObject) -> list[JsonObject]:
    markets = data.get("markets", [])
    return [market for market in markets if isinstance(market, dict)]


def _symbols_by_address(data: JsonObject) -> dict[str, str]:
    symbols: dict[str, str] = {}
    for market in _markets(data):
        address = market.get("address")
        symbol = market.get("symbol")
        if isinstance(address, str) and isinstance(symbol, str):
            symbols[_normalize_address(address)] = normalize_symbol(symbol)
    return symbols


def _key(exchange: str, instrument: str) -> PartitionKey:
    return PartitionKey(exchange=exchange, instrument=instrument, channel=DEFAULT_CHANNEL, date="")


def _is_date_component(value: str, width: int) -> bool:
    return len(value) == width and value.isdigit()


def _normalize_address(value: str) -> str:
    return value.strip().lower()


def _normalize_product_id(value: str) -> str:
    return value.strip().upper().replace("/", "-").replace("_", "-")


def _normalize_inst_id(value: str) -> str:
    return value.strip().upper().replace("_", "-")


def _binance_category(value: str) -> str:
    value = value.strip().lower()
    return "spot" if value == "spot" else "usdm"


def _bybit_category(value: str) -> str:
    value = value.strip().lower()
    return "spot" if value == "spot" else "linear"


def _okx_category(value: str) -> str:
    value = value.strip().lower()
    return "spot" if value == "spot" else "swap"


def _lighter_market_type(value: str) -> str:
    value = value.strip().lower()
    return "spot" if value == "spot" else "perp"


def _load_symbols_by_id(data: JsonObject, target: dict[str, str]) -> None:
    """Venues whose config keys markets by numeric id (Perpl, Drake)."""
    for market in _markets(data):
        market_id = market.get("id")
        symbol = market.get("symbol")
        if market_id is not None and isinstance(symbol, str):
            target[str(market_id)] = normalize_symbol(symbol)


def _category_instrument_symbol(category: str, symbol: str) -> str:
    return symbol if category == "spot" else f"{symbol}P"


def _lighter_instrument_symbol(market_type: str, symbol: str) -> str:
    return symbol if market_type == "spot" else f"{symbol}USDCP"


def _atomic_write_json(path: Path, payload: JsonObject) -> None:
    raw = f"{json.dumps(payload, indent=2, sort_keys=True)}\n"
    with tempfile.NamedTemporaryFile(
        "w",
        encoding="utf-8",
        dir=path.parent,
        prefix=f".{path.name}.",
        delete=False,
    ) as tmp:
        tmp.write(raw)
        tmp_path = Path(tmp.name)
    os.replace(tmp_path, path)


if __name__ == "__main__":
    raise SystemExit(main())
