"""Write a sidecar (`legacy-market.json`) into every market directory the
retired checked-in market configs described.

Segments recorded before their venue wrote a `market_definition` header say
nothing about their market; replay and the segment catalog used to look them
up in `crates/market_data/config/<venue>-market-data.json`. Those configs are
gone. This one-time migration records what each said about each market
directory it named: the instrument ID, the market's config entry verbatim,
and the config's venue-level keys. Readers then use a segment's header first
and its market directory's sidecar second.

The old configs come from `--config-dir`, or from git with `--config-rev`
(`git show <rev>:crates/market_data/config/<venue>-market-data.json`), since
they are no longer in the tree. The instrument IDs follow the rules the
catalog applied to those configs, so each market keeps its name.

A market directory no config named, whose oldest segment carries no
`market_definition` but a `market_symbol` header (which Hyperliquid, Coinbase,
and Databento recorders wrote before definitions), gets a sidecar naming it
as the catalog did from that header, with `{"market_symbol": ...}` as its
entry. One whose oldest segment carries a `market_definition` needs none.
Any other is reported as unmapped.

Idempotent: a sidecar already holding the same content is left alone, and a
different one is never overwritten but reported as a conflict.

See docs/architecture/market-definitions.md
("Older segments: sidecars").
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import subprocess
import sys
from typing import Any, Callable, Iterable

from algo_trading.market_data.avro_header import read_avro_metadata
from algo_trading.market_data.catalog import MARKET_DIR_LAYOUTS
from algo_trading.market_data.legacy_market import (
    LEGACY_MARKET_FILE,
    render_sidecar,
    sidecar_payload,
)

JsonObject = dict[str, Any]
CONFIG_PATH_IN_REPO = "crates/market_data/config"
VENUES = (
    "binance",
    "bybit",
    "coinbase",
    "crystal",
    "databento",
    "drake",
    "hellotrade",
    "hyperliquid",
    "kraken",
    "kuru",
    "kuru2",
    "lighter",
    "okx",
    "perpl",
)


def normalize_symbol(value: str) -> str:
    return value.strip().upper().replace("/", "").replace("-", "").replace("_", "")


def _okx_symbol(value: str) -> str:
    return normalize_symbol(value.strip().upper().removesuffix("-SWAP"))


def _spot_or(value: str, other: str) -> str:
    return "spot" if value.strip().lower() == "spot" else other


def _perp_suffix(category: str, symbol: str) -> str:
    return symbol if category == "spot" else f"{symbol}P"


def _address(parts: tuple[str, ...]) -> object:
    return parts[2].strip().lower()


def _upper(parts: tuple[str, ...]) -> object:
    return parts[2].strip().upper()


# The key each venue's market directory path gives its market, matching the
# key `_entry_key_and_symbol` gives a config entry. Where market directories
# sit is `catalog.MARKET_DIR_LAYOUTS`.
PATH_KEYS: dict[str, Callable[[tuple[str, ...]], object]] = {
    "crystal": _address,
    "kuru": _address,
    "kuru2": _address,
    "coinbase": lambda parts: parts[2].strip().upper().replace("/", "-").replace("_", "-"),
    "kraken": lambda parts: parts[2].strip().upper().replace("/", "-"),
    "databento": _upper,
    "hellotrade": _upper,
    "hyperliquid": _upper,
    "perpl": lambda parts: parts[2],
    "drake": lambda parts: parts[2],
    "binance": lambda parts: (_spot_or(parts[1], "usdm"), normalize_symbol(parts[3])),
    "bybit": lambda parts: (_spot_or(parts[1], "linear"), normalize_symbol(parts[3])),
    "okx": lambda parts: (_spot_or(parts[1], "swap"), parts[3].strip().upper().replace("_", "-")),
    "lighter": lambda parts: (_spot_or(parts[1], "perp"), normalize_symbol(parts[3])),
}


def _markets(config: JsonObject) -> list[JsonObject]:
    return [market for market in config.get("markets", []) if isinstance(market, dict)]


def _entry_key_and_symbol(venue: str, market: JsonObject) -> tuple[object, str] | None:
    """The key a config entry gives its market directory, and the symbol the
    catalog named it: the rules `MarketConfigIndex` applied."""
    if venue in {"kuru", "kuru2", "crystal"}:
        address, symbol = market.get("address"), market.get("symbol")
        if isinstance(address, str) and isinstance(symbol, str):
            return address.strip().lower(), normalize_symbol(symbol)
    elif venue == "hyperliquid":
        coin = market.get("coin")
        symbol = market.get("symbol") or coin
        if isinstance(coin, str) and isinstance(symbol, str):
            return coin.strip().upper(), normalize_symbol(symbol)
    elif venue == "coinbase":
        product_id = market.get("product_id") or market.get("productId")
        symbol = market.get("symbol") or product_id
        if isinstance(product_id, str) and isinstance(symbol, str):
            key = product_id.strip().upper().replace("/", "-").replace("_", "-")
            return key, normalize_symbol(symbol)
    elif venue == "kraken":
        pair = market.get("pair")
        symbol = market.get("symbol") or pair
        if isinstance(pair, str) and isinstance(symbol, str):
            return pair.strip().upper().replace("/", "-"), normalize_symbol(symbol)
    elif venue in {"databento", "hellotrade"}:
        raw_symbol = market.get("raw_symbol") or market.get("rawSymbol") or market.get("symbol")
        symbol = market.get("symbol") or raw_symbol
        if isinstance(raw_symbol, str) and isinstance(symbol, str):
            return raw_symbol.strip().upper(), normalize_symbol(symbol)
    elif venue in {"perpl", "drake"}:
        market_id, symbol = market.get("id"), market.get("symbol")
        if market_id is not None and isinstance(symbol, str):
            return str(market_id), normalize_symbol(symbol)
    elif venue == "okx":
        category = _spot_or(str(market.get("category", "swap")), "swap")
        inst_id = market.get("inst_id") or market.get("instId")
        symbol = market.get("symbol") or inst_id
        if isinstance(inst_id, str) and isinstance(symbol, str):
            key = (category, inst_id.strip().upper().replace("_", "-"))
            return key, _perp_suffix(category, _okx_symbol(symbol))
    elif venue == "lighter":
        market_type = _spot_or(str(market.get("market_type", "perp")), "perp")
        symbol = market.get("symbol")
        if market.get("market_index", market.get("marketIndex")) is not None and isinstance(
            symbol, str
        ):
            normalized = normalize_symbol(symbol)
            name = normalized if market_type == "spot" else f"{normalized}USDCP"
            return (market_type, normalized), name
    elif venue in {"binance", "bybit"}:
        perp = "usdm" if venue == "binance" else "linear"
        category = _spot_or(str(market.get("category", perp)), perp)
        symbol = market.get("symbol")
        if isinstance(symbol, str):
            normalized = normalize_symbol(symbol)
            return (category, normalized), _perp_suffix(category, normalized)
    return None


@dataclass(frozen=True)
class LegacyMarket:
    instrument: str
    market: JsonObject
    venue_config: JsonObject


class LegacyConfigs:
    """The retired configs, by venue and market directory key."""

    def __init__(self, configs: dict[str, JsonObject]) -> None:
        self.markets: dict[str, dict[object, LegacyMarket]] = {}
        for venue, config in configs.items():
            venue_config = {key: value for key, value in config.items() if key != "markets"}
            by_key: dict[object, LegacyMarket] = {}
            for market in _markets(config):
                keyed = _entry_key_and_symbol(venue, market)
                if keyed is None:
                    raise ValueError(f"{venue} config entry names no market: {market}")
                key, symbol = keyed
                if key in by_key:
                    raise ValueError(f"{venue} config names market {key} twice")
                by_key[key] = LegacyMarket(f"{venue.upper()}.{symbol}", market, venue_config)
            self.markets[venue] = by_key

    @classmethod
    def from_dir(cls, config_dir: Path) -> "LegacyConfigs":
        configs = {}
        for venue in VENUES:
            path = config_dir / f"{venue}-market-data.json"
            if path.exists():
                configs[venue] = json.loads(path.read_text(encoding="utf-8"))
        if not configs:
            raise ValueError(f"no <venue>-market-data.json in {config_dir}")
        return cls(configs)

    @classmethod
    def from_git(cls, rev: str, repo: Path) -> "LegacyConfigs":
        configs = {}
        for venue in VENUES:
            spec = f"{rev}:{CONFIG_PATH_IN_REPO}/{venue}-market-data.json"
            result = subprocess.run(
                ["git", "-C", str(repo), "show", spec], capture_output=True, text=True
            )
            if result.returncode == 0:
                configs[venue] = json.loads(result.stdout)
        if not configs:
            raise ValueError(f"no <venue>-market-data.json at {rev}:{CONFIG_PATH_IN_REPO}")
        return cls(configs)

    def lookup(self, venue: str, parts: tuple[str, ...]) -> LegacyMarket | None:
        key = PATH_KEYS[venue](parts)
        found = self.markets.get(venue, {}).get(key)
        if found is not None:
            return found
        if venue in {"binance", "bybit"} and venue in self.markets:
            # Their market directories always named their markets: the
            # catalog read the category and symbol off the path.
            category, symbol = key  # type: ignore[misc]
            entry_category = {"usdm": "perp", "linear": "linear"}.get(category, category)
            return LegacyMarket(
                f"{venue.upper()}.{_perp_suffix(category, symbol)}",
                {"category": entry_category, "symbol": symbol},
                {},
            )
        return None


def is_market_dir(parts: tuple[str, ...]) -> bool:
    """Whether `parts` (relative to the market-data root) is a market
    directory of a venue the configs covered."""
    if not parts:
        return False
    layout = MARKET_DIR_LAYOUTS.get(parts[0].lower())
    if layout is None:
        return False
    streams, stream_index, depth = layout
    return len(parts) == depth and parts[stream_index] in streams


def market_dirs_under(root: Path) -> list[tuple[str, ...]]:
    """Every market directory under `root`: each venue's layout, walked."""
    found = []
    for venue, (_, _, depth) in MARKET_DIR_LAYOUTS.items():
        base = root / venue
        if not base.is_dir():
            continue
        pattern = "/".join(["*"] * (depth - 1))
        for path in sorted(base.glob(pattern)):
            if path.is_dir():
                parts = path.relative_to(root).parts
                if is_market_dir(parts):
                    found.append(parts)
    return found


def market_dirs_from_listing(lines: Iterable[str]) -> list[tuple[str, ...]]:
    """The market directories in a listing of relative paths, one per line,
    such as `rclone lsf -R --dirs-only --max-depth 4` prints."""
    found = set()
    for line in lines:
        parts = tuple(part for part in line.strip().split("/") if part)
        if is_market_dir(parts):
            found.add(parts)
    return sorted(found)


def oldest_segment(market_dir: Path) -> Path | None:
    for path in sorted(market_dir.rglob("*.avro")):
        return path
    return None


def oldest_header(market_dir: Path) -> dict[str, bytes]:
    """The header metadata of the oldest segment in `market_dir`, or none."""
    segment = oldest_segment(market_dir)
    if segment is None:
        return {}
    try:
        return read_avro_metadata(segment)
    except (OSError, ValueError):
        return {}


def from_market_symbol(venue: str, header: dict[str, bytes]) -> LegacyMarket | None:
    """A market directory no config named, whose segments carry only the
    `market_symbol` header some recorders (Hyperliquid, Coinbase, Databento)
    wrote before definitions: the name the catalog gave it from that header."""
    raw = header.get("market_symbol")
    if not raw:
        return None
    market_symbol = raw.decode("utf-8")
    symbol = normalize_symbol(market_symbol)
    if not symbol:
        return None
    return LegacyMarket(f"{venue.upper()}.{symbol}", {"market_symbol": market_symbol}, {})


@dataclass
class Report:
    written: list[str]
    unchanged: list[str]
    conflicts: list[str]
    defined: list[str]
    unmapped: list[str]

    def to_dict(self) -> JsonObject:
        return {
            "written": self.written,
            "unchanged": self.unchanged,
            "conflicts": self.conflicts,
            "defined_by_header": self.defined,
            "unmapped": self.unmapped,
        }


def write_sidecars(
    *,
    configs: LegacyConfigs,
    market_dirs: list[tuple[str, ...]],
    output_root: Path,
    market_data_root: Path | None,
    dry_run: bool = False,
) -> Report:
    """Write the sidecar for each of `market_dirs` the configs name under
    `output_root`. `market_data_root`, when the segments are local, lets a
    market directory whose oldest segment has a definition header go
    unreported."""
    report = Report([], [], [], [], [])
    for parts in market_dirs:
        relative = "/".join(parts)
        venue = parts[0].lower()
        legacy = configs.lookup(venue, parts)
        if legacy is None and market_data_root is not None:
            header = oldest_header(market_data_root / relative)
            if header.get("market_definition"):
                report.defined.append(relative)
                continue
            legacy = from_market_symbol(venue, header)
        if legacy is None:
            report.unmapped.append(relative)
            continue
        rendered = render_sidecar(
            sidecar_payload(
                venue=venue,
                instrument=legacy.instrument,
                market=legacy.market,
                venue_config=legacy.venue_config,
            )
        )
        path = output_root / relative / LEGACY_MARKET_FILE
        if path.exists():
            if path.read_text(encoding="utf-8") == rendered:
                report.unchanged.append(relative)
            else:
                report.conflicts.append(relative)
            continue
        if not dry_run:
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_name(f".{LEGACY_MARKET_FILE}.tmp")
            tmp.write_text(rendered, encoding="utf-8")
            tmp.replace(path)
        report.written.append(relative)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="write_market_sidecars",
        description=__doc__.split("\n\n")[0],
    )
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--config-dir", type=Path, help="directory holding the old <venue>-market-data.json")
    source.add_argument(
        "--config-rev",
        help=f"git revision whose {CONFIG_PATH_IN_REPO} holds the old configs",
    )
    parser.add_argument("--repo", type=Path, default=Path.cwd(), help="git repository for --config-rev")
    dirs = parser.add_mutually_exclusive_group(required=True)
    dirs.add_argument("--market-data-root", type=Path, help="archive to walk and write sidecars into")
    dirs.add_argument(
        "--listing",
        type=Path,
        help="file listing a mirror's directories (rclone lsf -R --dirs-only), one per line",
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        help="where to write sidecars; defaults to --market-data-root, required with --listing",
    )
    parser.add_argument("--dry-run", action="store_true", help="report without writing")
    args = parser.parse_args(argv)

    configs = (
        LegacyConfigs.from_dir(args.config_dir)
        if args.config_dir is not None
        else LegacyConfigs.from_git(args.config_rev, args.repo)
    )
    if args.market_data_root is not None:
        market_dirs = market_dirs_under(args.market_data_root)
        output_root = args.output_root or args.market_data_root
    else:
        if args.output_root is None:
            parser.error("--listing needs --output-root")
        market_dirs = market_dirs_from_listing(args.listing.read_text(encoding="utf-8").splitlines())
        output_root = args.output_root
    report = write_sidecars(
        configs=configs,
        market_dirs=market_dirs,
        output_root=output_root,
        market_data_root=args.market_data_root,
        dry_run=args.dry_run,
    )
    summary = {key: len(value) for key, value in report.to_dict().items()}
    print(json.dumps({"summary": summary, **report.to_dict()}, indent=2))
    for relative in report.conflicts:
        print(f"CONFLICT: {relative}/{LEGACY_MARKET_FILE} differs; left as is", file=sys.stderr)
    for relative in report.unmapped:
        print(f"UNMAPPED: {relative}", file=sys.stderr)
    return 1 if report.conflicts else 0


if __name__ == "__main__":
    raise SystemExit(main())
