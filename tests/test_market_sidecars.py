"""The one-time migration that writes `legacy-market.json` sidecars."""

from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from algo_trading.market_data.catalog import classify_partition
from algo_trading.market_data.legacy_market import read_sidecar
from algo_trading.market_data.market_sidecars import main

CONFIGS = {
    "perpl-market-data.json": {
        "chain_id": 143,
        "instance_address": "0x34b6552d57a35a1d042ccae1951bd1c370112a6f",
        "markets": [{"id": 10, "symbol": "MONAUSDP", "price_decimals": 6, "size_decimals": 0}],
    },
    "hyperliquid-market-data.json": {"markets": [{"coin": "MON", "symbol": "MONUSDCP"}]},
    "okx-market-data.json": {"markets": [{"category": "swap", "inst_id": "MON-USDT-SWAP"}]},
    "kuru-market-data.json": {
        "markets": [{"symbol": "XAUt0/USDC", "address": "0x851145eaefdc37956b08da829fa31722199f3f07"}]
    },
    "binance-market-data.json": {"markets": [{"category": "perp", "symbol": "MONUSDT"}]},
}

MARKET_DIRS = [
    "perpl/order_events/10",
    "perpl/orderbook_snapshots/10",
    "hyperliquid/events/MON",
    "okx/swap/events/MON-USDT-SWAP",
    "kuru/incremental/0x851145eaefdc37956b08da829fa31722199f3f07",
    # Binance's path always named its market; no config entry needed.
    "binance/spot/events/BTCUSDT",
]


def write_segment(root: Path, market_dir: str, header: dict[str, bytes] | None = None) -> Path:
    path = root / market_dir / "2026" / "06" / "20" / "100_200.avro"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(_avro_header(header or {}))
    return path


def run(argv: list[str]) -> tuple[int, dict]:
    stdout = io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(io.StringIO()):
        code = main(argv)
    return code, json.loads(stdout.getvalue())


class MarketSidecarMigrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.configs = self.root / "configs"
        self.configs.mkdir()
        for name, payload in CONFIGS.items():
            (self.configs / name).write_text(json.dumps(payload), encoding="utf-8")
        self.data = self.root / "market_data"

    def test_writes_each_market_directory_what_its_config_said(self) -> None:
        segments = {market_dir: write_segment(self.data, market_dir) for market_dir in MARKET_DIRS}
        code, report = run(["--config-dir", str(self.configs), "--market-data-root", str(self.data)])
        self.assertEqual(code, 0)
        self.assertEqual(sorted(report["written"]), sorted(MARKET_DIRS))
        self.assertEqual(report["unmapped"], [])

        perpl = read_sidecar(self.data / "perpl/order_events/10")
        self.assertEqual(
            perpl,
            {
                "schema_version": 1,
                "venue": "perpl",
                "instrument": "PERPL.MONAUSDP",
                "market": {"id": 10, "symbol": "MONAUSDP", "price_decimals": 6, "size_decimals": 0},
                "venue_config": {
                    "chain_id": 143,
                    "instance_address": "0x34b6552d57a35a1d042ccae1951bd1c370112a6f",
                },
            },
        )
        expected = {
            "perpl/orderbook_snapshots/10": "PERPL.MONAUSDP",
            "hyperliquid/events/MON": "HYPERLIQUID.MONUSDCP",
            "okx/swap/events/MON-USDT-SWAP": "OKX.MONUSDTP",
            "kuru/incremental/0x851145eaefdc37956b08da829fa31722199f3f07": "KURU.XAUT0USDC",
            "binance/spot/events/BTCUSDT": "BINANCE.BTCUSDT",
        }
        for market_dir, instrument in expected.items():
            with self.subTest(market_dir=market_dir):
                self.assertEqual(read_sidecar(self.data / market_dir)["instrument"], instrument)
                # And the catalog names the segments by it.
                key, _ = classify_partition(
                    tuple(market_dir.split("/")), segment_path=segments[market_dir]
                )
                self.assertEqual(key.instrument_id, instrument)

    def test_a_rerun_changes_nothing_and_never_overwrites_a_different_sidecar(self) -> None:
        for market_dir in MARKET_DIRS:
            write_segment(self.data, market_dir)
        args = ["--config-dir", str(self.configs), "--market-data-root", str(self.data)]
        run(args)
        code, report = run(args)
        self.assertEqual(code, 0)
        self.assertEqual(report["written"], [])
        self.assertEqual(sorted(report["unchanged"]), sorted(MARKET_DIRS))

        sidecar = self.data / "hyperliquid/events/MON/legacy-market.json"
        sidecar.write_text('{"edited": true}\n', encoding="utf-8")
        code, report = run(args)
        self.assertEqual(code, 1)
        self.assertEqual(report["conflicts"], ["hyperliquid/events/MON"])
        self.assertEqual(sidecar.read_text(encoding="utf-8"), '{"edited": true}\n')

    def test_reports_what_it_cannot_map(self) -> None:
        write_segment(self.data, "perpl/order_events/99")
        write_segment(
            self.data,
            "perpl/order_events/120",
            {"market_definition": json.dumps({"instrument": "PERPL.ARBAUSDP"}).encode()},
        )
        write_segment(self.data, "hyperliquid/events/xyz:TSLA", {"market_symbol": b"XYZ.TSLAUSDCP"})
        code, report = run(["--config-dir", str(self.configs), "--market-data-root", str(self.data)])
        self.assertEqual(code, 0)
        self.assertEqual(report["unmapped"], ["perpl/order_events/99"])
        self.assertFalse((self.data / "perpl/order_events/99/legacy-market.json").exists())
        # Its segments name it: no sidecar needed.
        self.assertEqual(report["defined_by_header"], ["perpl/order_events/120"])
        self.assertFalse((self.data / "perpl/order_events/120/legacy-market.json").exists())
        # Named by the `market_symbol` its recorder wrote before definitions.
        self.assertEqual(report["written"], ["hyperliquid/events/xyz:TSLA"])
        sidecar = read_sidecar(self.data / "hyperliquid/events/xyz:TSLA")
        self.assertEqual(sidecar["instrument"], "HYPERLIQUID.XYZ.TSLAUSDCP")
        self.assertEqual(sidecar["market"], {"market_symbol": "XYZ.TSLAUSDCP"})

    def test_a_bucket_listing_writes_sidecars_into_a_separate_tree(self) -> None:
        listing = self.root / "listing.txt"
        listing.write_text(
            "\n".join(
                ["perpl/", "perpl/order_events/", "perpl/order_events/10/", "perpl/order_events/10/2026/",
                 "perpl/order_events/77/", "okx/swap/events/MON-USDT-SWAP/"]
            )
            + "\n",
            encoding="utf-8",
        )
        out = self.root / "sidecars"
        code, report = run(
            ["--config-dir", str(self.configs), "--listing", str(listing), "--output-root", str(out)]
        )
        self.assertEqual(code, 0)
        self.assertEqual(report["written"], ["okx/swap/events/MON-USDT-SWAP", "perpl/order_events/10"])
        self.assertEqual(report["unmapped"], ["perpl/order_events/77"])
        self.assertEqual(
            sorted(path.relative_to(out).as_posix() for path in out.rglob("*") if path.is_file()),
            [
                "okx/swap/events/MON-USDT-SWAP/legacy-market.json",
                "perpl/order_events/10/legacy-market.json",
            ],
        )

    def test_reads_the_retired_configs_from_git(self) -> None:
        repo = self.root / "repo"
        config_dir = repo / "crates/market_data/config"
        config_dir.mkdir(parents=True)
        (config_dir / "perpl-market-data.json").write_text(
            json.dumps(CONFIGS["perpl-market-data.json"]), encoding="utf-8"
        )
        git = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com"]
        subprocess.run([*git, "init", "-q"], check=True)
        subprocess.run([*git, "add", "."], check=True)
        subprocess.run([*git, "commit", "-qm", "configs"], check=True)
        subprocess.run([*git, "rm", "-q", "-r", "crates"], check=True)
        subprocess.run([*git, "commit", "-qm", "retire"], check=True)
        write_segment(self.data, "perpl/order_events/10")
        code, report = run(
            ["--config-rev", "HEAD~1", "--repo", str(repo), "--market-data-root", str(self.data)]
        )
        self.assertEqual(code, 0)
        self.assertEqual(report["written"], ["perpl/order_events/10"])

    def test_dry_run_writes_nothing(self) -> None:
        write_segment(self.data, "perpl/order_events/10")
        code, report = run(
            ["--config-dir", str(self.configs), "--market-data-root", str(self.data), "--dry-run"]
        )
        self.assertEqual(code, 0)
        self.assertEqual(report["written"], ["perpl/order_events/10"])
        self.assertFalse((self.data / "perpl/order_events/10/legacy-market.json").exists())


def _zigzag(value: int) -> bytes:
    value = (value << 1) ^ (value >> 63)
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _avro_header(metadata: dict[str, bytes]) -> bytes:
    """An Avro object container header carrying `metadata`, with no blocks."""
    body = bytearray(b"Obj\x01")
    body += _zigzag(len(metadata))
    for key, value in metadata.items():
        body += _zigzag(len(key)) + key.encode("utf-8") + _zigzag(len(value)) + value
    body += _zigzag(0)
    return bytes(body) + bytes(16)


if __name__ == "__main__":
    unittest.main()
