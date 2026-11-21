from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from algo_trading.signal_sampling.historical_dispatch import parse_timestamp_ns
from algo_trading.market_data.availability import (
    MarketDataAvailabilityError,
    manifest_relative_paths,
    select_available_window,
)


class MarketDataAvailabilityTests(unittest.TestCase):
    def test_select_available_window_uses_shared_availability_envelope(self) -> None:
        with TemporaryDirectory() as tmp:
            catalog_root = Path(tmp)
            base = parse_timestamp_ns("2026-06-22T00:00:00Z")
            self._write_manifest(
                catalog_root,
                "KURU",
                "XAUT0USDC",
                "2026-06-22",
                [(base + 100, base + 300), (base + 400, base + 900)],
            )
            self._write_manifest(
                catalog_root,
                "BINANCE",
                "XAUTUSDTP",
                "2026-06-22",
                [(base + 200, base + 650)],
            )
            self._write_manifest(
                catalog_root,
                "OKX",
                "XAUUSDTP",
                "2026-06-22",
                [(base + 250, base + 500), (base + 550, base + 800)],
            )

            window = select_available_window(
                catalog_root=catalog_root,
                instruments=(
                    "KURU1.XAUT0USDC",
                    "BINANCE.XAUTUSDTP",
                    "OKX.XAUUSDTP",
                ),
                start_ns=base + 100,
                end_ns=base + 900,
            )

        self.assertEqual(window.requested_start_ns, base + 100)
        self.assertEqual(window.requested_end_ns, base + 900)
        self.assertEqual(window.start_ns, base + 250)
        self.assertEqual(window.end_ns, base + 650)
        self.assertTrue(window.adjusted)
        self.assertEqual(
            window.common_intervals,
            (
                (base + 250, base + 300),
                (base + 400, base + 500),
                (base + 550, base + 650),
            ),
        )

    def test_select_available_window_requires_each_instrument(self) -> None:
        with TemporaryDirectory() as tmp:
            catalog_root = Path(tmp)
            base = parse_timestamp_ns("2026-06-22T00:00:00Z")
            self._write_manifest(
                catalog_root,
                "KURU",
                "XAUT0USDC",
                "2026-06-22",
                [(base + 100, base + 300)],
            )

            with self.assertRaisesRegex(
                MarketDataAvailabilityError,
                "BINANCE.XAUTUSDTP",
            ):
                select_available_window(
                    catalog_root=catalog_root,
                    instruments=("KURU1.XAUT0USDC", "BINANCE.XAUTUSDTP"),
                    start_ns=base + 100,
                    end_ns=base + 300,
                )

    def test_manifest_relative_paths_cover_utc_days(self) -> None:
        self.assertEqual(
            manifest_relative_paths(
                ("KURU1.XAUT0USDC", "BINANCE.XAUTUSDTP"),
                start="2026-06-22T23:59:00Z",
                end="2026-06-23T00:01:00Z",
            ),
            [
                "KURU/XAUT0USDC/default/2026-06-22/manifest.json",
                "KURU/XAUT0USDC/default/2026-06-23/manifest.json",
                "BINANCE/XAUTUSDTP/default/2026-06-22/manifest.json",
                "BINANCE/XAUTUSDTP/default/2026-06-23/manifest.json",
            ],
        )

    def _write_manifest(
        self,
        catalog_root: Path,
        exchange: str,
        instrument: str,
        date: str,
        intervals: list[tuple[int, int]],
    ) -> None:
        path = (
            catalog_root
            / exchange
            / instrument
            / "default"
            / date
            / "manifest.json"
        )
        path.parent.mkdir(parents=True)
        path.write_text(
            json.dumps(
                {
                    "instrument_id": f"{exchange}.{instrument}",
                    "segments": [
                        {
                            "path": f"{exchange.lower()}/{start}_{end}.avro",
                            "source_stream": "events",
                            "start_ns": start,
                            "end_ns": end,
                            "closed": True,
                        }
                        for start, end in intervals
                    ],
                }
            ),
            encoding="utf-8",
        )


if __name__ == "__main__":
    unittest.main()
