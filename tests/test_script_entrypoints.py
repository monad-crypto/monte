from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest


class ScriptEntrypointTests(unittest.TestCase):
    def test_deployment_services_entrypoint_prefers_src_module(self) -> None:
        result = self._run(
            [
                "scripts/deployment/services.py",
                "validate",
                "--config",
                "deploy/production-services.json.example",
                "--repo-root",
                ".",
            ]
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout)["ok"])

    def test_historical_research_entrypoint_prefers_src_module(self) -> None:
        result = self._run(
            [
                "scripts/signal_sampling/historical_research.py",
                "partitions",
                "--instrument",
                "COINBASE.MONUSD",
                "--start",
                "2026-06-20T00:00:00Z",
                "--end",
                "2026-06-20T00:01:00Z",
            ]
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            json.loads(result.stdout)["partitions"],
            ["COINBASE/MONUSD/default/2026-06-20"],
        )

    def test_hourly_volume_entrypoint_prefers_src_module(self) -> None:
        result = self._run(["scripts/market_data/hourly_volume.py", "--help"])

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Compute hourly trade volume", result.stdout)

    def test_hourly_spread_entrypoint_prefers_src_module(self) -> None:
        result = self._run(["scripts/market_data/hourly_spread.py", "--help"])

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Compute hourly average lot-size spread", result.stdout)

    def test_hourly_market_stats_entrypoint_prefers_src_module(self) -> None:
        result = self._run(["scripts/market_data/hourly_market_stats.py", "--help"])

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Compute hourly market statistics", result.stdout)

    def test_hourly_market_stats_db_entrypoint_prefers_src_module(self) -> None:
        result = self._run(["scripts/market_data/hourly_market_stats_db.py", "--help"])

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Load hourly market stats CSVs", result.stdout)

    def test_market_data_metadata_db_entrypoint_prefers_src_module(self) -> None:
        result = self._run(["scripts/market_data/metadata_db.py", "--help"])

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Load market-data segment metadata", result.stdout)

    def test_market_data_backfill_entrypoint_prefers_src_module(self) -> None:
        result = self._run(
            [
                "scripts/market_data/backfill.py",
                "plan",
                "--exchange",
                "kuru",
                "--start",
                "2026-06-20T00:00:00Z",
                "--end",
                "2026-06-20T00:01:00Z",
                "--market-data-root",
                "/tmp/algo-mm-market-data",
                "--replay-start-block",
                "100",
                "--end-block",
                "200",
            ]
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["exchange"], "kuru")

    def test_market_data_fixture_entrypoint_prefers_src_module(self) -> None:
        result = self._run(
            [
                "scripts/market_data/fixture.py",
                "plan",
                "--exchange",
                "kuru",
                "--start",
                "2026-06-20T00:00:00Z",
                "--end",
                "2026-06-20T00:01:00Z",
                "--market-data-root",
                "/tmp/algo-mm-fixture-market-data",
                "--replay-start-block",
                "100",
                "--end-block",
                "200",
            ]
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertEqual(payload["recipe"], "fixture")
        self.assertEqual(payload["exchange"], "kuru")
        self.assertLess(payload["write_start_ns"], payload["requested_start_ns"])

    def test_signal_viewer_sim_entrypoint_prefers_src_module(self) -> None:
        result = self._run(["scripts/signal_sampling/signal_viewer_sim.py", "--help"])

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Serve signal_viewer for a strategy simulation run", result.stdout)

    @staticmethod
    def _run(argv: list[str]) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env["PYTHONPATH"] = "src"
        return subprocess.run(
            [sys.executable, *argv],
            text=True,
            capture_output=True,
            env=env,
            check=False,
        )


if __name__ == "__main__":
    unittest.main()
