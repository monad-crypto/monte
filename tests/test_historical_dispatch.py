from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from algo_trading.signal_sampling.historical_dispatch import (
    DispatchConfig,
    build_signal_sampling_plan,
    main,
    parse_timestamp_ns,
)


class HistoricalDispatchTests(unittest.TestCase):
    def test_parse_timestamp_preserves_nanosecond_fraction(self) -> None:
        self.assertEqual(
            parse_timestamp_ns("1970-01-01T00:00:00.123456789Z"),
            123_456_789,
        )

    def test_signal_sampling_plan_splits_by_day_and_prefers_cached_servers(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_manifest(root, "KURU", "MONUSDC", "default", "2026-06-01")
            self._write_manifest(root, "KURU", "MONUSDC", "default", "2026-06-02")
            self._write_manifest(root, "KURU", "MONUSDC", "default", "2026-06-03")
            config = DispatchConfig.from_dict(
                {
                    "catalog_root": str(root),
                    "servers": [
                        {
                            "name": "historical-1",
                            "host": "hist1.example.com",
                            "repo_path": "/srv/algo-mm",
                            "market_data_root": "/data/market_data",
                            "output_root": "/data/outputs",
                            "cached_partitions": [
                                "KURU1.MONUSDC/default/2026-06-01",
                            ],
                        },
                        {
                            "name": "historical-2",
                            "host": "hist2.example.com",
                            "repo_path": "/srv/algo-mm",
                            "market_data_root": "/data/market_data",
                            "cached_partitions": [
                                "KURU1.MONUSDC/default/2026-06-02",
                            ],
                        },
                    ],
                }
            )
            spec = {
                "samplers": [],
                "signals": [],
                "output_signals": [],
                "feeds": [{"instrument": "KURU1.MONUSDC"}],
                "init_ts": "2026-06-01T11:00:00Z",
                "start_ts": "2026-06-01T12:00:00Z",
                "end_ts": "2026-06-03T00:30:00Z",
            }

            plan = build_signal_sampling_plan(
                config=config,
                spec=spec,
                init_lookback_seconds=3600,
                job_id="job-a",
            )

            self.assertEqual(len(plan.shards), 3)
            self.assertEqual(
                [shard.partition.date for shard in plan.shards],
                ["2026-06-01", "2026-06-02", "2026-06-03"],
            )
            self.assertEqual(
                [shard.server.name for shard in plan.shards],
                ["historical-1", "historical-2", "historical-1"],
            )
            self.assertEqual(
                [shard.cached_on_server for shard in plan.shards],
                [True, True, False],
            )
            self.assertEqual(
                plan.shards[0].stdin_spec["init_ts"],
                parse_timestamp_ns("2026-06-01T11:00:00Z"),
            )
            self.assertEqual(
                plan.shards[1].stdin_spec["init_ts"],
                parse_timestamp_ns("2026-06-01T23:00:00Z"),
            )
            self.assertIn("ssh", plan.shards[0].argv[0])
            self.assertIn("--market-data-root /data/market_data", plan.shards[0].argv[-1])
            self.assertIn(
                "--output-path /data/outputs/job-a/KURU1.MONUSDC.default.2026-06-01",
                plan.shards[0].argv[-1],
            )

    def test_cached_partitions_keep_a_dotted_symbol_under_its_venue(self) -> None:
        from algo_trading.signal_sampling.historical_dispatch import _partition_from_value

        for instrument in ("XYZ.ANTUSDCP", "HYPERLIQUID.XYZ.ANTUSDCP"):
            key = _partition_from_value(
                {"exchange": "HYPERLIQUID", "instrument": instrument, "date": "2026-11-20"}
            )
            self.assertEqual((key.exchange, key.instrument), ("HYPERLIQUID", "XYZ.ANTUSDCP"))
        key = _partition_from_value("HYPERLIQUID.XYZ.ANTUSDCP/2026-11-20")
        self.assertEqual((key.exchange, key.instrument), ("HYPERLIQUID", "XYZ.ANTUSDCP"))

    def test_config_rejects_the_renamed_signal_dump_command_key(self) -> None:
        server = {"name": "historical-1", "market_data_root": "/data/market_data"}
        with self.assertRaisesRegex(ValueError, "renamed to signal_sampling_command"):
            DispatchConfig.from_dict(
                {"servers": [server], "signal_dump_command": "target/release/signal_dump"}
            )
        with self.assertRaisesRegex(ValueError, "renamed to signal_sampling_command"):
            DispatchConfig.from_dict(
                {"servers": [{**server, "signal_dump_command": "target/release/signal_dump"}]}
            )

    def test_missing_manifest_fails_unless_allowed(self) -> None:
        with TemporaryDirectory() as tmp:
            config = DispatchConfig.from_dict(
                {
                    "catalog_root": tmp,
                    "servers": [
                        {
                            "name": "historical-1",
                            "market_data_root": "/data/market_data",
                        }
                    ],
                }
            )
            spec = {
                "samplers": [],
                "signals": [],
                "output_signals": [],
                "feeds": [{"instrument": "KURU1.MONUSDC"}],
                "start_ts": "2026-06-01T00:00:00Z",
                "end_ts": "2026-06-01T00:01:00Z",
            }

            with self.assertRaises(FileNotFoundError):
                build_signal_sampling_plan(config=config, spec=spec)

            plan = build_signal_sampling_plan(
                config=config,
                spec=spec,
                allow_missing_manifests=True,
            )
            self.assertEqual(len(plan.shards), 1)

    def test_legacy_key_value_manifest_layout_is_still_accepted(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = (
                root
                / "exchange=KURU"
                / "instrument=MONUSDC"
                / "channel=default"
                / "date=2026-06-01"
            )
            path.mkdir(parents=True)
            (path / "manifest.json").write_text("{}", encoding="utf-8")
            config = DispatchConfig.from_dict(
                {
                    "catalog_root": str(root),
                    "servers": [
                        {
                            "name": "historical-1",
                            "market_data_root": "/data/market_data",
                        }
                    ],
                }
            )
            spec = {
                "samplers": [],
                "signals": [],
                "output_signals": [],
                "feeds": [{"instrument": "KURU1.MONUSDC"}],
                "start_ts": "2026-06-01T00:00:00Z",
                "end_ts": "2026-06-01T00:01:00Z",
            }

            plan = build_signal_sampling_plan(config=config, spec=spec)

            self.assertEqual(len(plan.shards), 1)

    def test_cli_signal_sampling_dry_run_outputs_json_plan(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_manifest(root, "COINBASE", "MONUSD", "default", "2026-06-03")
            config_path = root / "dispatch.json"
            spec_path = root / "spec.json"
            config_path.write_text(
                json.dumps(
                    {
                        "catalog_root": str(root),
                        "servers": [
                            {
                                "name": "local-historical",
                                "repo_path": "/srv/algo-mm",
                                "market_data_root": "/data/market_data",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            spec_path.write_text(
                json.dumps(
                    {
                        "samplers": [],
                        "signals": [],
                        "output_signals": [],
                        "feeds": [{"instrument": "COINBASE.MONUSD"}],
                        "start_ts": "2026-06-03T09:49:48Z",
                        "end_ts": "2026-06-03T09:49:54Z",
                    }
                ),
                encoding="utf-8",
            )

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(
                    [
                        "signal-sampling",
                        "--config",
                        str(config_path),
                        "--spec",
                        str(spec_path),
                        "--job-id",
                        "coinbase-test",
                    ]
                )

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["kind"], "signal_sampling")
            self.assertEqual(payload["job_id"], "coinbase-test")
            self.assertEqual(payload["shards"][0]["server"], "local-historical")
            self.assertEqual(payload["shards"][0]["partition"]["exchange"], "COINBASE")
            self.assertEqual(payload["shards"][0]["partition"]["instrument"], "MONUSD")

    @staticmethod
    def _write_manifest(
        root: Path,
        exchange: str,
        instrument: str,
        channel: str,
        date: str,
    ) -> None:
        path = root / exchange / instrument / channel / date
        path.mkdir(parents=True)
        (path / "manifest.json").write_text(
            json.dumps({"segments": []}),
            encoding="utf-8",
        )


if __name__ == "__main__":
    unittest.main()
