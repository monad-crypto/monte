from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from algo_trading.market_data.backfill import (
    BackfillRequest,
    RpcClient,
    build_backfill_plan,
    execute_backfill_plan,
    main,
)


class MarketDataBackfillTests(unittest.TestCase):
    def test_requires_explicit_warmup_source(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="kuru",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("."),
                end_block=20,
            )

            with self.assertRaisesRegex(ValueError, "seed-checkpoint or --replay-start-block"):
                build_backfill_plan(request)

    def test_plan_without_end_block_stops_at_the_finalized_head(self) -> None:
        class FakeRpc(RpcClient):
            """One block per second; latest is 90, finalized is 80."""

            def __init__(self) -> None:
                super().__init__("http://unused")

            def call(self, method: str, params: list[object]) -> object:
                assert method == "eth_getBlockByNumber", method
                tag = params[0]
                block = 80 if tag == "finalized" else int(str(tag), 16)
                assert block <= 90, block
                return {"number": hex(block), "timestamp": hex(block)}

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="kuru",
                write_start_ns=10 * 1_000_000_000,
                write_end_ns=85 * 1_000_000_000,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                replay_start_block=10,
                skip_catalog=True,
            )

            plan = build_backfill_plan(request, rpc=FakeRpc())

            self.assertEqual(plan.end_block, 80)
            self.assertNotIn("CONFIRMATIONS", plan.writer_env)

    def test_kuru_plan_uses_shared_backfill_shape_with_exchange_env(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="kuru",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                binary_dir=Path("/repo/target/release"),
                replay_start_block=10,
                end_block=20,
                avro_codec="null",
                segment_seconds=900,
                skip_catalog=True,
            )

            plan = build_backfill_plan(request)

            self.assertEqual(
                plan.writer_command,
                ("/repo/target/release/kuru_historical_market_data_writer",),
            )
            self.assertEqual(
                plan.finalize_command,
                (
                    "/repo/target/release/finalize_market_data_files",
                    "--root",
                    str(plan.staging_market_data_root),
                    "--apply",
                ),
            )
            self.assertEqual(plan.writer_env["MARKET_DATA_ROOT"], str(plan.staging_market_data_root))
            self.assertEqual(plan.writer_env["KURU_MARKET_DATA_CONFIG"], "/repo/crates/market_data/config/kuru-market-data.json")
            self.assertEqual(plan.writer_env["MARKET_DATA_CONFIG"], plan.writer_env["KURU_MARKET_DATA_CONFIG"])
            self.assertEqual(plan.writer_env["START_BLOCK"], "10")
            self.assertEqual(plan.writer_env["END_BLOCK"], "20")
            self.assertNotIn("FOLLOW", plan.writer_env)
            self.assertEqual(plan.writer_env["AVRO_CODEC"], "null")
            self.assertEqual(plan.writer_env["SEGMENT_SECONDS"], "900")

    def test_perpl_plan_uses_same_backfill_shape(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="perpl",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                replay_start_block=10,
                end_block=20,
                skip_catalog=True,
            )

            plan = build_backfill_plan(request)

            self.assertEqual(
                plan.writer_command,
                (
                    "cargo",
                    "run",
                    "-q",
                    "-p",
                    "algo-mm-market-data-backfill",
                    "--bin",
                    "perpl_backfill",
                ),
            )
            self.assertEqual(plan.writer_env["PERPL_MARKET_DATA_CONFIG"], "/repo/crates/market_data/config/perpl-market-data.json")
            self.assertNotIn("FOLLOW", plan.writer_env)

    def test_drake_plan_uses_drake_writer_and_config_env(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="drake",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                replay_start_block=10,
                end_block=20,
                skip_catalog=True,
            )

            plan = build_backfill_plan(request)

            self.assertEqual(
                plan.writer_command,
                (
                    "cargo",
                    "run",
                    "-q",
                    "-p",
                    "algo-mm-market-data-backfill",
                    "--bin",
                    "drake_backfill",
                ),
            )
            self.assertEqual(plan.writer_env["DRAKE_MARKET_DATA_CONFIG"], "/repo/crates/market_data/config/drake-market-data.json")
            self.assertEqual(plan.writer_env["MARKET_DATA_CONFIG"], plan.writer_env["DRAKE_MARKET_DATA_CONFIG"])
            self.assertNotIn("FOLLOW", plan.writer_env)

    def test_databento_plan_uses_timestamp_only_backfill(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="databento",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                binary_dir=Path("/repo/target/release"),
                avro_codec="null",
                segment_seconds=900,
                skip_catalog=True,
            )

            plan = build_backfill_plan(request)

            self.assertEqual(
                plan.writer_command,
                ("/repo/target/release/databento_backfill",),
            )
            self.assertIsNone(plan.replay_start_block)
            self.assertIsNone(plan.end_block)
            self.assertEqual(plan.writer_env["DATABENTO_MARKET_DATA_CONFIG"], "/repo/crates/market_data/config/databento-market-data.json")
            self.assertEqual(plan.writer_env["MARKET_DATA_CONFIG"], plan.writer_env["DATABENTO_MARKET_DATA_CONFIG"])
            self.assertEqual(plan.writer_env["WRITE_START_NS"], "100")
            self.assertEqual(plan.writer_env["WRITE_END_NS"], "200")
            self.assertEqual(plan.writer_env["AVRO_CODEC"], "null")
            self.assertEqual(plan.writer_env["SEGMENT_SECONDS"], "900")
            self.assertNotIn("CHECKPOINT_PATH", plan.writer_env)
            self.assertNotIn("START_BLOCK", plan.writer_env)
            self.assertNotIn("END_BLOCK", plan.writer_env)
            self.assertTrue(plan.definition.writer_finalizes_segments)

    def test_databento_execute_skips_generic_finalizer(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="databento",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                binary_dir=Path("/repo/target/release"),
                skip_catalog=True,
            )
            plan = build_backfill_plan(request)
            calls: list[tuple[str, ...]] = []

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                calls.append(tuple(argv))
                if any(Path(arg).name == "databento_backfill" for arg in argv):
                    path = (
                        plan.staging_market_data_root
                        / "databento"
                        / "events"
                        / "SPY"
                        / "2026"
                        / "09"
                        / "18"
                        / "100_150.avro"
                    )
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(b"closed")
                return subprocess.CompletedProcess(argv, 0, "", "")

            result = execute_backfill_plan(plan, runner=fake_runner)

            target = (
                root
                / "market_data"
                / "databento"
                / "events"
                / "SPY"
                / "2026"
                / "09"
                / "18"
                / "100_150.avro"
            )
            self.assertEqual(target.read_bytes(), b"closed")
            self.assertIsNone(result.finalizer)
            self.assertNotIn(plan.finalize_command, calls)

    def test_databento_rejects_block_options(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="databento",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("/repo"),
                replay_start_block=10,
                skip_catalog=True,
            )

            with self.assertRaisesRegex(ValueError, "timestamp-based"):
                build_backfill_plan(request)

    def test_execute_promotes_closed_segments_from_staging(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            request = BackfillRequest(
                exchange="kuru",
                write_start_ns=100,
                write_end_ns=200,
                market_data_root=root / "market_data",
                staging_root=root / "staging",
                repo_root=Path("."),
                replay_start_block=10,
                end_block=20,
                skip_catalog=True,
            )
            plan = build_backfill_plan(request)

            def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                if "kuru_historical_market_data_writer" in argv:
                    path = (
                        plan.staging_market_data_root
                        / "kuru"
                        / "incremental"
                        / "addr"
                        / "2026"
                        / "06"
                        / "20"
                        / "100_150.avro"
                    )
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(b"closed")
                return subprocess.CompletedProcess(argv, 0, "", "")

            result = execute_backfill_plan(plan, runner=fake_runner)

            target = (
                root
                / "market_data"
                / "kuru"
                / "incremental"
                / "addr"
                / "2026"
                / "06"
                / "20"
                / "100_150.avro"
            )
            self.assertEqual(target.read_bytes(), b"closed")
            self.assertEqual(result.promotion.copied, (str(target),))
            self.assertEqual(result.finalizer.returncode, 0)

    def test_cli_plan_outputs_json(self) -> None:
        with TemporaryDirectory() as tmp:
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(
                    [
                        "plan",
                        "--exchange",
                        "perpl",
                        "--start",
                        "2026-06-20T00:00:00Z",
                        "--end",
                        "2026-06-20T00:01:00Z",
                        "--market-data-root",
                        str(Path(tmp) / "market_data"),
                        "--replay-start-block",
                        "100",
                        "--end-block",
                        "200",
                    ]
                )

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["exchange"], "perpl")
            self.assertEqual(payload["replay_start_block"], 100)
            self.assertEqual(payload["end_block"], 200)


if __name__ == "__main__":
    unittest.main()
