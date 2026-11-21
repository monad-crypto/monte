from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


SCRIPT_PATH = (
    Path(__file__).resolve().parents[1]
    / "scripts/research/kuru_xaut0usdc/build_kuru_xaut0usdc_runtime_config.py"
)
SPEC = importlib.util.spec_from_file_location("build_kuru_xaut0usdc_runtime_config", SCRIPT_PATH)
assert SPEC is not None
runtime_config = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = runtime_config
assert SPEC.loader is not None
SPEC.loader.exec_module(runtime_config)


class KuruXaut0RuntimeConfigTests(unittest.TestCase):
    def test_default_runtime_config_targets_the_selected_hetzner_strategy(self) -> None:
        payload = runtime_config.build_runtime_config_payload()

        self.assertEqual(
            payload["strategy_id"],
            "Strategy:kuru_xaut0usdc_qty_0p002_edge_2bps",
        )
        self.assertNotIn("strategy_path", payload)
        self.assertNotIn("strategy", payload)
        self.assertNotIn("default_tick_size", payload)
        self.assertNotIn("pnl_mark_signal", payload)
        self.assertEqual(
            payload["post_trade"]["jsonl_path"],
            "/data/post_trade/kuru_xaut0usdc/qty_0p002_edge_2bps.jsonl",
        )
        self.assertEqual(
            payload["post_trade"]["actions_csv_path"],
            "/data/post_trade/kuru_xaut0usdc/qty_0p002_edge_2bps/actions.csv",
        )
        self.assertEqual(
            payload["post_trade"]["responses_csv_path"],
            "/data/post_trade/kuru_xaut0usdc/qty_0p002_edge_2bps/responses.csv",
        )
        self.assertEqual(payload["post_trade"]["async_queue_capacity"], 65536)
        self.assertEqual(
            payload["venue"],
            {
                "type": "Kuru1",
                "instrument": "KURU1.XAUT0USDC",
                "market_address": "0x851145eaefdc37956b08da829fa31722199f3f07",
                "symbol": "XAUT0_USDC",
                "tick_size": 0.01,
                "max_order_quantity": 0.002,
                "max_order_quote_notional": 10.0,
            },
        )

        strategy = runtime_config.build_strategy_payload()
        self.assertEqual(len(strategy["actors"]), 1)
        actor = strategy["actors"][0]
        self.assertEqual(actor["type"], "Quoter")
        self.assertEqual(actor["instrument"], "KURU1.XAUT0USDC")
        self.assertEqual(actor["quantity"], 0.002)
        self.assertEqual(actor["iterations_widen"], 8)
        self.assertEqual(actor["iterations_max"], 8)
        self.assertEqual(actor["baseline_edge_bps"], 2)
        self.assertEqual(actor["prop_improve"], 0.2)
        self.assertEqual(actor["price_change_mode"], "submit_then_cancel")

        feed_instruments = {feed["instrument"] for feed in strategy["feeds"]}
        self.assertEqual(
            feed_instruments,
            {"KURU1.XAUT0USDC", "OKX.XAUUSDTP", "BINANCE.XAUTUSDTP"},
        )
        signal_ids = {signal["id"] for signal in strategy["signals"]}
        self.assertIn(strategy["pnl_mark_signal"], signal_ids)
        self.assertIn(actor["valuation"], signal_ids)

    def test_strategy_hash_is_deterministic_for_canonical_payload(self) -> None:
        strategy = runtime_config.build_strategy_payload()

        self.assertEqual(
            runtime_config.json_hash(strategy),
            runtime_config.json_hash(json.loads(json.dumps(strategy, sort_keys=True))),
        )

    def test_runtime_config_write_round_trips_as_json(self) -> None:
        payload = runtime_config.build_runtime_config_payload(
            post_trade_jsonl="target/post_trade/{case_name}.jsonl",
        )

        with TemporaryDirectory() as tmp:
            output = runtime_config.write_runtime_config(
                Path(tmp) / "runtime.json",
                payload,
            )
            written = json.loads(output.read_text(encoding="utf-8"))

        self.assertEqual(written, payload)
        self.assertEqual(
            written["post_trade"]["jsonl_path"],
            "target/post_trade/qty_0p002_edge_2bps.jsonl",
        )
        self.assertEqual(
            written["post_trade"]["actions_csv_path"],
            "target/post_trade/qty_0p002_edge_2bps/actions.csv",
        )
        self.assertEqual(
            written["post_trade"]["responses_csv_path"],
            "target/post_trade/qty_0p002_edge_2bps/responses.csv",
        )
        self.assertEqual(written["post_trade"]["async_queue_capacity"], 65536)

    def test_validation_command_points_at_algo_mm_bot(self) -> None:
        self.assertEqual(
            runtime_config.validation_command(
                "target/live/kuru_xaut0usdc/runtime.json",
                prod_strategy_id=17,
                mode="dry-run",
            ),
            [
                "cargo",
                "run",
                "-q",
                "-p",
                "algo-mm-runtime",
                "--bin",
                "algo_mm_bot",
                "--",
                "--config",
                "target/live/kuru_xaut0usdc/runtime.json",
                "--strategy",
                "target/live/kuru_xaut0usdc/strategy.json",
                "--prod-strategy-id",
                "17",
                "--dry-run",
            ],
        )

    def test_remote_runtime_paths_are_per_strategy(self) -> None:
        config_path = runtime_config.default_remote_output_path("qty_0p002_edge_2bps")

        self.assertEqual(
            config_path,
            Path("/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/runtime.json"),
        )
        self.assertEqual(
            runtime_config.secrets_env_path(config_path),
            Path("/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/secrets.env"),
        )
        self.assertEqual(
            runtime_config.strategy_json_path(config_path),
            Path("/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/strategy.json"),
        )

    def test_live_command_uses_strategy_secrets_file(self) -> None:
        self.assertEqual(
            runtime_config.live_command(
                "/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/runtime.json",
                prod_strategy_id=17,
                max_messages=10,
            ),
            [
                "target/release/algo_mm_bot",
                "--config",
                "/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/runtime.json",
                "--strategy",
                "/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/strategy.json",
                "--secrets-env",
                "/data/runtime/kuru_xaut0usdc/qty_0p002_edge_2bps/secrets.env",
                "--prod-strategy-id",
                "17",
                "--live",
                "--nats-url",
                "nats://127.0.0.1:4222",
                "--max-messages",
                "10",
            ],
        )

    def test_entrypoint_help(self) -> None:
        result = subprocess.run(
            [sys.executable, str(SCRIPT_PATH), "--help"],
            text=True,
            capture_output=True,
            check=False,
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Build a live Kuru RuntimeConfig", result.stdout)


if __name__ == "__main__":
    unittest.main()
