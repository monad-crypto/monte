from __future__ import annotations

from collections import Counter
import csv
import os
import json
import shutil
from pathlib import Path
from dataclasses import replace
from tempfile import TemporaryDirectory
import unittest
from typing import Any

from algo_trading.fit_signals import SpreadFilteredMidpointFitSignal
from algo_trading.signals import Midpoint
from algo_trading.strategy import (
    Aggressor,
    LinearProjector,
    Quoter,
    SimulationCase,
    SIMULATION_CSVS,
    SimulationOutput,
    SimulatorConfig,
    Strategy,
    StrategySimulation,
    StrategySimulationBatch,
    TradingHours,
)
from algo_trading.strategy.simulation import run_strategy_simulation_binary


class StrategySimulationTests(unittest.TestCase):
    FIXTURES = Path(__file__).parent / "fixtures"
    REPO_ROOT = Path(__file__).resolve().parents[1]
    START_NS = 1_782_694_800_000_000_000
    END_NS = 1_782_695_697_083_282_205
    PERPL_START_NS = 1_782_706_800_000_000_000
    PERPL_END_NS = 1_782_707_700_000_000_000

    @staticmethod
    def regenerating() -> bool:
        """Overwrite simulation fixtures instead of comparing against them.

        Inline assertions on fill counts, positions and PnL still run against
        the regenerated numbers, so a behavior change still has to be read and
        explained rather than silently absorbed.
        """
        return os.environ.get("REGENERATE_SIMULATION_FIXTURES") == "1"

    def assert_matches_fixture(self, tmp_path: Path, expected_dir: Path, name: str) -> None:
        self.assert_matches_path(tmp_path / name, expected_dir / name)

    def assert_matches_path(self, produced_path: Path, expected_path: Path) -> None:
        produced = produced_path.read_text()
        if self.regenerating():
            expected_path.write_text(produced)
            return
        self.assertEqual(
            produced,
            expected_path.read_text(),
            f"{expected_path.parent.name}/{expected_path.name}",
        )

    @staticmethod
    def read_responses_and_fills(directory: Path) -> list[dict[str, str]]:
        """A run's responses and fills, which it writes to separate files, in
        timestamp order; at one timestamp, responses come before fills."""
        rows: list[dict[str, str]] = []
        for name in ("responses.csv", "fills.csv"):
            with (directory / name).open() as handle:
                rows.extend(csv.DictReader(handle))
        return sorted(rows, key=lambda row: int(row["timestamp"]))

    @staticmethod
    def write_json_fixture(path: Path, produced: dict) -> None:
        """Rewrite only when the content moved, so reformatting never shows up
        in a diff as if it were a behavior change.

        Keys are sorted, which is the order the committed fixtures are in: the
        binary emits them in struct order, and regenerating in that order would
        reshuffle every fixture it touches and bury the values that moved.
        """
        if path.exists() and json.loads(path.read_text()) == produced:
            return
        path.write_text(json.dumps(produced, indent=2, sort_keys=True) + "\n")

    def assert_matches_json(self, produced_stdout: str, expected_path: Path) -> None:
        produced = json.loads(produced_stdout)
        if self.regenerating():
            self.write_json_fixture(expected_path, produced)
            return
        self.assertEqual(produced, json.loads(expected_path.read_text()))

    def load_result_fixture(
        self, expected_dir: Path, produced_stdout: str, name: str = "result.json"
    ) -> dict:
        produced = json.loads(produced_stdout)
        path = expected_dir / name
        if self.regenerating():
            self.write_json_fixture(path, produced)
            return produced
        expected = json.loads(path.read_text())
        self.assertEqual(produced, expected)
        return expected

    def assert_summary_pnl_identity(self, summary: dict[str, object]) -> None:
        self.assertEqual(set(summary), {"pnl", "closed_usd", "instr_stats"})
        instr_stats = summary["instr_stats"]
        self.assertIsInstance(instr_stats, dict)
        expected_stat_fields = {
            "ending_position",
            "num_fills",
            "volume",
            "pass_volume",
            "aggr_volume",
            "num_submit_attempts",
            "num_submit_rejects",
            "num_submit_successes",
            "num_cancel_attempts",
            "num_cancel_rejects",
            "num_cancel_successes",
            "min_position",
            "max_position",
            "ending_mark_price",
        }
        mark_value = sum(
            stats["ending_position"] * stats["ending_mark_price"]
            for stats in instr_stats.values()
        )
        for stats in instr_stats.values():
            self.assertEqual(set(stats), expected_stat_fields)
            self.assertGreaterEqual(
                stats["num_submit_attempts"],
                stats["num_submit_successes"] + stats["num_submit_rejects"],
            )
            self.assertGreaterEqual(
                stats["num_cancel_attempts"],
                stats["num_cancel_successes"] + stats["num_cancel_rejects"],
            )
            self.assertAlmostEqual(
                stats["pass_volume"] + stats["aggr_volume"],
                stats["volume"],
            )
        self.assertAlmostEqual(summary["closed_usd"] + mark_value, summary["pnl"])

    def test_strategy_simulation_serializes_runtime_spec(self) -> None:
        simulation = self._simulation(SimulationOutput(Path("/tmp"), {"fills", "states"}))

        payload = simulation.to_dict()

        self.assertEqual(payload["market_data_root"], str(self.FIXTURES / "market_data"))
        self.assertEqual(payload["strategy_path"], "/tmp/strategy.json")
        self.assertNotIn("strategy", payload)
        self.assertNotIn("prod_strategy_id", simulation.strategy.to_dict())
        self.assertEqual(
            payload["output"],
            {
                "fills_csv": "/tmp/fills.csv",
                "states_csv": "/tmp/states.csv",
                "summary_json": "/tmp/summary.json",
            },
        )
        self.assertEqual(payload["instruments"], ["KURU1.MONUSDC", "COINBASE.MONUSD"])
        self.assertEqual(
            payload["simulator"],
            {
                "instrument": "KURU1.MONUSDC",
                "submit_latency_to_md_ms": 0,
                "cancel_latency_to_md_ms": 0,
                "fill_delta_vs_md_ms": 0,
            },
        )
        self.assertEqual(payload["tick_sizes"], {"KURU1.MONUSDC": 0.000001})
        self.assertNotIn("pnl_mark_signal", payload)
        self.assertEqual(
            simulation.strategy.to_dict()["pnl_mark_signal"],
            "Midpoint:28a51140ae0ab274",
        )
        self.assertEqual(
            SimulatorConfig("KURU1.MONUSDC", modify_latency_to_md_ms=125).to_dict()[
                "modify_latency_to_md_ms"
            ],
            125,
        )
        self.assertEqual(
            SimulatorConfig(
                "HELLOTRADE.BTCUSDCP", level_cancel_ahead_exponent=1.5
            ).to_dict()["level_cancel_ahead_exponent"],
            1.5,
        )

    def test_simulation_fee_overrides_belong_to_the_spec(self) -> None:
        simulation = self._simulation(SimulationOutput(Path("/tmp")))
        self.assertNotIn("fees_bps", simulation.to_dict())
        # The archive's `KURU` names the instrument KURU1 names now.
        priced = replace(simulation, fees_bps={"KURU.MONUSDC": {"taker": 0.5}})
        self.assertEqual(priced.to_dict()["fees_bps"], {"KURU1.MONUSDC": {"taker": 0.5}})

    def test_fee_overrides_replace_an_instrument_s_default_fees(self) -> None:
        """At zero fees the aggressor fixture pays nothing, and makes what it
        made before fills paid fees: what its 2 bps taker fee costs is all
        that moved its PnL."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            simulation = replace(
                self._aggressor_simulation(output),
                fees_bps={"KURU1.MONUSDC": {"maker": 0, "taker": 0}},
            )
            result = simulation.run(self.REPO_ROOT, cargo=cargo)
            self.assertEqual(result.summary["instr_stats"]["KURU1.MONUSDC"]["num_fills"], 32)
            self.assertAlmostEqual(result.summary["pnl"], 0.04500000000004434)
            with output.fills_csv.open() as handle:
                fees = {row["fee_quote"] for row in csv.DictReader(handle)}
            self.assertEqual(fees, {"0"})

    def test_simulation_starting_positions_belong_to_the_spec(self) -> None:
        output = SimulationOutput(Path("/tmp"))
        simulation = self._simulation(output)
        self.assertNotIn("starting_positions", simulation.to_dict())
        self.assertNotIn("size_steps", simulation.to_dict())
        self.assertNotIn("min_order_notionals", simulation.to_dict())
        ruled = replace(
            simulation,
            size_steps={"KURU1.MONUSDC": 1},
            min_order_notionals={"KURU1.MONUSDC": 10},
        ).to_dict()
        self.assertEqual(ruled["size_steps"], {"KURU1.MONUSDC": 1})
        self.assertEqual(ruled["min_order_notionals"], {"KURU1.MONUSDC": 10})

        started = replace(simulation, starting_positions={"KURU1.MONUSDC": 3000})
        self.assertEqual(started.to_dict()["starting_positions"], {"KURU1.MONUSDC": 3000})
        self.assertNotIn("starting_positions", started.strategy.to_dict())
        self.assertNotIn("starting_position", started.strategy.to_dict())
        self.assertEqual(
            SimulationCase(
                "long", started.strategy, output, starting_positions={"KURU1.MONUSDC": 1}
            ).to_dict()["starting_positions"],
            {"KURU1.MONUSDC": 1},
        )
        self.assertNotIn(
            "starting_positions",
            SimulationCase("flat", started.strategy, output).to_dict(),
        )

    def test_a_case_starting_at_its_long_limit_only_quotes_asks(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        with TemporaryDirectory() as tmp:
            root = Path(tmp)

            def output(name: str) -> SimulationOutput:
                return SimulationOutput(root / name, SIMULATION_CSVS)

            flat = self._simulation(output("flat"))
            batch = StrategySimulationBatch(
                cases=[
                    SimulationCase("flat", flat.strategy, output("flat")),
                    # iterations_max 3 of 1000: the Quoter is at its long limit.
                    SimulationCase(
                        "long",
                        flat.strategy,
                        output("long"),
                        starting_positions={"KURU1.MONUSDC": 3000},
                    ),
                ],
                market_data_root=self.FIXTURES / "market_data",
                start_ns=self.START_NS,
                end_ns=self.END_NS,
                simulator=SimulatorConfig("KURU1.MONUSDC"),
                instruments=["KURU1.MONUSDC", "COINBASE.MONUSD"],
                tick_sizes={"KURU1.MONUSDC": 0.000001},
                config_json=root / "simulation.json",
            )

            result = batch.run(self.REPO_ROOT, cargo=cargo)

            def submits(name: str) -> list[tuple[str, float]]:
                with (root / name / "actions.csv").open(newline="") as handle:
                    return [
                        (row["side"], float(row["position_instr"]))
                        for row in csv.DictReader(handle)
                        if row["action_type"] == "submit"
                    ]

            flat_submits = submits("flat")
            long_submits = submits("long")
            self.assertEqual(flat_submits[0][1], 0)
            self.assertIn("buy", {side for side, _ in flat_submits})
            # It starts at the limit and bids only once a sell fill takes it
            # below.
            self.assertEqual(long_submits[0], ("sell", 3000))
            self.assertNotIn(
                "buy", {side for side, position in long_submits if position >= 3000}
            )
            self.assertLess(min(position for _, position in long_submits), 3000)
            stats = result.summary["strategies"]["long"]["instr_stats"]["KURU1.MONUSDC"]
            self.assertLess(stats["min_position"], 3000)
            # Each case writes its own summary beside its CSVs.
            for name in ("flat", "long"):
                self.assertEqual(
                    json.loads((root / name / "summary.json").read_text(encoding="utf-8")),
                    result.summary["strategies"][name],
                )

    def test_kuru_perpl_global_position_simulation_serializes(self) -> None:
        valuation = Midpoint("COINBASE.MONUSD")
        projector = LinearProjector(["KURU1.MONUSDC", "PERPL.MONAUSDP"], [1, 1])
        common_params = {
            "valuation": valuation,
            "quantity": 1000,
            "iterations_widen": 100,
            "iterations_max": 100,
            "global_iterations_widen": 10,
            "global_iterations_max": 10,
            "prop_skew_global_entry": 0.2,
            "prop_skew_global_exit": 0.1,
            "global_position_projector": projector,
            "prop_skew_entry": 0.1,
            "prop_skew_exit": 0,
            "prop_maintain": 0.1,
            "price_change_mode": "cancel_and_submit",
        }
        strategy = Strategy(
            actors=[
                Quoter(
                    instrument="KURU1.MONUSDC",
                    baseline_edge_bps=3,
                    **common_params,
                ),
                Quoter(
                    instrument="PERPL.MONAUSDP",
                    baseline_edge_bps=5,
                    **common_params,
                ),
            ],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": 0,
            },
        )
        simulation = StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.START_NS,
            end_ns=self.END_NS,
            output=SimulationOutput(Path("/tmp")),
            simulator=[
                SimulatorConfig("KURU1.MONUSDC"),
                SimulatorConfig("PERPL.MONAUSDP"),
            ],
            instruments=["COINBASE.MONUSD", "KURU1.MONUSDC", "PERPL.MONAUSDP"],
            tick_sizes={"KURU1.MONUSDC": 0.000001, "PERPL.MONAUSDP": 0.000001},
        )

        payload = simulation.to_dict()
        strategy_payload = strategy.to_dict()

        self.assertNotIn("simulator", payload)
        self.assertEqual(
            payload["simulators"],
            [
                {
                    "instrument": "KURU1.MONUSDC",
                    "submit_latency_to_md_ms": 0,
                    "cancel_latency_to_md_ms": 0,
                    "fill_delta_vs_md_ms": 0,
                },
                {
                    "instrument": "PERPL.MONAUSDP",
                    "submit_latency_to_md_ms": 0,
                    "cancel_latency_to_md_ms": 0,
                    "fill_delta_vs_md_ms": 0,
                },
            ],
        )
        self.assertEqual(
            strategy_payload["global_position_projectors"],
            [
                {
                    "id": projector.id,
                    "type": "LinearProjector",
                    "instruments": ["KURU1.MONUSDC", "PERPL.MONAUSDP"],
                    "weights": [1, 1],
                }
            ],
        )
        self.assertEqual(strategy_payload["actors"][0]["baseline_edge_bps"], 3)
        self.assertEqual(strategy_payload["actors"][1]["baseline_edge_bps"], 5)
        self.assertEqual(
            [
                actor["global_position_projector_output_index"]
                for actor in strategy_payload["actors"]
            ],
            [0, 1],
        )

    def test_kuru_perpl_global_position_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES
            / "simulations/kuru_perpl_coinbase_global_2026-06-29_010000_010100"
        )
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy = json.loads((expected_dir / "strategy.json").read_text())
        self.assertEqual(expected_config["start_ns"], 1_782_694_800_000_000_000)
        self.assertEqual(expected_config["end_ns"], 1_782_694_860_000_000_000)
        self.assertEqual(
            [simulator["instrument"] for simulator in expected_config["simulators"]],
            ["KURU1.MONUSDC", "PERPL.MONAUSDP"],
        )
        self.assertEqual(
            expected_strategy["global_position_projectors"][0]["instruments"],
            ["KURU1.MONUSDC", "PERPL.MONAUSDP"],
        )
        self.assertEqual(
            expected_strategy["global_position_projectors"][0]["weights"],
            [1, 1],
        )

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = json.loads(json.dumps(expected_config))
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["strategy_path"] = str(expected_dir / "strategy.json")
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )

            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            expected_result = self.load_result_fixture(expected_dir, completed.stdout)
            self.assert_summary_pnl_identity(expected_result)
            self.assertEqual(
                sum(
                    stats["num_submit_attempts"]
                    for stats in expected_result["instr_stats"].values()
                ),
                34,
            )
            self.assertEqual(
                sum(
                    stats["num_cancel_successes"]
                    for stats in expected_result["instr_stats"].values()
                ),
                22,
            )
            self.assertEqual(
                sum(stats["num_fills"] for stats in expected_result["instr_stats"].values()),
                10,
            )
            self.assertEqual(
                {
                    instrument: stats["ending_position"]
                    for instrument, stats in expected_result["instr_stats"].items()
                },
                {"KURU1.MONUSDC": -10000.0, "PERPL.MONAUSDP": 0.0},
            )
            self.assertEqual(
                {
                    instrument: stats["ending_mark_price"]
                    for instrument, stats in expected_result["instr_stats"].items()
                },
                {"KURU1.MONUSDC": 0.018755, "PERPL.MONAUSDP": 0.018755},
            )
            self.assertAlmostEqual(expected_result["pnl"], 0.12633470000000102)
            self.assert_matches_fixture(tmp_path, expected_dir, "actions.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "responses.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "fills.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "states.csv")

            with (tmp_path / "actions.csv").open() as handle:
                action_rows = list(csv.DictReader(handle))
            self.assertEqual(
                {row["instrument"] for row in action_rows},
                {"KURU1.MONUSDC", "PERPL.MONAUSDP"},
            )
            self.assertEqual(
                {row["actor_type"] for row in action_rows},
                {"Quoter"},
            )
            response_rows = self.read_responses_and_fills(tmp_path)
            fill_instruments = {
                row["instrument"]
                for row in response_rows
                if row["response_type"] == "fill"
            }
            # The Perpl Quoter is post-only, as Perpl requires, and rests
            # without a fill in this minute; the KURU1 fills still skew it
            # through the global position.
            self.assertEqual(fill_instruments, {"KURU1.MONUSDC"})

    def test_kuru_perpl_post_only_simulation_has_no_aggressive_volume(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES
            / "simulations/kuru_perpl_coinbase_global_post_only_2026-06-29_010000_011457"
        )
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy = json.loads((expected_dir / "strategy.json").read_text())
        self.assertEqual(expected_config["start_ns"], 1_782_694_800_000_000_000)
        self.assertEqual(expected_config["end_ns"], 1_782_695_697_083_282_205)
        self.assertEqual(
            [actor["instrument"] for actor in expected_strategy["actors"]],
            ["KURU1.MONUSDC", "PERPL.MONAUSDP"],
        )
        self.assertEqual(
            [actor["post_only"] for actor in expected_strategy["actors"]],
            [True, True],
        )

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = json.loads(json.dumps(expected_config))
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["strategy_path"] = str(expected_dir / "strategy.json")
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )

            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            expected_result = self.load_result_fixture(expected_dir, completed.stdout)
            self.assert_summary_pnl_identity(expected_result)
            self.assertEqual(
                {
                    instrument: stats["aggr_volume"]
                    for instrument, stats in expected_result["instr_stats"].items()
                },
                {"KURU1.MONUSDC": 0.0, "PERPL.MONAUSDP": 0.0},
            )
            self.assertEqual(
                {
                    instrument: stats["num_submit_rejects"]
                    for instrument, stats in expected_result["instr_stats"].items()
                },
                {"KURU1.MONUSDC": 3, "PERPL.MONAUSDP": 1},
            )
            self.assertEqual(
                {
                    instrument: stats["num_cancel_rejects"]
                    for instrument, stats in expected_result["instr_stats"].items()
                },
                {"KURU1.MONUSDC": 0, "PERPL.MONAUSDP": 0},
            )
            self.assert_matches_fixture(tmp_path, expected_dir, "actions.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "responses.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "fills.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "states.csv")
            response_rows = self.read_responses_and_fills(tmp_path)
            reject_details = [
                row["response_detail"]
                for row in response_rows
                if row["response_type"] == "rejected"
            ]
            self.assertEqual(
                {
                    detail: reject_details.count(detail)
                    for detail in set(reject_details)
                },
                {"post_only_would_cross_resting_liquidity": 4},
            )

    def test_a_simulation_output_names_only_known_csvs(self) -> None:
        output = SimulationOutput(Path("/runs/a"), ["fills", "states"])
        self.assertEqual(output.fills_csv, Path("/runs/a/fills.csv"))
        self.assertIsNone(output.actions_csv)
        self.assertEqual(SimulationOutput.from_dict(output.to_dict()), output)
        self.assertEqual(
            SimulationOutput(Path("/runs/a")).to_dict(),
            {"summary_json": "/runs/a/summary.json"},
        )
        self.assertEqual(
            SimulationOutput.from_dict({"summary_json": "/runs/a/summary.json"}),
            SimulationOutput(Path("/runs/a")),
        )
        with self.assertRaisesRegex(ValueError, "fill"):
            SimulationOutput(Path("/runs/a"), ["fill"])
        with self.assertRaisesRegex(ValueError, "one directory"):
            SimulationOutput.from_dict(
                {"fills_csv": "/runs/a/fills.csv", "states_csv": "/runs/b/states.csv"}
            )
        with self.assertRaisesRegex(ValueError, "one directory"):
            SimulationOutput.from_dict(
                {"fills_csv": "/runs/a/fills.csv", "summary_json": "/runs/a/result.json"}
            )

    def test_preparing_an_output_deletes_an_earlier_runs_csvs(self) -> None:
        """A rerun into a directory leaves only the CSVs it asks for, and no
        summary until it succeeds, so nothing from an earlier run looks like
        its own; other files stay."""
        with TemporaryDirectory() as tmp:
            directory = Path(tmp) / "run"
            directory.mkdir()
            kept = ["strategy.json", "simulation.json", "notes.csv"]
            for name in [*(f"{csv}.csv" for csv in SIMULATION_CSVS), "summary.json", *kept]:
                (directory / name).write_text("earlier\n", encoding="utf-8")
            SimulationOutput(directory, {"fills"}).prepare()
            self.assertEqual(sorted(path.name for path in directory.iterdir()), sorted(kept))
            # A directory that does not exist yet is created.
            SimulationOutput(Path(tmp) / "new" / "run").prepare()
            self.assertTrue((Path(tmp) / "new" / "run").is_dir())

    def test_csvs_are_written_only_when_asked_for(self) -> None:
        """A run writes exactly the CSVs it names, each the same whatever else
        it writes, and its summary does not depend on them."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        summaries = []
        written: dict[str, list[str]] = {}
        for csvs in [(), ("fills", "states"), SIMULATION_CSVS]:
            with TemporaryDirectory() as tmp:
                output = SimulationOutput(Path(tmp), csvs)
                result = self._simulation(output).run(self.REPO_ROOT, cargo=cargo)
                self.assertEqual(
                    sorted(path.name for path in Path(tmp).glob("*.csv")),
                    sorted(f"{name}.csv" for name in csvs),
                )
                summaries.append(result.summary)
                # Every run writes its summary, whatever CSVs it asks for.
                self.assertEqual(
                    json.loads(result.summary_json.read_text(encoding="utf-8")),
                    result.summary,
                )
                for name in csvs:
                    written.setdefault(name, []).append(
                        output.csv_path(name).read_text()
                    )
        self.assertEqual(summaries[0], summaries[1])
        self.assertEqual(summaries[0], summaries[2])
        for name in ("fills", "states"):
            self.assertEqual(written[name][0], written[name][1], name)
        fills = written["fills"][0].splitlines()
        self.assertGreater(len(fills), 1)
        self.assertTrue(all(",fill," in row for row in fills[1:]))
        self.assertNotIn(",fill,", written["responses"][0])

    def test_kuru_coinbase_quoter_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/kuru_coinbase_2026-06-29_010000_011457"
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)

            result = self._simulation(
                output,
                submit_latency_to_md_ms=400,
                cancel_latency_to_md_ms=400,
            ).run(self.REPO_ROOT, cargo=cargo)
            simulation_json = json.loads((Path(tmp) / "simulation.json").read_text())
            strategy_json = json.loads((Path(tmp) / "strategy.json").read_text())
            self.assertEqual(
                simulation_json["strategy_path"],
                str(Path(tmp) / "strategy.json"),
            )
            self.assertNotIn("strategy", simulation_json)
            self.assertEqual(strategy_json["actors"][0]["type"], "Quoter")
            expected_result = self.load_result_fixture(
                expected_dir, json.dumps(result.summary)
            )
            self.assert_summary_pnl_identity(result.summary)
            stats = result.summary["instr_stats"]["KURU1.MONUSDC"]
            self.assertEqual(stats["num_submit_attempts"], 206)
            self.assertEqual(stats["num_cancel_successes"], 181)
            self.assertEqual(stats["num_fills"], 27)
            self.assertEqual(stats["ending_position"], -3_244.5174890000003)
            self.assertEqual(stats["ending_mark_price"], 0.018755)
            self.assertAlmostEqual(result.summary["pnl"], -0.05997891304845382)
            self.assert_matches_path(output.actions_csv, expected_dir / "actions.csv")
            self.assert_matches_path(output.responses_csv, expected_dir / "responses.csv")
            self.assert_matches_path(output.fills_csv, expected_dir / "fills.csv")
            self.assert_matches_path(output.states_csv, expected_dir / "states.csv")
            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            # KURU cancels by venue order ID, so an order waiting for its ack
            # is left alone and the Quoter reconsiders when the ack arrives.
            self.assertEqual(
                {row["trigger_type"] for row in action_rows},
                {"market_data", "fill", "accepted"},
            )
            submit_ids = [
                row["internal_order_id"]
                for row in action_rows
                if row["action_type"] == "submit"
            ]
            self.assertEqual(
                submit_ids,
                [str(index) for index in range(1, len(submit_ids) + 1)],
            )
            cancel = next(row for row in action_rows if row["action_type"] == "cancel")
            self.assertTrue(cancel["price"])
            self.assertTrue(cancel["quantity"])
            self.assertEqual(cancel["order_type"], "limit")
            self.assertEqual(cancel["time_in_force"], "gtc")

            response_rows = self.read_responses_and_fills(output.directory)
            response_types = [row["response_type"] for row in response_rows]
            self.assertEqual(response_types.count("accepted"), 206)
            self.assertEqual(response_types.count("cancel_accepted"), 181)
            self.assertEqual(response_types.count("fill"), 27)
            accepted = next(
                row for row in response_rows if row["response_type"] == "accepted"
            )
            self.assertEqual(accepted["internal_order_id"], "1")
            self.assertEqual(accepted["actor_type"], "Quoter")
            self.assertEqual(accepted["instrument"], "KURU1.MONUSDC")
            self.assertEqual(accepted["side"], "buy")
            self.assertTrue(accepted["price"])
            self.assertTrue(accepted["quantity"])
            self.assertTrue(accepted["remaining_quantity"])
            with output.states_csv.open() as handle:
                state_rows = list(csv.DictReader(handle))
            self.assertEqual(
                [row["state"] for row in state_rows],
                ["normal_paused", "normal"],
            )

    def test_trading_hours_confine_orders_to_their_window(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        # The fixture runs 01:00-01:15 UTC on 2026-06-29: 21:00-21:15 on
        # 2026-06-28 in New York, on daylight saving time (UTC-4).
        open_ns = self.START_NS + 3 * 60 * 1_000_000_000
        close_ns = self.START_NS + 8 * 60 * 1_000_000_000
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            self._simulation(
                output,
                trading_hours=TradingHours("America/New_York", "21:03", "21:08"),
            ).run(self.REPO_ROOT, cargo=cargo)

            strategy_json = json.loads((Path(tmp) / "strategy.json").read_text())
            self.assertEqual(
                strategy_json["trading_hours"],
                {"time_zone": "America/New_York", "start": "21:03", "end": "21:08"},
            )
            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            with output.states_csv.open() as handle:
                state_rows = list(csv.DictReader(handle))

        submits = [row for row in action_rows if row["action_type"] == "submit"]
        self.assertTrue(submits)
        self.assertEqual(int(submits[0]["timestamp"]), open_ns, "quotes as they open")
        self.assertTrue(
            all(int(row["timestamp"]) < close_ns for row in submits),
            "every submit is inside trading hours",
        )
        # A clock tick at a boundary runs before its deadline cycle and applies
        # it, so the boundary's actions can carry the tick's trigger.
        closing = [row for row in action_rows if int(row["timestamp"]) == close_ns]
        self.assertTrue(closing, "closing cancels the resting orders")
        self.assertTrue(all(row["action_type"] == "cancel" for row in closing))
        self.assertEqual(
            [(row["state"], int(row["timestamp"])) for row in state_rows],
            [
                ("normal_outside_trading_hours", self.START_NS),
                ("normal", open_ns),
                ("normal_outside_trading_hours", close_ns),
            ],
        )

    def test_perpl_coinbase_modify_quoter_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES / "simulations/perpl_coinbase_modify_2026-06-29_010000_011457"
        )
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)

            result = self._modify_simulation(output).run(self.REPO_ROOT, cargo=cargo)

            strategy_json = json.loads((Path(tmp) / "strategy.json").read_text())
            self.assertEqual(
                strategy_json["actors"][0]["price_change_mode"],
                "modify",
            )
            simulation_json = json.loads((Path(tmp) / "simulation.json").read_text())
            self.assertEqual(
                simulation_json["simulator"]["modify_latency_to_md_ms"],
                800,
            )
            expected_result = self.load_result_fixture(
                expected_dir, json.dumps(result.summary)
            )
            self.assert_summary_pnl_identity(result.summary)
            stats = result.summary["instr_stats"]["PERPL.MONAUSDP"]
            # A modify is a submit attempt and a cancel attempt: 12 plain
            # submits and 11 plain cancels alongside 171 modifies.
            self.assertEqual(stats["num_submit_attempts"], 183)
            self.assertEqual(stats["num_cancel_attempts"], 182)
            # Four post-only crossings: Perpl's `Change` does both or
            # neither, so each rejects the new order and rolls back the
            # parent's cancel, leaving the parent resting.
            self.assertEqual(stats["num_submit_rejects"], 4)
            self.assertEqual(stats["num_cancel_rejects"], 4)
            self.assertEqual(stats["num_fills"], 1)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assertEqual(stats["ending_position"], -103.0)
            self.assert_matches_path(output.actions_csv, expected_dir / "actions.csv")
            self.assert_matches_path(output.responses_csv, expected_dir / "responses.csv")
            self.assert_matches_path(output.fills_csv, expected_dir / "fills.csv")
            self.assert_matches_path(output.states_csv, expected_dir / "states.csv")

            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            self.assertEqual(
                {row["action_type"] for row in action_rows},
                {"submit", "modify", "cancel"},
            )
            modifies = [row for row in action_rows if row["action_type"] == "modify"]
            self.assertEqual(len(modifies), 171)
            self.assertEqual(
                {(row["order_type"], row["time_in_force"]) for row in modifies},
                {("limit", "gtc")},
            )
            # Every modify creates a new order, so submits and modifies share
            # one run of order IDs.
            new_order_ids = [
                row["internal_order_id"]
                for row in action_rows
                if row["action_type"] in ("submit", "modify")
            ]
            self.assertEqual(
                new_order_ids,
                [str(index) for index in range(1, len(new_order_ids) + 1)],
            )
            response_rows = self.read_responses_and_fills(output.directory)
            reject_details = [
                row["response_detail"]
                for row in response_rows
                if row["response_type"] in ("rejected", "cancel_rejected")
            ]
            # Replace outcomes this window reaches: the new order rests, or the
            # replace rolls back and leaves the parent. A replace whose parent
            # had already left the book is covered by the simulator's unit
            # tests (`replace_of_a_filled_order_rejects_only_the_new_order`).
            self.assertEqual(
                {
                    detail: reject_details.count(detail)
                    for detail in set(reject_details)
                },
                {
                    "post_only_would_cross_resting_liquidity": 4,
                    "atomic cancel/replace batch reverted": 4,
                },
            )
            # Each modify cancels its parent, so almost every cancel
            # acknowledgement belongs to an order no cancel action named.
            cancel_action_ids = {
                row["internal_order_id"]
                for row in action_rows
                if row["action_type"] == "cancel"
            }
            cancel_accepted_ids = {
                row["internal_order_id"]
                for row in response_rows
                if row["response_type"] == "cancel_accepted"
            }
            self.assertEqual(len(cancel_action_ids), 11)
            self.assertEqual(len(cancel_accepted_ids - cancel_action_ids), 167)

    def test_kuru_coinbase_levels_quoter_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES / "simulations/kuru_coinbase_levels_2026-06-29_010000_011457"
        )
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)

            simulation = self._levels_simulation(output)
            depth_id = simulation.strategy.actors[1].id
            result = simulation.run(self.REPO_ROOT, cargo=cargo)

            strategy_json = json.loads((Path(tmp) / "strategy.json").read_text())
            self.assertNotIn("num_levels", strategy_json["actors"][0])
            self.assertEqual(strategy_json["actors"][1]["num_levels"], 3)
            self.assertEqual(strategy_json["actors"][1]["level_spacing"], 0.00001)
            self.load_result_fixture(expected_dir, json.dumps(result.summary))
            self.assert_summary_pnl_identity(result.summary)
            self.assert_matches_path(output.actions_csv, expected_dir / "actions.csv")
            self.assert_matches_path(output.responses_csv, expected_dir / "responses.csv")
            self.assert_matches_path(output.fills_csv, expected_dir / "fills.csv")
            self.assert_matches_path(output.states_csv, expected_dir / "states.csv")
            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            response_rows = self.read_responses_and_fills(output.directory)

        depth_actions = [row for row in action_rows if row["actor_id"] == depth_id]
        depth_submits = [row for row in depth_actions if row["action_type"] == "submit"]
        self.assertEqual(
            {row["action_type"] for row in depth_actions}, {"submit", "cancel"}
        )
        # Every depth order sits on the 10-tick grid.
        for row in depth_submits:
            levels = float(row["price"]) / 0.00001
            self.assertAlmostEqual(levels, round(levels), places=6, msg=row)

        # Replay the depth quoter's orders. An order counts toward its side
        # from its submit until its cancel is sent or it leaves the book;
        # neither side ever holds more than three.
        closed_responses = {"cancel_accepted", "rejected", "expired"}
        events = [
            (int(row["timestamp"]), 1, row["action_type"], row)
            for row in depth_actions
        ] + [
            (int(row["timestamp"]), 0, row["response_type"], row)
            for row in response_rows
            if row["actor_id"] == depth_id
        ]
        live: dict[str, set[str]] = {"buy": set(), "sell": set()}
        cycle_counts: dict[tuple[int, str], dict[str, int]] = {}
        for timestamp, _, kind, row in sorted(events, key=lambda e: e[:2]):
            orders = live[row["side"]]
            order_id = row["internal_order_id"]
            if kind == "submit":
                orders.add(order_id)
            elif kind == "cancel" or kind in closed_responses:
                orders.discard(order_id)
            elif kind == "fill" and float(row["remaining_quantity"]) == 0:
                orders.discard(order_id)
            if kind in ("submit", "cancel"):
                counts = cycle_counts.setdefault((timestamp, row["side"]), {})
                counts[kind] = counts.get(kind, 0) + 1
            self.assertLessEqual(len(orders), 3, (timestamp, row))

        # (cancels, submits) per side per decision. Moving out by one level
        # cancels the innermost order and leaves num_levels - 1, which
        # moving back in tops up with one submit and no cancel; moving in
        # from a full ladder cancels the order left outside it. Only a ladder
        # short of num_levels - 1 is refilled outward, and only an emptied
        # one is rebuilt to num_levels. Near the 20,000 short limit, a sell
        # moved in by one cannot take the room of the sell it cancels until
        # that cancel is confirmed, so the cancel goes out alone and the
        # submit follows in a later decision, if there is still room.
        moves = Counter(
            (counts.get("cancel", 0), counts.get("submit", 0))
            for counts in cycle_counts.values()
        )
        self.assertEqual(
            moves,
            {
                (0, 3): 2,  # the opening ladders
                (1, 0): 10,  # out by one, a sell pulled at a limit, or a cancel
                # whose submit waits for it to be confirmed
                (0, 1): 11,  # back in from num_levels - 1, a refill, or that submit
                (1, 1): 16,  # in by one from a full ladder
                (2, 1): 3,  # out by two from a full ladder
                (2, 2): 1,  # in by two
                (2, 3): 2,  # every order stale: rebuilt
            },
        )
        # The depth quoter only moves when its grid level changes, so it
        # sends far fewer messages than the tight single-level quoter.
        cancels = Counter(
            row["actor_id"] for row in action_rows if row["action_type"] == "cancel"
        )
        self.assertEqual(cancels[depth_id], 38)
        self.assertEqual(sum(cancels.values()) - cancels[depth_id], 187)

    def test_a_paused_strategy_resumes_at_its_pnl_mark_resume_deadline(self) -> None:
        """The run starts paused until Coinbase's midpoint is valid, then waits
        out a 2 s resume delay. It resumes at exactly that deadline, in a cycle
        of its own, not at whichever packet follows it; and a batch case with
        the delay does the same as the run alone, beside a case without it.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        def outputs(directory: Path) -> SimulationOutput:
            return SimulationOutput(directory, SIMULATION_CSVS)

        def simulation(output: SimulationOutput, delay_seconds: float) -> StrategySimulation:
            return self._simulation(
                output,
                submit_latency_to_md_ms=400,
                cancel_latency_to_md_ms=400,
                pnl_mark_resume_delay_seconds=delay_seconds,
            )

        def first_normal_ns(output: SimulationOutput) -> int:
            # States are written as they change, so this is the resume.
            with output.states_csv.open() as handle:
                return next(
                    int(row["timestamp"])
                    for row in csv.DictReader(handle)
                    if row["state"] == "normal"
                )

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            alone = outputs(root / "alone")
            simulation(alone, 2).run(self.REPO_ROOT, cargo=cargo)
            delayed = simulation(outputs(root / "delayed"), 2)
            immediate = simulation(outputs(root / "immediate"), 0)
            StrategySimulationBatch(
                cases=[
                    SimulationCase("delayed", delayed.strategy, delayed.output),
                    SimulationCase("immediate", immediate.strategy, immediate.output),
                ],
                market_data_root=self.FIXTURES / "market_data",
                start_ns=self.START_NS,
                end_ns=self.END_NS,
                simulator=SimulatorConfig(
                    "KURU1.MONUSDC",
                    submit_latency_to_md_ms=400,
                    cancel_latency_to_md_ms=400,
                ),
                instruments=["KURU1.MONUSDC", "COINBASE.MONUSD"],
                tick_sizes={"KURU1.MONUSDC": 0.000001},
                config_json=root / "simulation.json",
            ).run(self.REPO_ROOT, cargo=cargo)

            # With no delay the strategy resumes as soon as the mark is valid.
            deadline = first_normal_ns(immediate.output) + 2_000_000_000
            self.assertEqual(first_normal_ns(alone), deadline)
            with alone.actions_csv.open() as handle:
                actions = list(csv.DictReader(handle))
            first_submit = next(row for row in actions if row["action_type"] == "submit")
            self.assertEqual(first_submit["trigger_type"], "pnl_mark_resume")
            self.assertEqual(int(first_submit["timestamp"]), deadline)
            for produced, expected in [
                (delayed.output.actions_csv, alone.actions_csv),
                (delayed.output.responses_csv, alone.responses_csv),
                (delayed.output.fills_csv, alone.fills_csv),
                (delayed.output.states_csv, alone.states_csv),
            ]:
                self.assertEqual(produced.read_text(), expected.read_text(), produced.name)

    def test_aggressor_in_flight_limit_out_of_reach_trades_as_before(self) -> None:
        """With iterations_max_with_inflights far above iterations_max, in-flight
        quantity never stops the Aggressor, so it trades as it did before that
        quantity counted.

        The Strategy sets no max_short_position here, which would count those
        IOCs. Before an IOC in flight kept the Aggressor from firing again at
        levels that IOC already reaches, a second sell went out behind one in
        flight and the position reached -11,000; now it stops at the 10,000
        limit."""
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            result = self._aggressor_simulation(
                output, max_short_position=None, iterations_max_with_inflights=1e9
            ).run(self.REPO_ROOT, cargo=cargo)
            stats = result.summary["instr_stats"]["KURU1.MONUSDC"]
            self.assertEqual(stats["num_submit_attempts"], 38)
            self.assertEqual(stats["num_fills"], 32)
            self.assertEqual(stats["ending_position"], -10_000.0)
            self.assertAlmostEqual(result.summary["pnl"], -0.0750210000000493)
            with output.actions_csv.open() as handle:
                positions = [float(row["position_instr"]) for row in csv.DictReader(handle)]
            self.assertEqual(min(positions), -10_000.0)

    @staticmethod
    def short_exposure_path(
        output: SimulationOutput,
    ) -> list[tuple[int, float, float, int]]:
        """Replay a run's actions and responses into its short exposure over time.

        Each row is (timestamp, position, short exposure, open sells). A sell
        counts from the action that sends it until the response that ends it:
        a fill of its last unit, an IOC expiry, a confirmed cancel, or a
        reject. A sell whose cancel is pending, or an IOC not answered yet,
        still counts, since either can still fill. Short exposure is
        max(0, open sell quantity - position), as `max_short_position` defines
        it. Responses at a timestamp apply before the actions decided at it.
        """
        with output.actions_csv.open() as handle:
            actions = list(csv.DictReader(handle))
        responses = StrategySimulationTests.read_responses_and_fills(output.directory)
        if any(row["action_type"] == "modify" for row in actions):
            raise ValueError("short_exposure_path does not model modifies")
        events = sorted(
            [(int(row["timestamp"]), 0, index, row) for index, row in enumerate(responses)]
            + [(int(row["timestamp"]), 1, index, row) for index, row in enumerate(actions)],
            key=lambda event: event[:3],
        )
        open_sells: dict[str, float] = {}
        position = 0.0
        path = []
        for timestamp, is_action, _, row in events:
            order_id = row["internal_order_id"]
            if is_action:
                if row["side"] == "sell" and row["action_type"] in ("submit", "ioc_submit"):
                    open_sells[order_id] = float(row["quantity"])
            elif row["response_type"] == "fill":
                position = float(row["position_instr_after_fill"])
                if order_id in open_sells:
                    remaining = float(row["remaining_quantity"])
                    if remaining > 0:
                        open_sells[order_id] = remaining
                    else:
                        del open_sells[order_id]
            elif row["response_type"] in ("expired", "cancel_accepted", "rejected"):
                open_sells.pop(order_id, None)
            exposure = max(0.0, sum(open_sells.values()) - position)
            path.append((timestamp, position, exposure, len(open_sells)))
        return path

    def test_aggressor_short_limit_counts_ioc_sells_still_in_flight(self) -> None:
        """max_short_position counts sell IOCs sent in earlier cycles that the
        venue has not answered yet.

        The Aggressor's own limit (20 iterations of 1,000) is far from binding
        and iterations_max_with_inflights is unset, so only the Strategy's
        5,000 short limit stands in the way. With 1 s to each response, the
        Aggressor sends sell IOCs on later book updates while earlier ones are
        still in flight. Before in-flight IOCs counted, three were outstanding
        at once and filled the position to -7,000.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            result = self._aggressor_simulation(
                output,
                max_short_position=5_000,
                latency_to_md_ms=1_000,
                iterations_max=20,
            ).run(self.REPO_ROOT, cargo=cargo)
            stats = result.summary["instr_stats"]["KURU1.MONUSDC"]
            path = self.short_exposure_path(output)

            # Short exposure reaches the limit and never passes it.
            self.assertEqual(max(exposure for _, _, exposure, _ in path), 5_000.0)
            self.assertEqual(stats["min_position"], -5_000.0)
            # Sell IOCs from different cycles were in flight at once, so the
            # limit held because they counted, not because none overlapped.
            self.assertGreaterEqual(max(open_sells for *_, open_sells in path), 2)
            self.assertEqual(stats["num_submit_attempts"], 24)
            self.assertEqual(stats["num_fills"], 17)
            self.assertEqual(stats["ending_position"], -5_000.0)

    def test_quoter_short_limit_counts_sells_until_their_cancel_is_confirmed(
        self,
    ) -> None:
        """max_short_position counts a sell whose cancel the venue has not
        confirmed, so a Quoter in cancel_and_submit mode near the limit sends
        the replacement ask only once the old one is gone.

        Cancels take 2 s to confirm and submits 0.4 s, against a 3,000 short
        limit the Quoter's own 10 iterations of 1,000 never reach. Before
        pending cancels counted, the replacement went out at once, the old ask
        filled before its cancel landed, and the position reached -3,244.5.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)
            result = self._simulation(
                output,
                submit_latency_to_md_ms=400,
                cancel_latency_to_md_ms=2_000,
                iterations_max=10,
                max_short_position=3_000,
            ).run(self.REPO_ROOT, cargo=cargo)
            stats = result.summary["instr_stats"]["KURU1.MONUSDC"]
            path = self.short_exposure_path(output)

            self.assertEqual(max(exposure for _, _, exposure, _ in path), 3_000.0)
            self.assertEqual(stats["min_position"], -3_000.0)
            with output.actions_csv.open() as handle:
                sell_cancels = [
                    row
                    for row in csv.DictReader(handle)
                    if row["action_type"] == "cancel" and row["side"] == "sell"
                ]
            # The Quoter repriced its ask through cancels while near the limit.
            self.assertEqual(len(sell_cancels), 9)
            self.assertEqual(stats["num_submit_attempts"], 208)
            self.assertEqual(stats["num_cancel_successes"], 175)
            self.assertEqual(stats["num_fills"], 34)

    def test_kuru_coinbase_aggressor_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES
            / "simulations/kuru_coinbase_aggressor_2026-06-29_010000_011457"
        )
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)

            result = self._aggressor_simulation(output).run(self.REPO_ROOT, cargo=cargo)
            expected_result = self.load_result_fixture(
                expected_dir, json.dumps(result.summary)
            )
            self.assert_summary_pnl_identity(result.summary)
            stats = result.summary["instr_stats"]["KURU1.MONUSDC"]
            self.assertEqual(stats["num_submit_attempts"], 38)
            self.assertEqual(stats["num_cancel_successes"], 0)
            self.assertEqual(stats["num_fills"], 32)
            self.assertEqual(stats["ending_position"], -10_000.0)
            self.assertEqual(stats["ending_mark_price"], 0.018755)
            self.assertAlmostEqual(result.summary["pnl"], -0.0750210000000493)
            # Every fill takes, at KURU1's 2 bps: 0.120021 on 600.105 of notional.
            with output.fills_csv.open() as handle:
                fees = sum(float(row["fee_quote"]) for row in csv.DictReader(handle))
            self.assertAlmostEqual(fees, 0.120021)
            self.assert_matches_path(output.actions_csv, expected_dir / "actions.csv")
            self.assert_matches_path(output.responses_csv, expected_dir / "responses.csv")
            self.assert_matches_path(output.fills_csv, expected_dir / "fills.csv")
            self.assert_matches_path(output.states_csv, expected_dir / "states.csv")
            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            self.assertTrue(action_rows)
            self.assertEqual({row["actor_type"] for row in action_rows}, {"Aggressor"})
            self.assertEqual({row["prod_strategy_id"] for row in action_rows}, {"0"})
            self.assertEqual({row["action_type"] for row in action_rows}, {"ioc_submit"})
            self.assertEqual(
                {row["trigger_type"] for row in action_rows},
                {"market_data", "fill"},
            )
            self.assertEqual({row["time_in_force"] for row in action_rows}, {"ioc"})
            self.assertEqual(
                [row["internal_order_id"] for row in action_rows],
                [str(index) for index in range(1, len(action_rows) + 1)],
            )
            action_timestamps = {
                row["internal_order_id"]: int(row["timestamp"]) for row in action_rows
            }

            response_rows = self.read_responses_and_fills(output.directory)
            response_types = [row["response_type"] for row in response_rows]
            self.assertEqual(response_types.count("accepted"), 38)
            self.assertEqual(response_types.count("fill"), 32)
            self.assertEqual(response_types.count("expired"), 6)
            self.assertEqual({row["prod_strategy_id"] for row in response_rows}, {"0"})
            response_deltas_ns = {
                int(row["timestamp"]) - action_timestamps[row["internal_order_id"]]
                for row in response_rows
            }
            self.assertEqual(response_deltas_ns, {400_000_000})
            with output.states_csv.open() as handle:
                state_rows = list(csv.DictReader(handle))
            self.assertEqual(
                [row["state"] for row in state_rows],
                ["normal_paused", "normal"],
            )

    def test_perpl_midpoint_quoter_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES
            / "simulations/perpl_midpoint_2026-06-29_042000_043500"
        )
        with TemporaryDirectory() as tmp:
            output = SimulationOutput(Path(tmp), SIMULATION_CSVS)

            result = self._perpl_simulation(output).run(self.REPO_ROOT, cargo=cargo)
            expected_result = self.load_result_fixture(
                expected_dir, json.dumps(result.summary)
            )
            self.assert_summary_pnl_identity(result.summary)
            stats = result.summary["instr_stats"]["PERPL.MONAUSDP"]
            self.assertEqual(stats["num_submit_attempts"], 599)
            self.assertEqual(stats["num_cancel_successes"], 576)
            self.assertEqual(stats["num_fills"], 21)
            self.assertEqual(stats["ending_position"], 8.0)
            self.assertEqual(stats["ending_mark_price"], 0.018885)
            self.assertAlmostEqual(result.summary["pnl"], -0.04228514269999961)
            self.assert_matches_path(output.actions_csv, expected_dir / "actions.csv")
            self.assert_matches_path(output.responses_csv, expected_dir / "responses.csv")
            self.assert_matches_path(output.fills_csv, expected_dir / "fills.csv")
            self.assert_matches_path(output.states_csv, expected_dir / "states.csv")
            with output.actions_csv.open() as handle:
                action_rows = list(csv.DictReader(handle))
            self.assertEqual(len(action_rows), 1175)
            self.assertEqual({row["actor_type"] for row in action_rows}, {"Quoter"})
            self.assertEqual({row["prod_strategy_id"] for row in action_rows}, {"0"})
            self.assertEqual({row["instrument"] for row in action_rows}, {"PERPL.MONAUSDP"})
            # Perpl cancels by venue order ID, so an order waiting for its ack
            # is left alone and the Quoter reconsiders when the ack arrives.
            self.assertEqual(
                {row["trigger_type"] for row in action_rows},
                {"market_data", "fill", "accepted"},
            )
            self.assertEqual(
                [
                    row["internal_order_id"]
                    for row in action_rows
                    if row["action_type"] == "submit"
                ],
                [
                    str(index)
                    for index in range(
                        1,
                        result.summary["instr_stats"]["PERPL.MONAUSDP"][
                            "num_submit_attempts"
                        ]
                        + 1,
                    )
                ],
            )
            self.assertEqual(
                {row["strategy_mode"] for row in action_rows},
                {"normal", "normal_paused"},
            )

            response_rows = self.read_responses_and_fills(output.directory)
            response_types = [row["response_type"] for row in response_rows]
            self.assertEqual(response_types.count("accepted"), 598)
            self.assertEqual(response_types.count("cancel_accepted"), 576)
            self.assertEqual(response_types.count("fill"), 21)
            self.assertEqual({row["prod_strategy_id"] for row in response_rows}, {"0"})
            accepted = next(
                row for row in response_rows if row["response_type"] == "accepted"
            )
            self.assertEqual(accepted["internal_order_id"], "1")
            self.assertEqual(accepted["actor_type"], "Quoter")
            self.assertEqual(accepted["instrument"], "PERPL.MONAUSDP")
            self.assertEqual(accepted["side"], "buy")
            self.assertTrue(accepted["price"])
            self.assertTrue(accepted["quantity"])
            self.assertTrue(accepted["remaining_quantity"])
            with output.states_csv.open() as handle:
                state_rows = list(csv.DictReader(handle))
            self.assertEqual(state_rows[0]["state"], "normal")
            self.assertEqual(state_rows[-1]["state"], "normal")
            self.assertEqual({row["state"] for row in state_rows}, {"normal", "normal_paused"})
            self.assertIn("false", {row["fair_value_is_valid"] for row in state_rows})

    def test_kuru_monusdc_20260628_simulation_matches_fixtures(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES
            / "simulations/kuru_monusdc_20260628"
        )
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["start_ns"], 1_782_658_800_000_000_000)
        self.assertEqual(expected_config["end_ns"], 1_782_660_599_000_000_000)
        self.assertEqual(expected_config["strategy_path"], "strategy.json")
        self.assertNotIn("strategy", expected_config)
        self.assertEqual(expected_config["simulator"]["submit_latency_to_md_ms"], 400)
        self.assertEqual(expected_config["simulator"]["cancel_latency_to_md_ms"], 400)
        self.assertEqual(
            expected_strategy["actors"][0]["valuation"],
            "LinearCombination:1d31ebfac90b6b4e",
        )

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = dict(expected_config)
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            shutil.copyfile(expected_strategy_path, tmp_path / "strategy.json")

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            expected_result = self.load_result_fixture(expected_dir, completed.stdout)
            self.assert_summary_pnl_identity(expected_result)
            stats = expected_result["instr_stats"]["KURU1.MONUSDC"]
            self.assertEqual(stats["num_submit_attempts"], 641)
            self.assertEqual(stats["num_cancel_successes"], 623)
            self.assertEqual(stats["num_fills"], 28)
            self.assertEqual(stats["ending_position"], -107_191.660946)
            self.assertEqual(stats["ending_mark_price"], 0.0188635)
            self.assertAlmostEqual(expected_result["pnl"], -7.747874844584203)
            self.assert_matches_fixture(tmp_path, expected_dir, "actions.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "responses.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "fills.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "states.csv")
            with (tmp_path / "states.csv").open() as handle:
                state_rows = list(csv.DictReader(handle))
            self.assertEqual(
                [row["state"] for row in state_rows],
                ["normal"],
            )
            self.assertEqual(
                {row["fair_value_is_valid"] for row in state_rows},
                {"true"},
            )

    def test_kuru_monusdc_20260628_multi_strategy_simulation_matches_fixtures(
        self,
    ) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/kuru_monusdc_20260628_multi_strategy"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        self.assertEqual(expected_config["start_ns"], 1_782_658_800_000_000_000)
        self.assertEqual(expected_config["end_ns"], 1_782_659_100_000_000_000)
        self.assertNotIn("strategy_path", expected_config)
        self.assertNotIn("output", expected_config)
        self.assertEqual(
            [case["name"] for case in expected_config["strategy_cases"]],
            [
                "edge_3",
                "edge_3_clone",
                "edge_3_prop_improve_0_2",
                "edge_3_submit_then_cancel",
                "edge_5",
            ],
        )

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = json.loads(json.dumps(expected_config))
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            for case in config["strategy_cases"]:
                case_name = case["name"]
                case["strategy_path"] = str(expected_dir / case_name / "strategy.json")
                case["output"] = {
                    "actions_csv": str(tmp_path / case_name / "actions.csv"),
                    "responses_csv": str(tmp_path / case_name / "responses.csv"),
                    "states_csv": str(tmp_path / case_name / "states.csv"),
                    "fills_csv": str(tmp_path / case_name / "fills.csv"),
                }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            self.assert_matches_json(completed.stdout, expected_dir / "summary.json")
            expected_summary = json.loads(
                (expected_dir / "summary.json").read_text()
            )
            self.assertEqual(
                expected_summary["strategies"]["edge_3"],
                expected_summary["strategies"]["edge_3_clone"],
            )
            self.assertNotEqual(
                expected_summary["strategies"]["edge_3"],
                expected_summary["strategies"]["edge_5"],
            )
            self.assertNotEqual(
                expected_summary["strategies"]["edge_3"],
                expected_summary["strategies"]["edge_3_prop_improve_0_2"],
            )
            self.assertNotEqual(
                expected_summary["strategies"]["edge_3"],
                expected_summary["strategies"]["edge_3_submit_then_cancel"],
            )
            for strategy_summary in expected_summary["strategies"].values():
                self.assert_summary_pnl_identity(strategy_summary)
            self.assertEqual(
                expected_summary["strategies"]["edge_3"]["instr_stats"]["KURU1.MONUSDC"][
                    "num_submit_attempts"
                ],
                113,
            )
            self.assertEqual(
                expected_summary["strategies"]["edge_3_prop_improve_0_2"]["instr_stats"][
                    "KURU1.MONUSDC"
                ]["num_submit_attempts"],
                96,
            )
            self.assertEqual(
                expected_summary["strategies"]["edge_3_submit_then_cancel"]["instr_stats"][
                    "KURU1.MONUSDC"
                ]["num_submit_attempts"],
                113,
            )
            self.assertEqual(
                expected_summary["strategies"]["edge_5"]["instr_stats"]["KURU1.MONUSDC"][
                    "num_submit_attempts"
                ],
                160,
            )
            for case_name in [
                "edge_3",
                "edge_3_clone",
                "edge_3_prop_improve_0_2",
                "edge_3_submit_then_cancel",
                "edge_5",
            ]:
                for filename in ["actions.csv", "responses.csv", "fills.csv", "states.csv"]:
                    self.assert_matches_path(
                        tmp_path / case_name / filename,
                        expected_dir / case_name / filename,
                    )
            self.assertEqual(
                (tmp_path / "edge_3" / "actions.csv").read_text(),
                (tmp_path / "edge_3_clone" / "actions.csv").read_text(),
            )
            for filename in ["responses.csv", "fills.csv"]:
                self.assertEqual(
                    (tmp_path / "edge_3" / filename).read_text(),
                    (tmp_path / "edge_3_clone" / filename).read_text(),
                    filename,
                )
            self.assertNotEqual(
                (tmp_path / "edge_3" / "actions.csv").read_text(),
                (tmp_path / "edge_3_prop_improve_0_2" / "actions.csv").read_text(),
            )
            self.assertNotEqual(
                (tmp_path / "edge_3" / "actions.csv").read_text(),
                (tmp_path / "edge_3_submit_then_cancel" / "actions.csv").read_text(),
            )
            self.assertNotEqual(
                (tmp_path / "edge_3" / "actions.csv").read_text(),
                (tmp_path / "edge_5" / "actions.csv").read_text(),
            )

    def test_hellotrade_btcusdcp_simulation_matches_fixtures(self) -> None:
        """A Quoter on HELLOTRADE.BTCUSDCP, a level venue, with a 0.5 bp edge
        so that it meets HelloTrade's own offers.

        The minute is inside a burst of 0.0002 BTC buys. One prints at
        81665.74, through our ask at 81664.7, and fills it for the 0.0002
        traded rather than its whole size. As the price falls, eight images
        show an ask priced through one of our bids, and each fills it for the
        quantity of that ask, about 0.00026 BTC: a HelloTrade level is almost
        always one order. Three post-only bids priced through the best ask are
        rejected, one against an ask a bid of ours already took.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = (
            self.FIXTURES / "simulations/hellotrade_btcusdcp_2026-10-22_135645_135745"
        )
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        self.assertEqual(expected_config["simulator"]["instrument"], "HELLOTRADE.BTCUSDCP")
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_strategy["actors"][0]["baseline_edge_bps"], 0.5)
        # A quoting grid of its own rather than the venue tick: one step is
        # 0.06 bps against the 0.5 bps edge, so a reprice moves a meaningful
        # fraction of it instead of a single tick.
        self.assertEqual(expected_strategy["actors"][0]["level_spacing"], 0.5)
        self.assertNotIn("level_cancel_ahead_exponent", expected_config["simulator"])

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = dict(expected_config)
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            shutil.copyfile(expected_strategy_path, tmp_path / "strategy.json")

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            expected_result = self.load_result_fixture(expected_dir, completed.stdout)
            self.assert_summary_pnl_identity(expected_result)
            stats = expected_result["instr_stats"]["HELLOTRADE.BTCUSDCP"]
            self.assertEqual(stats["num_submit_rejects"], 3)
            self.assertEqual(stats["num_fills"], 9)
            self.assertAlmostEqual(stats["pass_volume"], 0.00231447)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assert_matches_fixture(tmp_path, expected_dir, "actions.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "responses.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "fills.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "states.csv")
            responses = self.read_responses_and_fills(tmp_path)
            rejects = [row for row in responses if row["response_type"] == "rejected"]
            self.assertEqual(
                {row["response_detail"] for row in rejects},
                {
                    "post_only_would_cross_resting_liquidity",
                    "post_only_would_cross_simulated_liquidity",
                },
            )
            for row in rejects:
                self.assertEqual(row["side"], "buy")
                self.assertGreaterEqual(float(row["price"]), float(row["best_ask_price"]))
            fills = [row for row in responses if row["response_type"] == "fill"]
            (fill,) = [row for row in fills if row["side"] == "sell"]
            # On the 0.5 quoting grid, not the 0.1 venue tick.
            self.assertEqual(fill["price"], "81665")
            self.assertEqual(fill["quantity"], "0.0002")
            self.assertEqual(fill["remaining_quantity"], "0.0008")
            bids = [row for row in fills if row["side"] == "buy"]
            self.assertEqual(len(bids), 8)
            for bid in bids:
                self.assertLess(float(bid["quantity"]), 0.0003)

    def test_binance_btcusdt_simulation_matches_fixtures(self) -> None:
        """A Quoter on BINANCE.BTCUSDT, a level venue, at 0.25 bp either side of
        Binance's own midpoint, 0.001 BTC a side: close enough that its quotes
        rest on the 20 levels Binance shows.

        45 fills over the minute: 29 from trades printing through our bids and
        asks, each for no more than the trade's quantity, 15 from trades at an
        order's own price, and one from an image showing an ask under a bid of
        ours. At 22:22:46 a bid at 80466 joins behind 0.02407 BTC; trades of
        0.008, 0.004, 0.008 and 0.004 there take the 0.024 ahead of it, and the
        next fifteen fill it. Four post-only orders reach the simulator after
        the market moved through them and are rejected.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/binance_btcusdt_2026-10-25_222220_222320"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["simulator"]["instrument"], "BINANCE.BTCUSDT")
        self.assertEqual(expected_config["instruments"], ["BINANCE.BTCUSDT"])
        (quoter,) = expected_strategy["actors"]
        self.assertEqual(quoter["instrument"], "BINANCE.BTCUSDT")
        self.assertEqual(quoter["quantity"], 0.001)
        self.assertEqual(quoter["baseline_edge_bps"], 0.25)
        (valuation,) = [
            signal for signal in expected_strategy["signals"] if signal["id"] == quoter["valuation"]
        ]
        self.assertEqual(valuation["type"], "Midpoint")
        self.assertEqual(valuation["instrument"], "BINANCE.BTCUSDT")

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = dict(expected_config)
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            shutil.copyfile(expected_strategy_path, tmp_path / "strategy.json")

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            expected_result = self.load_result_fixture(expected_dir, completed.stdout)
            self.assert_summary_pnl_identity(expected_result)
            stats = expected_result["instr_stats"]["BINANCE.BTCUSDT"]
            self.assertEqual(stats["num_fills"], 45)
            self.assertAlmostEqual(stats["pass_volume"], 0.00891)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assertEqual(stats["num_submit_rejects"], 4)
            self.assert_matches_fixture(tmp_path, expected_dir, "actions.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "responses.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "fills.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "states.csv")
            responses = self.read_responses_and_fills(tmp_path)
            accepted = {
                row["internal_order_id"]: row
                for row in responses
                if row["response_type"] == "accepted"
            }
            fills = [row for row in responses if row["response_type"] == "fill"]
            for fill in fills:
                order = accepted[fill["internal_order_id"]]
                self.assertEqual(fill["side"], order["side"])
                self.assertEqual(fill["price"], order["price"])
            self.assertEqual({fill["side"] for fill in fills}, {"buy", "sell"})
            filled = Counter()
            for fill in fills:
                filled[fill["internal_order_id"]] += float(fill["quantity"])
            self.assertLessEqual(max(filled.values()), 0.001 + 1e-12)
            queued = [fill for fill in fills if fill["price"] == "80466"]
            self.assertEqual(len(queued), 15)
            self.assertEqual(queued[-1]["remaining_quantity"], "0")
            for reject in (row for row in responses if row["response_type"] == "rejected"):
                self.assertEqual(reject["response_detail"], "post_only_would_cross_resting_liquidity")
                if reject["side"] == "buy":
                    self.assertGreaterEqual(float(reject["price"]), float(reject["best_ask_price"]))
                else:
                    self.assertLessEqual(float(reject["price"]), float(reject["best_bid_price"]))

    def test_binance_btcusdtp_simulation_matches_fixtures(self) -> None:
        """The same Quoter on BINANCE.BTCUSDTP, Binance's BTC perpetual: 0.25 bp
        either side of its own midpoint, 0.001 BTC a side.

        32 fills over the minute, 27 from trades printing through our bids and
        asks and 4 from images showing a bid above one of our asks. At
        13:35:37 a bid at 81867.6 joins behind 0.001 BTC; a 0.001 trade there
        takes it, and the next fills the bid. 86 orders join behind real
        quantity, so images split their cancels. The perpetual moves faster
        than the 50 ms request latency often enough that ten post-only orders
        arrive already crossed and are rejected.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/binance_btcusdtp_2026-10-22_133500_133600"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["simulator"]["instrument"], "BINANCE.BTCUSDTP")
        self.assertEqual(expected_config["instruments"], ["BINANCE.BTCUSDTP"])
        (quoter,) = expected_strategy["actors"]
        self.assertEqual(quoter["instrument"], "BINANCE.BTCUSDTP")
        self.assertEqual(quoter["quantity"], 0.001)
        self.assertEqual(quoter["baseline_edge_bps"], 0.25)
        (valuation,) = [
            signal for signal in expected_strategy["signals"] if signal["id"] == quoter["valuation"]
        ]
        self.assertEqual(valuation["type"], "Midpoint")
        self.assertEqual(valuation["instrument"], "BINANCE.BTCUSDTP")

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = dict(expected_config)
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            shutil.copyfile(expected_strategy_path, tmp_path / "strategy.json")

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            expected_result = self.load_result_fixture(expected_dir, completed.stdout)
            self.assert_summary_pnl_identity(expected_result)
            stats = expected_result["instr_stats"]["BINANCE.BTCUSDTP"]
            self.assertEqual(stats["num_fills"], 32)
            self.assertAlmostEqual(stats["pass_volume"], 0.032)
            self.assertEqual(stats["aggr_volume"], 0.0)
            self.assertEqual(stats["num_submit_rejects"], 10)
            self.assert_matches_fixture(tmp_path, expected_dir, "actions.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "responses.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "fills.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "states.csv")
            responses = self.read_responses_and_fills(tmp_path)
            accepted = {
                row["internal_order_id"]: row
                for row in responses
                if row["response_type"] == "accepted"
            }
            fills = [row for row in responses if row["response_type"] == "fill"]
            for fill in fills:
                order = accepted[fill["internal_order_id"]]
                self.assertEqual(fill["side"], order["side"])
                self.assertEqual(fill["price"], order["price"])
            self.assertEqual({fill["side"] for fill in fills}, {"buy", "sell"})
            filled = Counter()
            for fill in fills:
                filled[fill["internal_order_id"]] += float(fill["quantity"])
            self.assertLessEqual(max(filled.values()), 0.001 + 1e-12)
            (queued,) = [fill for fill in fills if fill["price"] == "81867.6"]
            self.assertEqual(queued["quantity"], "0.001")
            for reject in (row for row in responses if row["response_type"] == "rejected"):
                self.assertEqual(reject["response_detail"], "post_only_would_cross_resting_liquidity")
                if reject["side"] == "buy":
                    self.assertGreaterEqual(float(reject["price"]), float(reject["best_ask_price"]))
                else:
                    self.assertLessEqual(float(reject["price"]), float(reject["best_bid_price"]))

    def run_level_venue_quoter(self, fixture: str, instrument: str) -> tuple[dict, list[dict]]:
        """Run a level venue's Quoter fixture: 0.25 bp either side of the
        venue's own midpoint, 0.001 BTC a side, over 02:30:20-02:31:20 UTC on
        2026-10-26. Replay starts at the recording's start, so the book is
        seeded from the snapshot the venue sent on subscribe.

        Checks what holds on every level venue, and returns the instrument's
        stats and the responses for the venue's own checks: fills come at the
        order's price and side, for no more than its size, and only post-only
        orders crossing the book are rejected, against the venue's liquidity
        or what our orders already took from it. A `modify` Quoter's new order
        is also rejected when the order it replaces has already left the book.
        """
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations" / f"{fixture}_2026-10-26_023020_023120"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"
        expected_strategy = json.loads(expected_strategy_path.read_text())
        self.assertEqual(expected_config["simulator"]["instrument"], instrument)
        self.assertEqual(expected_config["instruments"], [instrument])
        self.assertLess(expected_config["init_ns"], expected_config["start_ns"])
        (quoter,) = expected_strategy["actors"]
        self.assertEqual(quoter["instrument"], instrument)
        self.assertEqual(quoter["quantity"], 0.001)
        self.assertEqual(quoter["baseline_edge_bps"], 0.25)
        (valuation,) = [
            signal for signal in expected_strategy["signals"] if signal["id"] == quoter["valuation"]
        ]
        self.assertEqual(valuation["type"], "Midpoint")
        self.assertEqual(valuation["instrument"], instrument)

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = dict(expected_config)
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            shutil.copyfile(expected_strategy_path, tmp_path / "strategy.json")

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )
            self.assertEqual(
                completed.returncode,
                0,
                "strategy simulation failed\n"
                f"stdout:\n{completed.stdout}\n"
                f"stderr:\n{completed.stderr}",
            )

            expected_result = self.load_result_fixture(expected_dir, completed.stdout)
            self.assert_summary_pnl_identity(expected_result)
            self.assert_matches_fixture(tmp_path, expected_dir, "actions.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "responses.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "fills.csv")
            self.assert_matches_fixture(tmp_path, expected_dir, "states.csv")
            responses = self.read_responses_and_fills(tmp_path)

        stats = expected_result["instr_stats"][instrument]
        self.assertEqual(stats["aggr_volume"], 0.0)
        accepted = {
            row["internal_order_id"]: row for row in responses if row["response_type"] == "accepted"
        }
        fills = [row for row in responses if row["response_type"] == "fill"]
        self.assertEqual(len(fills), stats["num_fills"])
        self.assertEqual({fill["side"] for fill in fills}, {"buy", "sell"})
        filled = Counter()
        for fill in fills:
            order = accepted[fill["internal_order_id"]]
            self.assertEqual(fill["side"], order["side"])
            self.assertEqual(fill["price"], order["price"])
            filled[fill["internal_order_id"]] += float(fill["quantity"])
        self.assertLessEqual(max(filled.values()), 0.001 + 1e-12)
        for reject in (row for row in responses if row["response_type"] == "rejected"):
            if (
                quoter["price_change_mode"] == "modify"
                and reject["response_detail"] == "replaced order already left the book"
            ):
                continue
            self.assertIn(
                reject["response_detail"],
                {
                    "post_only_would_cross_resting_liquidity",
                    "post_only_would_cross_simulated_liquidity",
                },
            )
            if reject["side"] == "buy":
                self.assertGreaterEqual(float(reject["price"]), float(reject["best_ask_price"]))
            else:
                self.assertLessEqual(float(reject["price"]), float(reject["best_bid_price"]))
        return stats, responses

    @staticmethod
    def fills_at(responses: list[dict], price: str) -> list[dict]:
        return [row for row in responses if row["response_type"] == "fill" and row["price"] == price]

    def test_bybit_btcusdt_simulation_matches_fixtures(self) -> None:
        """BYBIT.BTCUSDT, a level venue that sends changes to its levels after
        the trades that move them.

        13 fills, 10 orders filled in full. At 02:30:37.250 a bid at 79624.1
        that joined at the front of an empty level 21 ms earlier fills on a
        0.001256 sell there. Its 14 post-only crosses hold sides but never
        stop the strategy: expected rejects stop it only by their own run.
        """
        stats, responses = self.run_level_venue_quoter("bybit_btcusdt", "BYBIT.BTCUSDT")
        self.assertEqual(stats["num_fills"], 13)
        self.assertAlmostEqual(stats["pass_volume"], 0.01)
        self.assertEqual(stats["num_submit_rejects"], 14)
        (queued,) = self.fills_at(responses, "79624.1")
        self.assertEqual((queued["side"], queued["quantity"]), ("buy", "0.001"))

    def test_bybit_btcusdtp_simulation_matches_fixtures(self) -> None:
        """BYBIT.BTCUSDTP, Bybit's BTC perpetual. Its book is dense enough
        that our orders often join behind real quantity, and the minute is
        quiet at 0.25 bp: six fills, three each side. The first two are a
        trade printing through our ask and, at 02:30:25.186, a change showing
        an ask at our bid's price.
        """
        stats, responses = self.run_level_venue_quoter("bybit_btcusdtp", "BYBIT.BTCUSDTP")
        self.assertEqual(stats["num_fills"], 6)
        self.assertAlmostEqual(stats["pass_volume"], 0.006)
        self.assertEqual(stats["num_submit_rejects"], 13)

    def test_coinbase_btcusd_simulation_matches_fixtures(self) -> None:
        """COINBASE.BTCUSD, a level venue whose changes usually show a trade
        before the trade itself arrives, by 14 ms at the median.

        13 fills, 0.01200008 BTC, 10 of them from changes showing the other
        side at or through our quotes. At 02:30:27.294 a 0.00262 buy prints at
        our ask at 79483.02 after the change that showed it, and fills it in
        full: nothing real was ahead of it. A bid at 79511.54 fills at
        02:30:37.193 on a change showing an ask at 79511.18 under it, 40 ms
        before the 0.00503 sell that printed at its price.
        """
        stats, responses = self.run_level_venue_quoter("coinbase_btcusd", "COINBASE.BTCUSD")
        self.assertEqual(stats["num_fills"], 13)
        self.assertAlmostEqual(stats["pass_volume"], 0.01200008)
        self.assertEqual(stats["num_submit_rejects"], 9)
        (ask,) = self.fills_at(responses, "79483.02")
        self.assertEqual((ask["side"], ask["quantity"]), ("sell", "0.001"))

    def test_hyperliquid_btcusdcp_simulation_matches_fixtures(self) -> None:
        """HYPERLIQUID.BTCUSDCP, a level venue that sends an image of 20
        levels a side, each block's a tenth of a millisecond before that
        block's trades. The Quoter reprices with modifies, which Hyperliquid
        lets it send before the last one is answered.

        11 fills on a $1 tick, 17 submits and 58 modifies. Seven submits
        reach the book after the price has moved through them and are
        rejected as post-only crossings. Seven modifies name an order that
        filled before the modify arrived, or the new order of such a modify,
        and are rejected because it already left the book. Three post-only
        sells rejected from 02:30:53.426 to 02:30:54.572 hold the sell side for
        the rest of the minute. No modify crosses in this minute; the
        simulator's unit tests cover one.
        """
        stats, responses = self.run_level_venue_quoter(
            "hyperliquid_btcusdcp", "HYPERLIQUID.BTCUSDCP"
        )
        self.assertEqual(stats["num_fills"], 11)
        self.assertAlmostEqual(stats["pass_volume"], 0.01)
        self.assertEqual(stats["num_submit_rejects"], 14)
        details = Counter(
            row["response_detail"] for row in responses if row["response_type"] == "rejected"
        )
        self.assertEqual(
            details,
            {
                "post_only_would_cross_resting_liquidity": 7,
                "replaced order already left the book": 7,
            },
        )


    def test_lighter_btcusdcp_simulation_matches_fixtures(self) -> None:
        """LIGHTER.BTCUSDCP, a level venue that sends changes after its
        trades. Its touch is often 0.0002 BTC, so sells sweep several levels
        and fill our bids from trades priced through them, 22 of the 35
        fills. One sweep at 02:30:36.027 fills a bid at 79598.3 in six trades.
        The other 13 come from changes showing the other side at or through
        our quotes, often several 0.0002 levels for one order. On Lighter a
        change that crosses an order whose cancel is in flight fills nothing.
        """
        stats, responses = self.run_level_venue_quoter("lighter_btcusdcp", "LIGHTER.BTCUSDCP")
        self.assertEqual(stats["num_fills"], 35)
        self.assertAlmostEqual(stats["pass_volume"], 0.01618)
        self.assertEqual(stats["num_submit_rejects"], 7)
        swept = self.fills_at(responses, "79598.3")
        self.assertEqual(len(swept), 6)
        self.assertEqual(swept[-1]["remaining_quantity"], "0")

    def test_okx_btcusdt_simulation_matches_fixtures(self) -> None:
        """OKX.BTCUSDT, a level venue that sends changes after its trades.
        Its prints are small, so changes showing the other side through our
        quotes as the price moves fill more: 21 fills over 17 orders. Six
        post-only quotes arrive crossed within ten seconds by 02:30:29.787;
        they hold the side but do not stop the strategy, as expected rejects
        stop it only by their own run.
        """
        stats, _ = self.run_level_venue_quoter("okx_btcusdt", "OKX.BTCUSDT")
        self.assertEqual(stats["num_fills"], 21)
        self.assertAlmostEqual(stats["pass_volume"], 0.01609815)
        self.assertEqual(stats["num_submit_rejects"], 11)

    def test_okx_btcusdtp_simulation_matches_fixtures(self) -> None:
        """OKX.BTCUSDTP, OKX's BTC swap, quantities in BTC rather than
        contracts. 66 fills over 19 orders, many orders joining behind real
        quantity. Two fills come from trades at the order's own price once
        the quantity ahead had gone: 0.0002 at 79558.8 and at 79556.6.
        At 02:30:21.195, short 0.004, the Quoter moves its 0.001 ask; the
        replacement waits for the old ask's cancel to be confirmed, since both
        could fill and reach 0.006 against the 0.005 short limit.
        """
        stats, responses = self.run_level_venue_quoter("okx_btcusdtp", "OKX.BTCUSDTP")
        self.assertEqual(stats["num_fills"], 66)
        self.assertAlmostEqual(stats["pass_volume"], 0.019)
        self.assertEqual(stats["num_submit_rejects"], 13)
        for price, quantity in [("79558.8", "0.0002"), ("79556.6", "0.0002")]:
            self.assertIn(quantity, [fill["quantity"] for fill in self.fills_at(responses, price)])

    def test_kuru_monusdc_20260628_simulation_rejects_cutoff_tail(self) -> None:
        cargo = shutil.which("cargo")
        if cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")

        expected_dir = self.FIXTURES / "simulations/kuru_monusdc_20260628"
        expected_config = json.loads((expected_dir / "simulation.json").read_text())
        expected_strategy_path = expected_dir / "strategy.json"

        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            config = dict(expected_config)
            config["market_data_root"] = str(self.FIXTURES / "market_data")
            config["end_ns"] = 1_782_666_000_000_000_000
            config["output"] = {
                "actions_csv": str(tmp_path / "actions.csv"),
                "responses_csv": str(tmp_path / "responses.csv"),
                "states_csv": str(tmp_path / "states.csv"),
                "fills_csv": str(tmp_path / "fills.csv"),
            }
            config_path = tmp_path / "simulation.json"
            config_path.write_text(
                json.dumps(config, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            shutil.copyfile(expected_strategy_path, tmp_path / "strategy.json")

            completed = run_strategy_simulation_binary(
                config_path, self.REPO_ROOT, cargo=cargo
            )

            self.assertNotEqual(completed.returncode, 0)
            self.assertIn(
                "data for BINANCE.MONUSDTP cuts off before replay end "
                "1782666000000000000",
                completed.stderr,
            )
            self.assertIn(
                "latest discovered segment ends at 1782660599243000000",
                completed.stderr,
            )

    def _simulation(
        self,
        output: SimulationOutput,
        *,
        submit_latency_to_md_ms: int = 0,
        cancel_latency_to_md_ms: int = 0,
        fill_delta_vs_md_ms: int = 0,
        baseline_edge_bps: float = 0.5,
        pnl_mark_resume_delay_seconds: float = 0,
        iterations_max: int = 3,
        max_short_position: float = 10_000,
        trading_hours: TradingHours | None = None,
    ) -> StrategySimulation:
        valuation = Midpoint("COINBASE.MONUSD")
        quoter = Quoter(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_widen=iterations_max,
            iterations_max=iterations_max,
            baseline_edge_bps=baseline_edge_bps,
            prop_skew_entry=0,
            prop_skew_exit=0,
            prop_maintain=0,
            price_change_mode="cancel_and_submit",
        )
        strategy = Strategy(
            actors=[quoter],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": pnl_mark_resume_delay_seconds,
            },
            max_short_position=max_short_position,
            trading_hours=trading_hours,
        )
        return StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.START_NS,
            end_ns=self.END_NS,
            output=output,
            simulator=SimulatorConfig(
                "KURU1.MONUSDC",
                submit_latency_to_md_ms=submit_latency_to_md_ms,
                cancel_latency_to_md_ms=cancel_latency_to_md_ms,
                fill_delta_vs_md_ms=fill_delta_vs_md_ms,
            ),
            instruments=["KURU1.MONUSDC", "COINBASE.MONUSD"],
            tick_sizes={"KURU1.MONUSDC": 0.000001},
        )

    def _modify_simulation(self, output: SimulationOutput) -> StrategySimulation:
        """A Quoter that reprices with modifies rather than cancel-and-submit.

        It trades Perpl, a venue with a native modify that cancels by the
        exchange's order ID, so a new order waits for its ack before it can be
        modified or cancelled (the venue capability table).

        The edge, the post-only flag, and the modify latency are picked so the
        run reaches every replace outcome the simulator reports: the new order
        resting in the parent's place, the whole replace rolling back and
        leaving the parent, and the parent having already left the book.
        """
        valuation = Midpoint("COINBASE.MONUSD")
        quoter = Quoter(
            valuation=valuation,
            instrument="PERPL.MONAUSDP",
            quantity=1000,
            iterations_widen=3,
            iterations_max=3,
            baseline_edge_bps=3,
            prop_skew_entry=0,
            prop_skew_exit=0,
            prop_maintain=0,
            price_change_mode="modify",
            post_only=True,
        )
        strategy = Strategy(
            actors=[quoter],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": 0,
            },
            max_short_position=10_000,
        )
        return StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.START_NS,
            end_ns=self.END_NS,
            output=output,
            simulator=SimulatorConfig(
                "PERPL.MONAUSDP",
                submit_latency_to_md_ms=400,
                cancel_latency_to_md_ms=400,
                modify_latency_to_md_ms=800,
            ),
            instruments=["PERPL.MONAUSDP", "COINBASE.MONUSD"],
            tick_sizes={"PERPL.MONAUSDP": 0.000001},
        )

    def _levels_simulation(self, output: SimulationOutput) -> StrategySimulation:
        """A tight single-level Quoter beside a three-level depth Quoter.

        The depth Quoter quotes wider, on a 10-tick level spacing, with a
        maintain and improve band wide enough that the Coinbase midpoint
        flickering by one of its ticks does not move the ladder.
        """
        valuation = Midpoint("COINBASE.MONUSD")
        common_params = {
            "valuation": valuation,
            "instrument": "KURU1.MONUSDC",
            "quantity": 1000,
            "iterations_widen": 20,
            "iterations_max": 20,
            "prop_skew_entry": 0,
            "prop_skew_exit": 0,
            "price_change_mode": "cancel_and_submit",
        }
        tight = Quoter(baseline_edge_bps=1, prop_maintain=0, **common_params)
        depth = Quoter(
            baseline_edge_bps=4,
            prop_maintain=0.5,
            prop_improve=1,
            num_levels=3,
            level_spacing=0.00001,
            **common_params,
        )
        strategy = Strategy(
            actors=[tight, depth],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": 0,
            },
            max_short_position=20_000,
        )
        return StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.START_NS,
            end_ns=self.END_NS,
            output=output,
            simulator=SimulatorConfig(
                "KURU1.MONUSDC",
                submit_latency_to_md_ms=400,
                cancel_latency_to_md_ms=400,
            ),
            instruments=["KURU1.MONUSDC", "COINBASE.MONUSD"],
            tick_sizes={"KURU1.MONUSDC": 0.000001},
        )

    def _perpl_simulation(self, output: SimulationOutput) -> StrategySimulation:
        instrument = "PERPL.MONAUSDP"
        valuation = Midpoint(instrument)
        pnl_mark_signal = SpreadFilteredMidpointFitSignal(instrument).get_signal()
        quoter = Quoter(
            valuation=valuation,
            instrument=instrument,
            quantity=100,
            iterations_widen=3,
            iterations_max=3,
            baseline_edge_bps=1,
            prop_skew_entry=0,
            prop_skew_exit=0,
            prop_maintain=0,
            price_change_mode="cancel_and_submit",
            # Perpl refuses resting orders that could take liquidity.
            post_only=True,
        )
        strategy = Strategy(
            actors=[quoter],
            pnl_mark_signal=pnl_mark_signal,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": 0,
            },
            max_short_position=1000,
        )
        return StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.PERPL_START_NS,
            end_ns=self.PERPL_END_NS,
            output=output,
            simulator=SimulatorConfig(
                instrument,
                submit_latency_to_md_ms=400,
                cancel_latency_to_md_ms=400,
            ),
            instruments=[instrument],
            tick_sizes={instrument: 0.000001},
        )

    def _aggressor_simulation(
        self,
        output: SimulationOutput,
        *,
        max_short_position: float | None = 10_000,
        latency_to_md_ms: int = 400,
        iterations_max: int = 10,
        **aggressor_params: Any,
    ) -> StrategySimulation:
        valuation = Midpoint("COINBASE.MONUSD")
        aggressor = Aggressor(
            valuation=valuation,
            instrument="KURU1.MONUSDC",
            quantity=1000,
            iterations_max=iterations_max,
            baseline_edge_bps=0,
            prop_skew_entry=0,
            prop_skew_exit=0,
            **aggressor_params,
        )
        strategy = Strategy(
            actors=[aggressor],
            pnl_mark_signal=valuation,
            pnl_monitor_params={
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1000,
                "pnl_mark_resume_delay_seconds": 0,
            },
            max_short_position=max_short_position,
        )
        return StrategySimulation(
            strategy=strategy,
            market_data_root=self.FIXTURES / "market_data",
            start_ns=self.START_NS,
            end_ns=self.END_NS,
            output=output,
            simulator=SimulatorConfig(
                "KURU1.MONUSDC",
                submit_latency_to_md_ms=latency_to_md_ms,
                cancel_latency_to_md_ms=latency_to_md_ms,
            ),
            instruments=["KURU1.MONUSDC", "COINBASE.MONUSD"],
            tick_sizes={"KURU1.MONUSDC": 0.000001},
        )


if __name__ == "__main__":
    unittest.main()
