"""A misspelt or wrongly typed strategy config key fails a real-data strategy
simulation before any market data is replayed, naming the key and where it is.
Before, a misspelt optional key was ignored and the run used its default.

Runs the `strategy_simulation` binary on the recorded KURU1.MONUSDC fixture
(Kuru, Coinbase, Binance and Bybit segments under `tests/fixtures/market_data`),
with its committed strategy config edited one key at a time.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from typing import Any, Callable

from algo_trading.strategy.simulation import run_strategy_simulation_binary


FIXTURES = Path(__file__).parent / "fixtures"
REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURE_DIR = FIXTURES / "simulations/kuru_monusdc_20260628"

StrategyEdit = Callable[[dict[str, Any]], None]


def _set_actor_key(key: str, value: Any) -> StrategyEdit:
    def edit(strategy: dict[str, Any]) -> None:
        strategy["actors"][0][key] = value

    return edit


def _as_aggressor_with(key: str, value: Any) -> StrategyEdit:
    """The fixture's Quoter turned into an Aggressor with one Quoter-only key
    left on it."""

    def edit(strategy: dict[str, Any]) -> None:
        actor = strategy["actors"][0]
        actor["type"] = "Aggressor"
        actor["id"] = actor["id"].replace("Quoter:", "Aggressor:")
        for quoter_only in ("iterations_widen", "prop_maintain", "price_change_mode"):
            actor.pop(quoter_only)
        actor[key] = value

    return edit


class StrategyConfigUnknownKeyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cargo = shutil.which("cargo")
        if self.cargo is None:
            self.skipTest("cargo is required to run the Rust simulation backend")
        self.actor_id = json.loads((FIXTURE_DIR / "strategy.json").read_text())["actors"][
            0
        ]["id"]

    def run_fixture(self, *edits: StrategyEdit) -> tuple[Any, Path]:
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        tmp_path = Path(tmp.name)
        config = json.loads((FIXTURE_DIR / "simulation.json").read_text())
        config["market_data_root"] = str(FIXTURES / "market_data")
        config["output"] = {
            name: str(tmp_path / f"{name.removesuffix('_csv')}.csv")
            for name in ("actions_csv", "responses_csv", "states_csv")
        }
        config["output"]["write_csvs"] = True
        (tmp_path / "simulation.json").write_text(json.dumps(config, indent=2))
        strategy = json.loads((FIXTURE_DIR / "strategy.json").read_text())
        for edit in edits:
            edit(strategy)
        (tmp_path / "strategy.json").write_text(json.dumps(strategy, indent=2))
        completed = run_strategy_simulation_binary(
            tmp_path / "simulation.json", REPO_ROOT, cargo=self.cargo
        )
        return completed, tmp_path

    def assert_rejected_before_replay(self, completed: Any, tmp_path: Path) -> None:
        self.assertNotEqual(completed.returncode, 0, completed.stdout)
        self.assertIn("strategy.json", completed.stderr)
        self.assertEqual(completed.stdout, "")
        # The output files are opened before the replay starts, so none
        # existing means no market data was processed.
        for name in ("actions.csv", "responses.csv", "states.csv"):
            self.assertFalse((tmp_path / name).exists(), name)

    def test_the_unedited_fixture_runs(self) -> None:
        """The control: the same harness on the committed config replays the
        data, so the rejections below come from the edited key alone."""
        completed, tmp_path = self.run_fixture()

        self.assertEqual(completed.returncode, 0, completed.stderr)
        stats = json.loads(completed.stdout)["instr_stats"]["KURU1.MONUSDC"]
        self.assertGreater(stats["num_fills"], 0)
        self.assertTrue((tmp_path / "actions.csv").exists())

    def test_a_misspelt_key_is_rejected_before_replay(self) -> None:
        cases = [
            (
                # Optional: before, a misspelling ran with no short limit.
                "max_short_postion",
                lambda strategy: strategy.update(max_short_postion=5),
                "unknown field `max_short_postion`, expected one of",
            ),
            (
                # Optional, defaulting to false: before, the Quoter was not
                # post-only.
                "postOnly",
                _set_actor_key("postOnly", True),
                f"actors[0] ({self.actor_id}): unknown field `postOnly`, expected one of",
            ),
            (
                # Optional, defaulting to 10 seconds: before, a misspelling
                # ran with the default.
                "pnl_mark_resume_delay_secs",
                lambda strategy: strategy["pnl_monitor_params"].update(
                    pnl_mark_resume_delay_secs=600
                ),
                "pnl_monitor_params: unknown field `pnl_mark_resume_delay_secs`, "
                "expected one of",
            ),
            (
                # A misspelt copy next to the real key: before, the copy was
                # ignored and the run used the other value.
                "drawdown_shutdwon alongside drawdown_shutdown",
                lambda strategy: strategy["pnl_monitor_params"].update(drawdown_shutdwon=1),
                "pnl_monitor_params: unknown field `drawdown_shutdwon`, expected one of",
            ),
        ]
        for key, edit, message in cases:
            with self.subTest(key=key):
                completed, tmp_path = self.run_fixture(edit)
                self.assert_rejected_before_replay(completed, tmp_path)
                self.assertIn(message, completed.stderr)

    def test_an_aggressor_rejects_a_quoter_only_key(self) -> None:
        """`post_only` only means something to a Quoter; an Aggressor given it
        used to run without it."""
        completed, tmp_path = self.run_fixture(_as_aggressor_with("post_only", True))

        self.assert_rejected_before_replay(completed, tmp_path)
        aggressor_id = self.actor_id.replace("Quoter:", "Aggressor:")
        self.assertIn(
            f"actors[0] ({aggressor_id}): unknown field `post_only`", completed.stderr
        )

    def test_a_wrongly_typed_value_is_rejected_before_replay(self) -> None:
        completed, tmp_path = self.run_fixture(_set_actor_key("quantity", "10"))

        self.assert_rejected_before_replay(completed, tmp_path)
        self.assertIn(
            f'actors[0] ({self.actor_id}): invalid type: string "10", expected f64',
            completed.stderr,
        )


if __name__ == "__main__":
    unittest.main()
