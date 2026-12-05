from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest

from algo_trading.fitting import load_signal

REPO_ROOT = Path(__file__).resolve().parents[1]
QUICKSTART_PATH = REPO_ROOT / "examples" / "local_quickstart.py"


def _load_quickstart_module():
    spec = importlib.util.spec_from_file_location("local_quickstart", QUICKSTART_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class LocalQuickstartTests(unittest.TestCase):
    def test_local_quickstart_runs_end_to_end(self) -> None:
        if shutil.which("cargo") is None:
            self.skipTest("cargo is required to run the Rust sampling and simulation binaries")

        quickstart = _load_quickstart_module()
        with TemporaryDirectory(prefix="algo-mm-local-quickstart-test-") as tmp:
            out_dir = Path(tmp)
            result = quickstart.run_quickstart(out_dir)

            self.assertGreater(result["train_rows"], 1_000)
            self.assertGreater(result["train_r2"], 0.3)
            self.assertTrue(result["learned_weights"])

            valuation_path = Path(result["valuation_path"])
            strategy_path = Path(result["strategy_path"])
            self.assertTrue(valuation_path.is_file())
            self.assertTrue(strategy_path.is_file())

            # Verify exported artifacts round-trip cleanly.
            loaded_valuation = load_signal(valuation_path)
            self.assertTrue(loaded_valuation.id)
            strategy_payload = json.loads(strategy_path.read_text(encoding="utf-8"))
            self.assertIn("actors", strategy_payload)
            self.assertIn("signals", strategy_payload)

            strategies = result["summary"]["strategies"]
            for case_name in ("baseline_midpoint", "fitted_nnls"):
                self.assertIn(case_name, strategies)
                stats = strategies[case_name]["instr_stats"][quickstart.TRADED_INSTRUMENT]
                self.assertGreater(stats["num_fills"], 0)


if __name__ == "__main__":
    unittest.main()
