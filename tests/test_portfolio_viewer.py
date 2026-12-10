"""The portal cannot show future simulation events or reset inventory at the end."""
import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

spec = importlib.util.spec_from_file_location("portfolio_viewer", Path(__file__).resolve().parents[1] / "apps/portfolio-viewer/server.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class PortfolioViewerTests(unittest.TestCase):
    def test_playback_is_causal_and_holds_final_state(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = dict(start_ns=1_000_000_000, end_ns=3_000_000_000, run_id="test", parameters={}, assumptions="", limitations="")
            (root / "manifest.json").write_text(json.dumps(manifest))
            (root / "snapshots.jsonl").write_text("\n".join(json.dumps(dict(market_time_ns=t * 10**9, pnl_after_fees=t, position=t)) for t in (1, 2, 3)))
            (root / "events.jsonl").write_text(json.dumps(dict(timestamp_ns=2_000_000_000, event="fill")))
            now = [0.0]
            replay = module.Replay(root, now=lambda: now[0])
            self.assertEqual(replay.state()["events"], [])
            now[0] = 1.1
            self.assertEqual(replay.state()["position"], 2)
            self.assertEqual(len(replay.state()["events"]), 1)
            self.assertEqual(len(replay.state()["pnl_history"]), 2)
            now[0] = 99
            self.assertEqual(replay.state()["status"], "complete")
            self.assertEqual(replay.state()["position"], 3)
            self.assertEqual(replay.state()["market_time_ns"], 3_000_000_000)

    def test_live_state_pauses_on_invalid_and_reports_old_snapshot(self):
        from unittest.mock import patch
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'manifest.json').write_text(json.dumps(dict(run_id='live-test', parameters={}, assumptions='', limitations='')))
            paper = module.LivePaper(root)
            self.assertEqual(paper.state()['status'], 'warming up')
            snapshot = dict(market_time_ns=10**9, pnl_after_fees=1, markets=[dict(valid=True)])
            path = root / 'session-portfolio.latest.json'
            path.write_text(json.dumps(snapshot))
            with patch.object(module.time, 'time_ns', return_value=2*10**9):
                self.assertEqual(paper.state()['status'], 'running')
                self.assertEqual(len(paper.state()['pnl_history']), 1)
                snapshot['markets'][0]['valid'] = False
                path.write_text(json.dumps(snapshot))
                self.assertEqual(paper.state()['status'], 'warming up / paused')
            with patch.object(module.time, 'time_ns', return_value=7*10**9):
                self.assertEqual(paper.state()['status'], 'attention')
