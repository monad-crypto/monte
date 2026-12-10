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

    def test_native_history_keeps_sample_marks_across_segments_and_gaps(self):
        def sample(t, btc, eth, valid=True):
            return dict(market_time_ns=t*10**9, pnl_after_fees=t, net_exposure=btc+eth,
                        gross_exposure=abs(btc)+abs(eth), markets=[dict(
                            instrument='HYPERLIQUID.'+asset+'USDCP', position_usd=value,
                            valid=valid if asset=='BTC' else True)
                            for asset,value in [('BTC',btc),('ETH',eth),('SOL',0)]])
        with TemporaryDirectory() as directory:
            root=Path(directory);base=root/'session-portfolio.jsonl';latest=root/'session-portfolio.latest.json'
            first,second,invalid=sample(1,10,-3),sample(2,20,-6),sample(6,40,-12,False)
            line=json.dumps(second)+'\n'
            base.write_text(json.dumps(first)+'\n'+line[:20])
            history=module.TelemetryHistory()
            self.assertEqual(len(history.read(latest)[1]),1)
            with base.open('a') as f:f.write(line[20:])
            (root/'session-portfolio.0001.jsonl').write_text(json.dumps(invalid)+'\n')
            pnl,exposure=history.read(latest)
            self.assertEqual(len(pnl),3)
            self.assertEqual(len(history.read(latest, cutoff=2*10**9)[1]),2)
            self.assertEqual(exposure[0]['assets']['HYPERLIQUID.BTCUSDCP'],10)
            for row in exposure[:2]:
                values=list(row['assets'].values())
                self.assertEqual(row['net'],sum(values))
                self.assertEqual(row['gross'],sum(abs(v) for v in values))
            self.assertIsNone(exposure[2]['assets']['HYPERLIQUID.BTCUSDCP'])
            self.assertIsNone(exposure[2]['net'])
            other=root/'new-portfolio.latest.json'
            (root/'new-portfolio.jsonl').write_text(''.join(json.dumps(sample(t,0,0))+'\n' for t in range(1,1803)))
            pnl,exposure=history.read(other)
            self.assertEqual(len(exposure),1800)
            self.assertEqual(exposure[0]['timestamp_ns'],3*10**9)
            self.assertEqual(exposure[-1]['assets']['HYPERLIQUID.BTCUSDCP'],0)
