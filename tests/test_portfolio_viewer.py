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
    def test_native_volume_is_cumulative_cached_and_session_scoped(self):
        from io import BytesIO
        from unittest.mock import Mock
        now = [0.0]
        stamp = module.time.time_ns()
        fetch = Mock(side_effect=lambda *a, **k: BytesIO(json.dumps(dict(book_padding='x' * (1100 * 1024), strategies=[
            dict(session_id='old', timestamp_ns=stamp, fills=99, fill_volume_quote=9999),
            dict(session_id='current', timestamp_ns=stamp, fills=3, fill_volume_quote=11),
        ])).encode()))
        metrics = module.NativeStrategyMetrics('http://local/status', now=lambda: now[0], fetch=fetch)
        for _ in range(3):
            result = metrics.volume('current')
            self.assertEqual(result['volume_traded_usd'], 11)
            self.assertEqual(result['volume_traded_fill_count'], 3)
            self.assertEqual(result['volume_traded_asof_ns'], stamp)
        self.assertEqual(fetch.call_count, 1)
        self.assertIsNone(metrics.volume('next-session')['volume_traded_usd'])
        now[0] = 2
        fetch.side_effect = lambda *a, **k: BytesIO(json.dumps(dict(strategies=[
            dict(session_id='next-session', timestamp_ns=stamp, fills=0, fill_volume_quote=0),
        ])).encode())
        self.assertEqual(metrics.volume('next-session')['volume_traded_usd'], 0)

    def test_effective_drawdown_uses_native_disabled_values_not_startup_limits(self):
        from io import BytesIO
        stamp = module.time.time_ns()
        payload = dict(strategies=[dict(session_id='s', timestamp_ns=stamp,
            fill_volume_quote=0, fills=0, drawdown_reduce=0, drawdown_shutdown=0)])
        metrics = module.NativeStrategyMetrics('http://local/status', fetch=lambda *a, **k: BytesIO(json.dumps(payload).encode()))
        result = metrics.volume('s')
        self.assertEqual(result['effective_drawdown'], dict(drawdown_reduce=0, drawdown_shutdown=0))
        with TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = dict(run_id='test', parameters=dict(drawdown_reduce_usd=100, drawdown_shutdown_usd=200), assumptions='', limitations='')
            (root/'manifest.json').write_text(json.dumps(manifest))
            (root/'s-portfolio.latest.json').write_text(json.dumps(dict(market_time_ns=stamp, markets=[])))
            state = module.LivePaper(root, native_metrics=metrics).state()
            self.assertEqual(state['parameters']['drawdown_reduce_usd'], 0)
            self.assertEqual(json.loads((root/'manifest.json').read_text())['parameters']['drawdown_reduce_usd'], 100)
        payload['strategies'][0]['timestamp_ns'] -= 10_000_000_000
        metrics.next_read = 0
        self.assertIsNone(metrics.volume('s')['effective_drawdown']['drawdown_reduce'])

    def test_native_volume_failure_and_size_limit_do_not_fake_zero(self):
        from io import BytesIO
        from unittest.mock import Mock
        fetch = Mock(side_effect=OSError('viewer unavailable'))
        metrics = module.NativeStrategyMetrics('http://local/status', fetch=fetch)
        self.assertIsNone(metrics.volume('current')['volume_traded_usd'])
        oversized = module.NativeStrategyMetrics('http://local/status',
            fetch=lambda *a, **k: BytesIO(b'x' * (module.NativeStrategyMetrics.MAX_BYTES + 1)))
        self.assertIsNone(oversized.volume('current')['volume_traded_usd'])

    def test_live_alpha_parameters_use_effective_version_without_rewriting_manifest(self):
        with TemporaryDirectory() as directory:
            root=Path(directory);manifest=dict(run_id='test',parameters=dict(alpha_policy=dict(version=1)),assumptions='',limitations='')
            (root/'manifest.json').write_text(json.dumps(manifest))
            (root/'s-portfolio.latest.json').write_text(json.dumps(dict(market_time_ns=module.time.time_ns(),markets=[],alpha_policy=dict(version=3,enabled=False))))
            state=module.LivePaper(root).state()
            self.assertEqual(state['parameters']['alpha_policy']['version'],3)
            self.assertFalse(state['parameters']['alpha_policy']['enabled'])
            self.assertEqual(json.loads((root/'manifest.json').read_text())['parameters']['alpha_policy']['version'],1)

    def test_alpha_policy_history_keeps_effective_times_across_rotation(self):
        with TemporaryDirectory() as directory:
            root=Path(directory);latest=root/'s-portfolio.latest.json'
            rows=[dict(market_time_ns=t,markets=[],alpha_policy=dict(version=v,enabled=enabled),alpha_policy_updated_at=effective)
                  for t,v,enabled,effective in [(10,1,True,None),(20,2,False,19),(30,3,True,29)]]
            (root/'s-portfolio.jsonl').write_text(json.dumps(rows[0])+'\n')
            (root/'s-portfolio.0001.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows[1:]))
            latest.write_text(json.dumps(rows[-1]));history=module.TelemetryHistory();history.read(latest)
            self.assertEqual([p['timestamp_ns'] for p in history.alpha_policies],[10,19,29])
            self.assertEqual([p['parameters']['enabled'] for p in history.alpha_policies],[True,False,True])

    def test_quote_policy_timeline_survives_rotated_history_and_reload(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            latest = root / 'session-portfolio.latest.json'
            rows = [dict(market_time_ns=t, markets=[], quote_policy=dict(version=v),
                         quote_policy_updated_at=effective)
                    for t, v, effective in [(10, 1, None), (20, 1, None), (30, 2, 25), (40, 2, 25)]]
            (root / 'session-portfolio.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows[:2]))
            (root / 'session-portfolio.0001.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows[2:]))
            latest.write_text(json.dumps(rows[-1]))
            for history in (module.TelemetryHistory(), module.TelemetryHistory()):
                history.read(latest)
                self.assertEqual(history.quote_policies, [dict(timestamp_ns=10, parameters=dict(version=1)),
                                                         dict(timestamp_ns=25, parameters=dict(version=2))])
                history.read(latest)
                self.assertEqual(len(history.quote_policies), 2)

    def test_backlog_recovery_is_paused_even_when_cached_policy_marks_are_valid(self):
        from unittest.mock import patch
        with TemporaryDirectory() as directory:
            root=Path(directory)
            (root/'manifest.json').write_text(json.dumps(dict(run_id='test',parameters={},assumptions='',limitations='')))
            (root/'session-portfolio.latest.json').write_text(json.dumps(dict(market_time_ns=10**9,markets=[dict(valid=True)],strategy_mode='Normal',data_recovery=dict(awaiting_snapshots=8,draining_backlog=True))))
            with patch.object(module.time,'time_ns',return_value=2*10**9):
                state=module.LivePaper(root).state()
            self.assertEqual(state['status'],'warming up / paused')
            self.assertIn('8 feeds awaiting fresh full snapshots',state['pause_reason'])
            snapshot=json.loads((root/'session-portfolio.latest.json').read_text());snapshot['markets']=[dict(valid=True),dict(valid=False)];snapshot['open_order_count']=2;snapshot['data_recovery']['draining_backlog']=False
            (root/'session-portfolio.latest.json').write_text(json.dumps(snapshot))
            with patch.object(module.time,'time_ns',return_value=2*10**9):
                self.assertEqual(module.LivePaper(root).state()['status'],'warming up / partial')
            snapshot['markets']=[dict(valid=True)];(root/'session-portfolio.latest.json').write_text(json.dumps(snapshot))
            snapshot=json.loads((root/'session-portfolio.latest.json').read_text());snapshot['data_recovery']['draining_backlog']=False
            (root/'session-portfolio.latest.json').write_text(json.dumps(snapshot))
            with patch.object(module.time,'time_ns',return_value=2*10**9):
                self.assertEqual(module.LivePaper(root).state()['status'],'running')

    def test_sixteen_asset_history_preserves_columns_and_full_extent(self):
        assets=['HYPERLIQUID.A'+str(i)+'USDCP' for i in range(16)]
        with TemporaryDirectory() as directory:
            root=Path(directory);latest=root/'session-portfolio.latest.json'
            rows=[dict(market_time_ns=t*10**9,pnl_after_fees=t,net_exposure=120,
                gross_exposure=120,markets=[dict(instrument=a,valid=True,
                position_usd=i,pnl_mark_price=100+i,fair_value=101+i)
                for i,a in enumerate(assets)]) for t in range(1,2002)]
            (root/'session-portfolio.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows))
            history=module.TelemetryHistory(assets);pnl,exposure=history.read(latest)
            self.assertEqual(len(history.values),51)
            self.assertEqual(history.metadata['total_samples'],2001)
            self.assertEqual(exposure[0]['timestamp_ns'],10**9)
            self.assertEqual(exposure[-1]['timestamp_ns'],2001*10**9)
            self.assertEqual(exposure[-1]['assets'][assets[-1]],15)
            self.assertLessEqual(len(exposure),1792)
            self.assertEqual(history.values[3+16+2*15][-1],115)

    def test_order_rendering_keeps_full_extent_extrema_and_exact_filled_open_orders(self):
        orders=[dict(id=i,startMs=i,endMs=i+1,price=100,filledQty=0) for i in range(10000)]
        orders[1301]['price']=900;orders[1302]['price']=1
        orders[5101]['filledQty']=0.1;orders[6101]['endMs']=None
        shown=module.sampled_order_lifetimes(orders)
        ids={order['id'] for order in shown}
        self.assertTrue({0,9999,1301,1302,5101,6101}.issubset(ids))
        self.assertLessEqual(len(shown),2260)
        self.assertEqual(len(orders),10000)
        self.assertEqual(shown,sorted(shown,key=lambda o:o['startMs']))

    def test_history_appends_exact_live_tail_without_rescanning_old_columns(self):
        from unittest.mock import patch
        with TemporaryDirectory() as directory:
            root=Path(directory);base=root/'session-portfolio.jsonl';latest=root/'session-portfolio.latest.json'
            def row(t,value):
                return dict(market_time_ns=t*10**9,pnl_after_fees=value,net_exposure=value,
                    gross_exposure=abs(value),markets=[dict(instrument='HYPERLIQUID.'+a+'USDCP',
                    valid=True,position_usd=value if a=='BTC' else 0) for a in ('BTC','ETH','SOL')])
            base.write_text(''.join(json.dumps(row(t,0))+'\n' for t in range(1,10001)))
            history=module.TelemetryHistory();history.read(latest)
            with base.open('a') as stream:stream.write(json.dumps(row(10001,-999))+'\n')
            with patch.object(module.math,'isfinite',wraps=module.math.isfinite) as finite:
                _,shown=history.read(latest)
                self.assertLess(finite.call_count,5000)
            self.assertEqual(shown[0]['timestamp_ns'],10**9)
            self.assertEqual(shown[-1]['timestamp_ns'],10001*10**9)
            self.assertEqual(shown[-1]['net'],-999)
            self.assertLessEqual(len(shown),1792)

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

    def test_fresh_final_snapshot_does_not_make_stopped_strategy_look_running(self):
        from unittest.mock import patch
        with TemporaryDirectory() as directory:
            root=Path(directory)
            (root/'manifest.json').write_text(json.dumps(dict(run_id='stopped',parameters={},assumptions='',limitations='')))
            (root/'session-portfolio.latest.json').write_text(json.dumps(dict(
                market_time_ns=10**9,strategy_mode='Stopped',markets=[dict(valid=True)])))
            with patch.object(module.time,'time_ns',return_value=2*10**9):
                self.assertEqual(module.LivePaper(root).state()['status'],'stopped')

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
            self.assertEqual(history.metadata['total_samples'],1802)
            self.assertLessEqual(len(exposure),1792)
            self.assertEqual(exposure[0]['timestamp_ns'],1*10**9)
            self.assertEqual(exposure[-1]['timestamp_ns'],1802*10**9)
            self.assertEqual(exposure[-1]['assets']['HYPERLIQUID.BTCUSDCP'],0)

    def test_full_history_keeps_both_extrema_and_underlying_gap(self):
        with TemporaryDirectory() as directory:
            root=Path(directory);base=root/'session-portfolio.jsonl';latest=root/'session-portfolio.latest.json'
            rows=[]
            for i in range(5000):
                value=9000 if i==2345 else -8000 if i==2346 else 10
                rows.append(dict(market_time_ns=(i+1)*10**9,pnl_after_fees=value,
                    net_exposure=value,gross_exposure=abs(value),markets=[dict(
                    instrument='HYPERLIQUID.'+asset+'USDCP',position_usd=value if asset=='BTC' else 0,
                    valid=i!=2617) for asset in ('BTC','ETH','SOL')]))
            base.write_text(''.join(json.dumps(r)+'\n' for r in rows[:2500]))
            (root/'session-portfolio.0001.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows[2500:]))
            history=module.TelemetryHistory();pnl,exposure=history.read(latest)
            self.assertEqual(history.metadata['total_samples'],5000)
            self.assertEqual((pnl[0][0],pnl[-1][0]),(10**9,5000*10**9))
            self.assertIn(9000,[p[1] for p in pnl]);self.assertIn(-8000,[p[1] for p in pnl])
            self.assertLessEqual(len(pnl),1792)
            self.assertTrue(any(p['breaks']['net'] for p in exposure if 2618*10**9<p['timestamp_ns']<2700*10**9))

    def test_market_bootstrap_reconstructs_recorded_partial_fill_and_cancel(self):
        import csv
        with TemporaryDirectory() as directory:
            root=Path(directory);prefix='paper-session';instrument='HYPERLIQUID.BTCUSDCP'
            (root/'manifest.json').write_text(json.dumps(dict(run_id='run',parameters={},assumptions='',limitations='')))
            (root/'runtime.json').write_text(json.dumps(dict(strategy_id='MarketMakingV1:paper')))
            row=dict(market_time_ns=4*10**9,pnl_after_fees=1,net_exposure=40,gross_exposure=40,
                markets=[dict(instrument='HYPERLIQUID.'+a+'USDCP',valid=True,position_usd=40 if a=='BTC' else 0,pnl_mark_price=100,fair_value=101) for a in ('BTC','ETH','SOL')])
            (root/(prefix+'-portfolio.jsonl')).write_text(json.dumps(row)+'\n')
            (root/(prefix+'-portfolio.latest.json')).write_text(json.dumps(row))
            fields=['timestamp','action_type','response_type','internal_order_id','actor_id','instrument','side','price','quantity','remaining_quantity']
            for kind,events in [('actions',[(1e9,'submit',1,1),(3e9,'cancel',1,1)]),('responses',[(1.1e9,'accepted',1,1),(2e9,'fill',.4,.6),(3.1e9,'cancel_accepted',.6,.6)])]:
                with (root/(prefix+'-'+kind+'.csv')).open('w') as stream:
                    writer=csv.DictWriter(stream,fieldnames=fields);writer.writeheader()
                    for stamp,event,qty,remaining in events:
                        writer.writerow(dict(timestamp=int(stamp),**{('action_type' if kind=='actions' else 'response_type'):event},internal_order_id='1',actor_id='q',instrument=instrument,side='buy',price=100,quantity=qty,remaining_quantity=remaining))
            paper=module.LivePaper(root);data=paper.market_history();entry=data['entries'][instrument]
            self.assertEqual((data['start_ms'],data['end_ms']),(4000,4000))
            self.assertEqual(entry['samples'][0]['mark'],100)
            order=entry['orders'][0]
            self.assertEqual((order['submitMs'],order['startMs'],order['cancelRequestedMs'],order['endMs']),(1000,1100,3000,3100))
            self.assertEqual(order['filledQty'],.4)
            self.assertEqual(entry['fills'][0]['t'],2000)
            self.assertEqual(len(paper.market_history()['entries'][instrument]['fills']),1)
