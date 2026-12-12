"""Read-only local portal for timestamped native Monte simulation telemetry."""
from __future__ import annotations

import argparse
from array import array
import math
from threading import Lock
from bisect import bisect_right
from datetime import datetime, timezone
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import time
from urllib.parse import urlsplit
from urllib.request import urlopen

MAX_INPUT_BYTES = 100 * 1024**2


class NativeStrategyMetrics:
    """Reuse the runtime's cumulative executed notional; never add snapshots."""
    MAX_BYTES = 4 * 1024**2

    def __init__(self, url, now=time.monotonic, fetch=urlopen):
        self.url, self.now, self.fetch = url, now, fetch
        self.next_read = 0
        self.snapshots = []
        self.error = None

    def volume(self, session_id):
        if self.now() >= self.next_read:
            try:
                with self.fetch(self.url, timeout=1) as response:
                    body = response.read(self.MAX_BYTES + 1)
                if len(body) > self.MAX_BYTES:
                    raise ValueError('Native strategy status exceeds bounded response size')
                payload = json.loads(body)
                if not isinstance(payload, dict) or not isinstance(payload.get('strategies'), list):
                    raise ValueError('Invalid native strategy status')
                self.snapshots = [{key: s.get(key) for key in
                    ('session_id', 'timestamp_ns', 'fills', 'fill_volume_quote', 'drawdown_reduce', 'drawdown_shutdown')}
                    for s in payload['strategies'] if isinstance(s, dict)]
                self.error = None
            except (OSError, ValueError, TypeError) as error:
                self.error = str(error)
            self.next_read = self.now() + 1
        snapshot = next((s for s in self.snapshots if s.get('session_id') == session_id), None)
        if self.error or snapshot is None:
            return dict(volume_traded_usd=None, volume_traded_status='Native volume unavailable')
        value = snapshot.get('fill_volume_quote')
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            return dict(volume_traded_usd=None, volume_traded_status='Invalid native volume')
        stamp = snapshot.get('timestamp_ns')
        if not isinstance(stamp, int) or stamp <= 0:
            return dict(volume_traded_usd=None, volume_traded_status='Invalid native volume timestamp')
        stale = time.time_ns() - stamp > 5_000_000_000
        return dict(volume_traded_usd=value, volume_traded_asof_ns=stamp,
            volume_traded_fill_count=snapshot.get('fills'),
            volume_traded_status='Stale native volume' if stale else 'current',
            volume_traded_source='native cumulative executed buy + sell notional',
            effective_drawdown={key: snapshot.get(key) if not stale and isinstance(snapshot.get(key), (int, float))
                and not isinstance(snapshot.get(key), bool) and math.isfinite(snapshot[key]) and snapshot[key] >= 0 else None
                for key in ('drawdown_reduce', 'drawdown_shutdown')},
            effective_drawdown_status='stale' if stale else 'current', effective_drawdown_asof_ns=stamp)


class Replay:
    def __init__(self, directory: Path, speed: float = 1.0, now=time.monotonic):
        if not 0 < speed <= 100:
            raise ValueError("speed must be positive and at most100")
        self.directory = directory.resolve()
        paths = [self.directory / name for name in ("manifest.json", "snapshots.jsonl", "events.jsonl")]
        if sum(p.stat().st_size for p in paths) > MAX_INPUT_BYTES:
            raise ValueError("portal input exceeds100MiB")
        self.manifest = json.loads(paths[0].read_text())
        self.snapshots = [json.loads(line) for line in paths[1].read_text().splitlines() if line]
        self.events = [json.loads(line) for line in paths[2].read_text().splitlines() if line]
        if not self.snapshots:
            raise ValueError("native replay has no telemetry")
        self.times = [s["market_time_ns"] for s in self.snapshots]
        self.event_times = [s["timestamp_ns"] for s in self.events]
        if self.times != sorted(self.times) or self.event_times != sorted(self.event_times):
            raise ValueError("telemetry must be sorted by market timestamp")
        self.speed, self.now = speed, now
        self.wall_start = now()
        self.start = self.manifest["start_ns"]
        self.end = self.manifest["end_ns"]
        if self.end <= self.start or self.times[0] > self.start or self.times[-1] > self.end:
            raise ValueError("invalid replay bounds")

    def state(self):
        cursor = min(self.end, self.start + int((self.now() - self.wall_start) * self.speed * 1e9))
        index = max(0, bisect_right(self.times, cursor) - 1)
        state = dict(self.snapshots[index])
        event_index = bisect_right(self.event_times, cursor)
        points = self.snapshots[: index + 1]
        stride = max(1, len(points) // 1200)
        state.update(
            status="complete" if cursor == self.end else "running",
            execution_mode=f"Native historical simulation ·{self.speed:g}× playback · no live execution",
            market_time_ns=cursor,
            snapshot_time_ns=self.times[index],
            wall_time=datetime.now(timezone.utc).isoformat(),
            progress=(cursor - self.start) / (self.end - self.start),
            run_id=self.manifest["run_id"],
            parameters=self.manifest["parameters"],
            assumptions=self.manifest["assumptions"],
            limitations=self.manifest["limitations"],
            events=self.events[max(0, event_index - 80) : event_index],
            pnl_history=[[s["market_time_ns"], s["pnl_after_fees"]] for s in points[::stride]],
        )
        return state


class TelemetryHistory:
    """All session samples in bounded compact columns; extrema-preserving output."""
    ASSETS = ('HYPERLIQUID.BTCUSDCP', 'HYPERLIQUID.ETHUSDCP', 'HYPERLIQUID.SOLUSDCP')
    MAX_SAMPLES = 1_048_576  # Compact cache: <160MiB for3 assets, about620MiB for16. Never crop.

    def __init__(self, assets=None):
        self.ASSETS = tuple(assets or self.ASSETS)
        self.columns = 3 + 3 * len(self.ASSETS)
        self.session = None
        self.offsets = {}
        self.lock = Lock()
        self.metadata = {}
        self._reset()

    def _reset(self):
        self.quote_policies = []
        self.alpha_policies = []
        self.times = array('q')
        self.values = [array('d') for _ in range(self.columns)]
        self.gaps = [array('I') for _ in range(self.columns)]
        self.offsets.clear()
        self.cached_selected=[]
        self.cached_count=0

    def _append(self, row):
        stamp = row['market_time_ns']
        if self.times and stamp <= self.times[-1]:
            return
        if len(self.times) >= self.MAX_SAMPLES:
            raise ValueError('Full-session history cache limit reached; history was not truncated')
        policy = row.get('quote_policy')
        if policy and (not self.quote_policies or policy != self.quote_policies[-1]['parameters']):
            if len(self.quote_policies) >= 10_000:
                raise ValueError('Quote-policy history cache limit reached; history was not truncated')
            self.quote_policies.append(dict(timestamp_ns=row.get('quote_policy_updated_at') or stamp,
                parameters=policy))
        alpha = row.get('alpha_policy')
        if alpha and (not self.alpha_policies or alpha != self.alpha_policies[-1]['parameters']):
            if len(self.alpha_policies) >= 10_000:
                raise ValueError('Alpha-policy history cache limit reached; history was not truncated')
            self.alpha_policies.append(dict(timestamp_ns=row.get('alpha_policy_updated_at') or stamp,parameters=alpha))
        markets = {m.get('instrument'): m for m in row.get('markets', [])}
        assets = [markets.get(i, {}) for i in self.ASSETS]
        vals = [m.get('position_usd') if m.get('valid') else None for m in assets]
        valid = all(isinstance(v, (int, float)) and math.isfinite(v) for v in vals)
        vals = [row.get('pnl_after_fees') if valid else None, row.get('net_exposure') if valid else None,
                row.get('gross_exposure') if valid else None] + vals
        vals += [v for m in assets for v in (m.get('pnl_mark_price') if m.get('valid') else None, m.get('fair_value') if m.get('valid') else None)]
        hole = bool(self.times and stamp-self.times[-1] > 3_000_000_000)
        self.times.append(stamp)
        for column, gaps, value in zip(self.values, self.gaps, vals):
            value = value if isinstance(value, (int, float)) and math.isfinite(value) else math.nan
            column.append(value)
            gaps.append((gaps[-1] if gaps else 0) + int(hole or math.isnan(value)))

    def read(self, latest, cutoff=None):
        with self.lock:
            prefix = latest.name.removesuffix('.latest.json')
            files = [latest.with_name(prefix + '.jsonl')]
            files += sorted(latest.parent.glob(prefix + '.[0-9][0-9][0-9][0-9].jsonl'))
            files = [p for p in files if p.exists()]
            if self.session != prefix:
                self.session = prefix
                self._reset()
            for path in files:
                with path.open('rb') as stream:
                    stream.seek(self.offsets.get(path, 0))
                    while True:
                        line = stream.readline(1024**2)
                        if not line.endswith(b'\n'):
                            break
                        self.offsets[path] = stream.tell()
                        try:
                            self._append(json.loads(line))
                        except (ValueError, KeyError) as error:
                            if 'cache limit' in str(error):
                                raise
            if not files:
                self._append(json.loads(latest.read_text()))
            count = bisect_right(self.times, cutoff) if cutoff is not None else len(self.times)
            # Rebuild historical extrema once per minute of samples, rather
            # than rescanning days of columns on every dashboard request.
            # Keep every new sample in the exact live tail between rebuilds.
            if not self.cached_selected or count < self.cached_count or count-self.cached_count >= 60:
                indices = set()
                buckets = min(64, max(1, 1728 // (2 + 2*self.columns)))
                width = max(1, math.ceil(count/buckets))
                for start in range(0, count, width):
                    end = min(count, start+width)
                    indices.update((start, end-1))
                    for values in self.values:
                        candidates = [i for i in range(start, end) if math.isfinite(values[i])]
                        if candidates:
                            indices.add(min(candidates, key=values.__getitem__))
                            indices.add(max(candidates, key=values.__getitem__))
                self.cached_selected=sorted(indices)
                self.cached_count=count
            selected=sorted(set(self.cached_selected).union(range(self.cached_count,count)))
            self.selected = selected
            pnl, exposure = [], []
            previous = None
            for i in selected:
                values = [column[i] if math.isfinite(column[i]) else None for column in self.values]
                breaks = [previous is None or gaps[i] != gaps[previous] for gaps in self.gaps]
                pnl.append([self.times[i], values[0], breaks[0]])
                exposure.append(dict(timestamp_ns=self.times[i], net=values[1], gross=values[2],
                    assets=dict(zip(self.ASSETS, values[3:3+len(self.ASSETS)])),
                    breaks=dict(net=breaks[1], gross=breaks[2], assets=dict(zip(self.ASSETS, breaks[3:3+len(self.ASSETS)])))))
                previous = i
            self.metadata = dict(scope='full current session', total_samples=count,
                rendered_samples=len(selected), downsampled=len(selected)<count,
                start_ns=self.times[0] if count else None, end_ns=self.times[count-1] if count else None,
                method='Cached full-session extrema buckets plus exact recent tail; endpoints and underlying gaps preserved')
            return pnl, exposure


def sampled_order_lifetimes(orders):
    """Keep the whole time extent, price extrema, and every filled/open order."""
    orders=sorted(orders,key=lambda order:order['startMs'])
    stride=max(1,math.ceil(len(orders)/2000))
    selected=set(range(0,len(orders),stride))
    if orders:selected.add(len(orders)-1)
    width=max(1,math.ceil(len(orders)/128))
    for start in range(0,len(orders),width):
        bucket=range(start,min(len(orders),start+width))
        selected.add(min(bucket,key=lambda i:orders[i]['price']))
        selected.add(max(bucket,key=lambda i:orders[i]['price']))
    return [order for i,order in enumerate(orders)
        if i in selected or order['endMs'] is None or order['filledQty']>0]


class LivePaper:
    def __init__(self, directory: Path, storage_health=None, paper_health=None, feed_health=None, native_metrics=None):
        self.directory=directory.resolve()
        self.storage_health=storage_health
        self.paper_health=paper_health
        self.feed_health=feed_health
        self.native_metrics=native_metrics
        self.manifest=json.loads((self.directory/'manifest.json').read_text())
        self.history=[]
        self.telemetry_history=TelemetryHistory([a['instrument'] if isinstance(a,dict) else 'HYPERLIQUID.'+a+'USDCP' for a in self.manifest.get('parameters',{}).get('assets',[])] or None)
        self.audit_offsets={}
        self.audit_orders={}
        self.audit_fills=[]
        self.audit_lock=Lock()
        self.state_lock=Lock()

    def state(self):
        with self.state_lock:
            return self._state()

    def _state(self):
        paths=sorted(self.directory.glob('*-portfolio.latest.json'))
        if not paths:
            return dict(status='warming up',execution_mode='LIVE PAPER · real incoming feeds · simulated execution',
                market_time_ns=time.time_ns(),snapshot_time_ns=0,parameters=self.manifest['parameters'],assumptions=self.manifest['assumptions'],
                limitations=self.manifest['limitations'],run_id=self.manifest['run_id'],events=[],markets=[])
        state=json.loads(paths[-1].read_text())
        state['native_session_id']=paths[-1].name.removesuffix('-portfolio.latest.json')
        if self.native_metrics:
            state.update(self.native_metrics.volume(state['native_session_id']))
        wall_ns=time.time_ns()
        for market in state.get('markets',[]):
            alpha=market.get('alpha')
            if alpha:
                alpha['receipt_age_seconds']=(wall_ns-alpha['received_ns'])/1e9 if alpha.get('received_ns') else None
                alpha['wall_expired']=bool(alpha.get('expires_ns') and wall_ns>=alpha['expires_ns'])
                alpha['snapshot_stale']=wall_ns-state['market_time_ns']>5_000_000_000
        age=(wall_ns-state['market_time_ns'])/1e9
        state.update(status='attention' if age>5 else ('stopped' if state.get('strategy_mode')=='Stopped' else ('running' if all(m.get('valid') for m in state.get('markets',[])) else ('warming up / partial' if state.get('open_order_count',0)>0 else 'warming up / paused'))),
            execution_mode='LIVE PAPER · real incoming feeds · native simulated execution',
            snapshot_time_ns=state['market_time_ns'],run_id=self.manifest['run_id'],
            parameters=self.manifest['parameters'],assumptions=self.manifest['assumptions'],limitations=self.manifest['limitations'],progress=0)
        if self.native_metrics:
            effective = state.get('effective_drawdown', {})
            state['parameters'] = dict(state['parameters'],
                drawdown_reduce_usd=effective.get('drawdown_reduce'),
                drawdown_shutdown_usd=effective.get('drawdown_shutdown'),
                drawdown_controls_status=state.get('effective_drawdown_status', 'unavailable'),
                drawdown_controls_asof_ns=state.get('effective_drawdown_asof_ns'))
        if state.get('quote_policy'):
            state['parameters'] = dict(state['parameters'], continuous=state['quote_policy'])
        if state.get('alpha_policy'):
            state['parameters'] = dict(state['parameters'], alpha_policy=state['alpha_policy'])
            state['parameters']['inactive_legacy_tick_parameters'] = {
                key: state['parameters'].pop(key) for key in ('target_ticks', 'band_half_ticks',
                    'net_pressure_ticks', 'asset_pressure_ticks') if key in state['parameters']}
        if self.feed_health:
            try:
                health=json.loads(self.feed_health.read_text())
                state['recorder_health']=f"{health.get('present',0)}/{health.get('expected',0)} present · {len(health.get('stale',[]))} stale · {len(health.get('invalid_books',[]))} invalid · {health.get('at_utc','unknown check time')}"
                state['recorder_health_details']=health
            except (OSError,ValueError):state['recorder_health']='monitor unavailable'
        state['storage']={}
        for name,path in [('raw',self.storage_health),('paper',self.paper_health)]:
            if path:
                try:state['storage'][name]=json.loads(path.read_text())
                except (OSError,ValueError):state['storage'][name]={'status':'unknown'}
        state['pause_reason']='; '.join(v.get('reason','storage guard stopped') for v in state['storage'].values() if v.get('reason'))
        recovery=state.get('data_recovery') or {}
        if age <= 5 and state.get('strategy_mode') != 'Stopped' and (recovery.get('draining_backlog') or (recovery.get('awaiting_snapshots',0) and not all(m.get('valid') for m in state.get('markets',[])))):
            state['status']='warming up / partial' if state.get('open_order_count',0)>0 and not recovery.get('draining_backlog') else 'warming up / paused'
            state['pause_reason']=f"Delivery backlog recovery: {recovery.get('awaiting_snapshots',0)} feeds awaiting fresh full snapshots; portfolio preserved"
        state['cached_strategy_mode'] = state.get('strategy_mode')
        if age > 5:
            state['strategy_mode'] = 'Unknown · stale snapshot'
        pnl, exposure = self.telemetry_history.read(paths[-1], state['market_time_ns'])
        state['pnl_history'] = pnl
        state['exposure_history'] = exposure
        state['history_metadata'] = dict(self.telemetry_history.metadata)
        state['alpha_policy_history'] = [p for p in self.telemetry_history.alpha_policies if p['timestamp_ns'] <= state['market_time_ns']]
        state['quote_policy_history'] = [p for p in self.telemetry_history.quote_policies
            if p['timestamp_ns'] <= state['market_time_ns']]
        events=[]
        for path in sorted(self.directory.glob('*-actions.csv'))+sorted(self.directory.glob('*-responses.csv')):
            import csv,io
            with path.open('rb') as f:
                header=f.readline().decode();f.seek(0,2);size=f.tell();f.seek(max(len(header),size-65536));tail=f.read().decode(errors='replace')
            lines=tail.splitlines()
            if size>65536:lines=lines[1:]
            for row in csv.DictReader(io.StringIO(header+'\n'.join(lines)+'\n')):
                try:
                    if None in row.values():continue
                    events.append(dict(timestamp_ns=int(row['timestamp']),instrument=row.get('instrument',''),event=row.get('action_type',row.get('response_type','')),side=row.get('side',''),price=float(row.get('price') or 0),quantity=float(row.get('quantity') or 0)))
                except (ValueError,TypeError):continue
        state['events']=sorted(events,key=lambda e:e['timestamp_ns'])[-80:]
        return state


    def market_history(self):
        with self.audit_lock:
            return self._market_history()

    def _market_history(self):
        import csv
        import io
        state = self.state()
        latest = sorted(self.directory.glob('*-portfolio.latest.json'))[-1]
        prefix = latest.name.removesuffix('-portfolio.latest.json')
        strategy = json.loads((self.directory/'runtime.json').read_text())['strategy_id']
        history = self.telemetry_history
        with history.lock:
            count=bisect_right(history.times,state['market_time_ns'])
            selected=sorted(set([i for i in history.selected if i<count]+([count-1] if count else [])))
            entries = {}
            for k, instrument in enumerate(history.ASSETS):
                entries[instrument] = dict(samples=[dict(t=history.times[i]/1e6,bid=None,ask=None,
                    mark=history.values[3+len(history.ASSETS)+2*k][i] if math.isfinite(history.values[3+len(history.ASSETS)+2*k][i]) else None,
                    fvs={strategy:history.values[4+len(history.ASSETS)+2*k][i] if math.isfinite(history.values[4+len(history.ASSETS)+2*k][i]) else None},
                    breakBefore=any(history.gaps[c][i]!=history.gaps[c][selected[n-1]] for c in (3+len(history.ASSETS)+2*k,4+len(history.ASSETS)+2*k)) if n else True)
                    for n,i in enumerate(selected)], orders=[], fills=[])
        for kind in ('actions','responses'):
            path=self.directory/(prefix+'-'+kind+'.csv')
            if not path.exists():continue
            with path.open() as stream:
                header=stream.readline()
                stream.seek(self.audit_offsets.get(path,stream.tell()))
                while True:
                    line=stream.readline()
                    if not line.endswith('\n'):break
                    row=next(csv.DictReader(io.StringIO(header+line)))
                    if int(row['timestamp'])>state['market_time_ns']:break
                    self.audit_offsets[path]=stream.tell()
                    instrument=row.get('instrument')
                    if instrument not in entries:continue
                    numeric=row['internal_order_id'];oid='|'.join((strategy,row['actor_id'],row['side'],numeric))
                    if oid not in self.audit_orders:
                        if len(self.audit_orders)>=4000000:raise ValueError('Recorded order history limit reached; no history silently cropped')
                        self.audit_orders[oid]=dict(id=oid,instrument=instrument,side=row['side'],price=float(row.get('price') or 0),qty=float(row.get('quantity') or 0),filledQty=0,startMs=None,endMs=None,outcome='pending')
                    order=self.audit_orders[oid];stamp=int(row['timestamp'])/1e6
                    event=row.get('action_type') or row.get('response_type')
                    if event=='submit':order['submitMs']=stamp
                    elif event=='cancel':order['cancelRequestedMs']=stamp
                    elif event=='accepted':order.update(startMs=stamp,outcome='active',price=float(row['price']),qty=float(row['remaining_quantity']))
                    elif event=='fill':
                        quantity=float(row['quantity']);order['filledQty']+=quantity;order['qty']=float(row['remaining_quantity'])
                        if len(self.audit_fills)>=500000:raise ValueError('Recorded fill history limit reached; no history silently cropped')
                        self.audit_fills.append(dict(t=stamp,side=row['side'],price=float(row['price']),qty=quantity,orderId=oid,instrument=instrument))
                        if float(row['remaining_quantity'])<=0:order.update(endMs=stamp,outcome='filled')
                    elif event in ('cancel_accepted','expired','rejected'):
                        order.update(endMs=stamp,outcome=event)
        # Retain exact source audits. Bound browser lifetimes over the ENTIRE
        # session while always displaying filled and currently open orders.
        grouped = {instrument: [] for instrument in entries}
        for order in self.audit_orders.values():
            if order['startMs'] is not None:
                grouped[order['instrument']].append(order)
        visible_orders=[]
        for orders in grouped.values():
            visible_orders.extend(sampled_order_lifetimes(orders))
        for order in visible_orders:
            if order['startMs'] is not None and order['startMs']<=state['market_time_ns']/1e6:
                copy=dict(order)
                if copy['endMs'] is not None and copy['endMs']>state['market_time_ns']/1e6:copy.update(endMs=None,outcome='active')
                entries[order['instrument']]['orders'].append(copy)
        for fill in self.audit_fills:
            if fill['t']<=state['market_time_ns']/1e6:entries[fill['instrument']]['fills'].append(fill)
        return dict(session_id=prefix,strategy_id=strategy,start_ms=state['history_metadata']['start_ns']/1e6,
            end_ms=state['history_metadata']['end_ns']/1e6,entries=entries,
            order_history_metadata=dict(total_orders=len(self.audit_orders), displayed_orders=len(visible_orders),
                method='Full-session sampled closed lifetimes with bucket price extrema; every filled/open order and every fill retained; complete source audits preserved'),
            label='Sampled historical prices (1s native microprice / fair value); full-session sampled closed order lifetimes, all filled/open orders and exact fill events',
            history_metadata=state['history_metadata'])


class Handler(BaseHTTPRequestHandler):
    def __init__(self, *args, replay: Replay, **kwargs):
        self.replay = replay
        super().__init__(*args, **kwargs)

    def do_GET(self):
        path = urlsplit(self.path).path
        if path in ("/", "/index.html"):
            body = Path(__file__).with_name("index.html").read_bytes()
            kind = "text/html; charset=utf-8"
        elif path == "/api/market-history":
            body = json.dumps(self.replay.market_history(), allow_nan=False).encode()
            kind = "application/json"
        elif path == "/api/state":
            body = json.dumps(self.replay.state(), allow_nan=False).encode()
            kind = "application/json"
        elif path == "/api/parameters":
            body = json.dumps(self.replay.state()["parameters"], allow_nan=False).encode()
            kind = "application/json"
        elif path == "/api/health":
            state = self.replay.state()
            body = json.dumps({k: state[k] for k in ("status", "execution_mode", "market_time_ns", "snapshot_time_ns", "run_id")}).encode()
            kind = "application/json"
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if self.headers.get("Origin") in ("http://127.0.0.1:8787", "http://localhost:8787"):
            self.send_header("Access-Control-Allow-Origin", self.headers["Origin"])
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *_):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--port", type=int, default=8788)
    parser.add_argument("--speed", type=float, default=1)
    parser.add_argument("--live-paper", action="store_true")
    parser.add_argument("--storage-health", type=Path)
    parser.add_argument("--paper-health", type=Path)
    parser.add_argument("--feed-health", type=Path)
    parser.add_argument("--strategy-state-url", default="http://127.0.0.1:8787/state.json?instruments=HYPERLIQUID.BTCUSDCP")
    args = parser.parse_args()
    replay = LivePaper(args.run, args.storage_health, args.paper_health, args.feed_health,
        NativeStrategyMetrics(args.strategy_state_url)) if args.live_paper else Replay(args.run, args.speed)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), partial(Handler, replay=replay))
    print(f"Market Making V1 http://127.0.0.1:{args.port}; live paper={args.live_paper}; simulation only", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
