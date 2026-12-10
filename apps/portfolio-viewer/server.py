"""Read-only local portal for timestamped native Monte simulation telemetry."""
from __future__ import annotations

import argparse
from bisect import bisect_right
from datetime import datetime, timezone
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import time
from urllib.parse import urlsplit

MAX_INPUT_BYTES = 100 * 1024**2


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


class LivePaper:
    def __init__(self, directory: Path):
        self.directory=directory.resolve()
        self.manifest=json.loads((self.directory/'manifest.json').read_text())
        self.history=[]

    def state(self):
        paths=sorted(self.directory.glob('*-portfolio.latest.json'))
        if not paths:
            return dict(status='warming up',execution_mode='LIVE PAPER · real incoming feeds · simulated execution',
                market_time_ns=time.time_ns(),snapshot_time_ns=0,parameters=self.manifest['parameters'],assumptions=self.manifest['assumptions'],
                limitations=self.manifest['limitations'],run_id=self.manifest['run_id'],events=[],markets=[])
        state=json.loads(paths[-1].read_text())
        age=(time.time_ns()-state['market_time_ns'])/1e9
        state.update(status='attention' if age>5 else ('running' if all(m.get('valid') for m in state.get('markets',[])) else 'warming up / paused'),
            execution_mode='LIVE PAPER · real incoming feeds · native simulated execution',
            snapshot_time_ns=state['market_time_ns'],run_id=self.manifest['run_id'],
            parameters=self.manifest['parameters'],assumptions=self.manifest['assumptions'],limitations=self.manifest['limitations'],progress=0)
        stamp=state['market_time_ns']
        if not self.history or self.history[-1][0]!=stamp:
            self.history.append([stamp,state['pnl_after_fees']]);self.history=self.history[-1800:]
        state['pnl_history']=self.history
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


class Handler(BaseHTTPRequestHandler):
    def __init__(self, *args, replay: Replay, **kwargs):
        self.replay = replay
        super().__init__(*args, **kwargs)

    def do_GET(self):
        path = urlsplit(self.path).path
        if path in ("/", "/index.html"):
            body = Path(__file__).with_name("index.html").read_bytes()
            kind = "text/html; charset=utf-8"
        elif path == "/api/state":
            body = json.dumps(self.replay.state(), allow_nan=False).encode()
            kind = "application/json"
        elif path == "/api/parameters":
            body = json.dumps(self.replay.manifest["parameters"], allow_nan=False).encode()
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
    args = parser.parse_args()
    replay = LivePaper(args.run) if args.live_paper else Replay(args.run, args.speed)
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
