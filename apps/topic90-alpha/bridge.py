"""Read-only Allora/Atlas ingestion; optional local native-paper control delivery."""
from __future__ import annotations
import argparse
import asyncio
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
import os
import re
from pathlib import Path
import time

MINUTE = 60_000_000_000
NETWORK = 'allora-testnet-1'
RPC = 'https://allora-rpc.testnet.allora.network'
ATLAS = 'https://forge-data.allora.run/api'


def control_payload(command):
    # Tagged serde commands buffer exponent-form numbers as maps when Avro
    # enables arbitrary_precision. Preserve their decimal value on the wire.
    raw = json.dumps(command, allow_nan=False)
    return re.sub(r'("(?:\\.|[^"\\])*")|(-?\d+(?:\.\d+)?[eE][+-]?\d+)',
                  lambda match: match[1] if match[1] else format(Decimal(match[2]), 'f'), raw).encode()


def timestamp_ns(value):
    match = re.fullmatch(r'(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)', value)
    if not match:
        raise ValueError('invalid timestamp or missing timezone')
    stamp = datetime.fromisoformat(match[1] + match[3].replace('Z', '+00:00'))
    return int(stamp.timestamp()) * 1_000_000_000 + int((match[2] or '').ljust(9, '0'))


def fresh_header(header, now_ns):
    return (header['chain_id'] == NETWORK and int(header['height']) > 0
            and 0 <= now_ns - timestamp_ns(header['time']) < 15_000_000_000)


def labels(event):
    names, values = event['labelNames'], json.loads(event['combinedValue'])
    if not isinstance(names, list) or not isinstance(values, list) or len(names) != len(values) or len(names) > 4096:
        raise ValueError('ambiguous label/value array')
    if any(not isinstance(n, str) or not n.isalnum() or n != n.lower() for n in names) or len(set(names)) != len(names):
        raise ValueError('invalid or duplicate asset labels')
    result = {}
    for name, value in zip(names, values):
        try:
            number = float(value)
            if isinstance(value, bool) or not math.isfinite(number):
                continue
            result[name] = number
        except (ValueError, TypeError):
            continue  # An invalid asset never invalidates another asset's forecast.
    return result


def validate_contract(topic):
    metadata=topic.get('metadata','').lower()
    if ('3 minute' not in metadata or 'log-return' not in metadata or 'hyperliquid' not in metadata
            or topic.get('allowNegative') is not True or topic.get('requireUnity',False) is not False
            or topic.get('outputArity')!='TOPIC_OUTPUT_ARITY_MULTI'):
        raise ValueError('Topic90 signed three-minute native Hyperliquid contract changed')


def registry(payload, assets, observed_ns):
    if payload.get('next'):
        raise ValueError('truncated Atlas registry')
    result = {}
    for row in payload['results']:
        v = row['values']
        coin = v.get('coin')
        if coin not in assets or v.get('symbol') != coin.lower() or v.get('market_group') != 'perp':
            continue
        if v.get('status') != 'consumable' or v.get('candle_dataset_name') != 'hl_' + coin.lower() + '_1min':
            continue
        if not 0 <= observed_ns - timestamp_ns(v['updated_at']) <= 5 * MINUTE:
            continue
        if coin in result:
            raise ValueError('ambiguous native Hyperliquid identity')
        result[coin] = dict(dataset_id=int(v['candle_dataset_id']), dataset_name=v['candle_dataset_name'])
    if len({v['dataset_id'] for v in result.values()}) != len(result):
        raise ValueError('aliased native asset dataset IDs')
    return result


def snapshot(event, height, received_ns, nonce_header, publication, mappings, groups, anchor_observed_ns, assets):
    if event.get('topicId') != '90' or nonce_header['chain_id'] != NETWORK or publication['block']['header']['chain_id'] != NETWORK:
        raise ValueError('wrong topic/network')
    nonce = int(event['nonce'])
    header = publication['block']['header']
    if int(nonce_header['height']) != nonce or int(header['height']) != height or height <= nonce:
        raise ValueError('publication height does not match proof')
    nonce_ns, pub_ns = timestamp_ns(nonce_header['time']), timestamp_ns(header['time'])
    target = nonce_ns // MINUTE * MINUTE
    if not nonce_ns <= pub_ns <= received_ns <= anchor_observed_ns or anchor_observed_ns >= target + 3 * MINUTE:
        raise ValueError('future, reordered or expired publication/anchor receipt')
    forecasts = labels(event)
    by_id = {}
    for group in groups:
        dataset_id = int(group['dataset_id'])
        if dataset_id in by_id:
            raise ValueError('duplicate dataset group')
        by_id[dataset_id] = group['rows']
    output = {}
    for coin in assets:
        asset = dict(total_log_return=forecasts.get(coin.lower()), anchor_price=None,
                     anchor_open_ns=None, anchor_observed_ns=anchor_observed_ns, off_reason=None)
        mapping = mappings.get(coin)
        if coin.lower() not in forecasts:
            asset['off_reason'] = 'asset prediction absent or invalid'
        elif mapping is None:
            asset['off_reason'] = 'unverified native asset identity'
        else:
            rows = by_id.get(mapping['dataset_id'], [])
            exact = [r for r in rows if timestamp_ns(r['timestamp']) == target - MINUTE]
            if len(exact) != 1:
                asset['off_reason'] = 'exact completed anchor missing or duplicated'
            else:
                try:
                    price = float(exact[0]['values']['close'])
                    if not math.isfinite(price) or price <= 0:
                        raise ValueError('bad close')
                    if timestamp_ns(exact[0]['created_at']) > anchor_observed_ns:
                        raise ValueError('future row availability')
                    asset.update(anchor_price=price, anchor_open_ns=target - MINUTE)
                except (KeyError, ValueError, TypeError):
                    asset['off_reason'] = 'invalid or future anchor'
        output['HYPERLIQUID.' + coin + 'USDCP'] = asset
    return dict(network=NETWORK, topic_id=90, nonce=nonce, publication_height=height,
                publication_hash=publication['block_id']['hash'], nonce_time_ns=nonce_ns,
                publication_time_ns=pub_ns, received_ns=received_ns, target_start_ns=target,
                expires_ns=target + 3 * MINUTE, anchor_source='atlas_hl_1min_completed_close', assets=output)


class Audit:
    """Append-only segments; stop rather than delete receipts or consume the disk reserve."""
    def __init__(self, directory, segment_bytes=16 * 1024**2, max_segments=64, free_floor=20 * 1024**3):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self.segment_bytes, self.max_segments, self.free_floor = segment_bytes, max_segments, free_floor
        paths = sorted(self.directory.glob('receipts-*.jsonl'))
        self.segment = int(paths[-1].stem.split('-')[1]) if paths else 0
        self.file = None

    def write(self, row):
        space = os.statvfs(self.directory)
        if space.f_bavail * space.f_frsize < self.free_floor:
            raise OSError('alpha audit reached free-disk safety floor')
        body = (json.dumps(row, allow_nan=False, separators=(',', ':')) + '\n').encode()
        if len(body) > self.segment_bytes:
            raise OSError('alpha receipt exceeds segment bound')
        path = self.directory / f'receipts-{self.segment:04}.jsonl'
        if path.exists() and path.stat().st_size + len(body) > self.segment_bytes:
            self.segment += 1
            path = self.directory / f'receipts-{self.segment:04}.jsonl'
        if self.segment >= self.max_segments:
            raise OSError('preserved alpha audit reached bounded total cap')
        with path.open('ab') as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())

    def health(self, **row):
        row['at_ns'] = time.time_ns()
        temp = self.directory / 'health.tmp'
        temp.write_text(json.dumps(row, allow_nan=False))
        temp.replace(self.directory / 'health.json')


async def run(args):
    import httpx
    from allora_sdk.rpc_client import AlloraRPCClient
    from allora_sdk.rpc_client.config import AlloraNetworkConfig
    from allora_sdk.rpc_client.client_websocket_events import EventAttributeCondition
    from allora_sdk.rpc_client.protos.emissions.v10 import EventNetworkInferenceBundle, GetTopicRequest
    import nats

    assets = json.loads(args.manifest.read_text())['parameters']['assets']
    assets = [a['instrument'].split('.')[1].removesuffix('USDCP') if isinstance(a, dict) else a for a in assets]
    if not assets or len(assets) > 16 or len(set(assets)) != len(assets) or any(not a.isalnum() or a != a.upper() for a in assets):
        raise ValueError('manifest requires up to16 explicit canonical native crypto assets')
    key = os.environ.get('FORGE_API_KEY')
    if not key and args.key_file:
        key = next((line.split('=',1)[1].strip().strip('\"\'') for line in args.key_file.read_text().splitlines() if line.startswith('FORGE_API_KEY=')),None)
    if not key:
        raise ValueError('FORGE_API_KEY required from the authorized local environment')
    audit = Audit(args.output)
    nc = await nats.connect(args.nats) if args.control_subject else None
    network = AlloraNetworkConfig.testnet()
    client = AlloraRPCClient(wallet=None, network=network)
    queue = asyncio.Queue(maxsize=4)
    state = dict(header_seen=0.0, poll_proven_at=0.0, last_nonce=0, last_height=0, rejected=0, accepted=0, ingestion_failed=False)
    checkpoint = args.output / 'checkpoint.json'
    if checkpoint.exists():
        prior = json.loads(checkpoint.read_text())
        state.update(last_nonce=int(prior['nonce']), last_height=int(prior['publication_height']))

    async def control(command):
        if nc is None:
            return dict(accepted=True, message='observe only; no native controls sent')
        response = await nc.request(args.control_subject, control_payload(dict(command,strategy_id=args.strategy_id)), timeout=3)
        result = json.loads(response.data)
        if not result.get('accepted'):
            raise ValueError('native control rejected: ' + result.get('message', 'unknown'))
        return dict(accepted=result['accepted'], message=result.get('message'))

    # Observe the SDK's own header heartbeat at its supported transport boundary.
    # The SDK intentionally consumes these frames before generic event callbacks.
    connect = client.events.connect_fn
    class ObservedSocket:
        def __init__(self, socket):
            self.socket = socket
        def __getattr__(self, name):
            return getattr(self.socket, name)
        async def recv(self):
            message = await self.socket.recv()
            try:
                value = json.loads(message).get('result', {}).get('data', {})
                if value.get('type') == 'tendermint/event/NewBlockHeader':
                    head = value['value']['header']
                    if head['chain_id'] == NETWORK and 0 <= time.time_ns() - timestamp_ns(head['time']) < 15_000_000_000:
                        state['header_seen'] = time.monotonic()
            except (KeyError, ValueError, TypeError):
                pass
            return message
    async def observed_connect(url):
        return ObservedSocket(await connect(url))
    client.events.connect_fn = observed_connect

    async def publication(event, height):
        if event.outlier_resistant:
            return
        try:
            queue.put_nowait((event.to_dict(), int(height), time.time_ns()))
        except asyncio.QueueFull:
            state['rejected'] += 1
            state['header_seen'] = 0
            audit.write(dict(kind='gap', reason='bounded publication queue full', received_ns=time.time_ns()))

    async def request(http, route, max_bytes=4 * 1024**2, method='GET', **kwargs):
        for attempt in range(3):
            try:
                async with http.stream(method, route, **kwargs) as response:
                    response.raise_for_status()
                    body = bytearray()
                    async for chunk in response.aiter_bytes():
                        body.extend(chunk)
                        if len(body) > max_bytes:
                            raise ValueError('HTTP receipt exceeds bounded response size')
                return json.loads(body)
            except (httpx.TimeoutException, httpx.TransportError, httpx.HTTPStatusError) as error:
                if attempt == 2 or (isinstance(error, httpx.HTTPStatusError) and error.response.status_code not in (429, 500, 502, 503, 504)):
                    raise
                await asyncio.sleep(0.5 * (2 ** attempt))

    async with httpx.AsyncClient(timeout=10) as http:
        process_lock = asyncio.Lock()
        async def process(event, height, received_ns):
            async with process_lock:
                await process_locked(event, height, received_ns)

        async def process_locked(event, height, received_ns):
            nonce = int(event['nonce'])
            if nonce <= state['last_nonce'] or height <= state['last_height']:
                return
            nonce_block = await request(http, RPC + '/header', params={'height': nonce})
            commit = await request(http, RPC + '/commit', params={'height': height})
            signed = commit['result']['signed_header']
            if int(signed['commit']['height']) != height:
                raise ValueError('publication commit height mismatch')
            pub = dict(result=dict(block=dict(header=signed['header']), block_id=signed['commit']['block_id']))
            nonce_header = nonce_block['result']['header']
            target = timestamp_ns(nonce_header['time']) // MINUTE * MINUTE
            if time.time_ns() >= target + 3 * MINUTE:
                audit.write(dict(kind='expired_catchup', nonce=nonce, publication_height=height, received_ns=received_ns))
                return
            reg = await request(http, ATLAS + '/rows/', headers={'X-API-Key': key},
                                params={'dataset_name': 'current_hl_universe', 'limit': 1000})
            mapping = registry(reg, assets, time.time_ns())
            opening = datetime.fromtimestamp((target - MINUTE) / 1e9, timezone.utc).isoformat()
            groups = []
            if mapping:
                candles = await request(http, ATLAS + '/rows/', headers={'X-API-Key': key}, params={
                    'dataset_names': ','.join(v['dataset_name'] for v in mapping.values()),
                    'start': opening, 'end': opening, 'ordering': '-timestamp', 'limit': 1})
                groups = candles['datasets']
            observed = time.time_ns()
            value = snapshot(event, height, received_ns, nonce_header, pub['result'], mapping, groups, observed, assets)
            # Persist inputs before applying them; no later candle revisions replace this receipt.
            audit.write(dict(kind='publication', snapshot=value, event=event, nonce_header=nonce_header,
                             publication=pub['result'], signed_commit=commit['result'], mapping=mapping, anchor_groups=groups))
            result = await control(dict(command='set_portfolio_alpha_snapshot', snapshot=value))
            audit.write(dict(kind='native_ack', nonce=nonce, at_ns=time.time_ns(), result=result))
            state.update(last_nonce=nonce, last_height=height, accepted=state['accepted'] + 1, ingestion_failed=False)
            temp = checkpoint.with_suffix('.tmp')
            temp.write_text(json.dumps(dict(nonce=nonce, publication_height=height)))
            temp.replace(checkpoint)
            print('verified alpha publication', nonce, height, 'anchors', sum(a['anchor_price'] is not None for a in value['assets'].values()), flush=True)

        async def consume():
            while True:
                event, height, received = await queue.get()
                try:
                    await process(event, height, received)
                except OSError:
                    raise  # Storage failures stop ingestion and let the native source lease expire.
                except Exception as error:
                    state['rejected'] += 1
                    state['ingestion_failed'] = True
                    audit.write(dict(kind='rejected_publication', height=height, received_ns=received, reason=str(error)[:200]))
                finally:
                    queue.task_done()

        async def catchup():
            query = 'emissions.v10.EventNetworkInferenceBundle.topic_id=\'"90"\''
            if state['last_height']:
                query += ' AND block.height>' + str(state['last_height'])
            data = await request(http, RPC, method='POST', max_bytes=16 * 1024**2,
                                 json=dict(jsonrpc='2.0', id=time.time_ns(), method='block_search',
                                           params=dict(query=query, per_page='1', order_by='desc')))
            found = data['result']
            audit.write(dict(kind='catchup', received_ns=time.time_ns(), after_height=state['last_height'],
                             available=int(found['total_count']), bounded_blocks=len(found['blocks']),
                             gap=int(found['total_count']) > 1))
            for block in reversed(found['blocks']):
                height = int(block['block']['header']['height'])
                rows = await request(http, RPC + '/block_results', max_bytes=16 * 1024**2, params={'height': height})
                received = time.time_ns()
                for event in rows['result'].get('finalize_block_events', []):
                    if event['type'] != 'emissions.v10.EventNetworkInferenceBundle':
                        continue
                    attr = {a['key']: a['value'] for a in event['attributes']}
                    if json.loads(attr['topic_id']) != '90' or json.loads(attr.get('outlier_resistant', 'false')):
                        continue
                    value = dict(topicId='90', nonce=json.loads(attr['nonce']),
                                 labelNames=json.loads(attr['label_names']), combinedValue=attr['combined_value'])
                    await process(value, height, received)

        async def heartbeat():
            next_poll, backoff = 0.0, 5.0
            bootstrap = True
            while True:
                now = time.monotonic()
                stream_healthy = now - state['header_seen'] < 15 and not state['ingestion_failed']
                healthy = (stream_healthy or now - state['poll_proven_at'] < 15) and not state['ingestion_failed']
                if bootstrap or (not stream_healthy and now >= next_poll):
                    try:
                        # Gateway GET caches can lag a minute. POST reads with unique IDs
                        # keep the same strict timestamp proof, without using cached latest.
                        head = (await request(http, RPC, method='POST',
                                              json=dict(jsonrpc='2.0', id=time.time_ns(),
                                                        method='header', params={})))['result']['header']
                        healthy = fresh_header(head, time.time_ns())
                        audit.write(dict(kind='poll_header', received_ns=time.time_ns(), header=head, healthy=healthy))
                        if healthy:
                            state['poll_proven_at'] = time.monotonic()
                        await catchup()
                        healthy = (time.monotonic() - state['header_seen'] < 15 or time.monotonic() - state['poll_proven_at'] < 15) and not state['ingestion_failed']
                        backoff = 5.0
                    except Exception as error:
                        healthy = False
                        backoff = min(30.0, backoff * 2)
                        audit.write(dict(kind='poll_failure', at_ns=time.time_ns(), reason=str(error)[:200]))
                    next_poll = time.monotonic() + backoff
                    bootstrap = False
                stamp = time.time_ns()
                audit.write(dict(kind='source_health', received_ns=stamp, healthy=healthy))
                try:
                    await control(dict(command='set_portfolio_alpha_source_health', received_ns=stamp, healthy=healthy))
                    status = 'online' if healthy else 'alpha off: chain source unavailable'
                except Exception as error:
                    status = 'alpha off: native control unavailable'
                    audit.write(dict(kind='control_unavailable', at_ns=stamp, reason=str(error)[:200]))
                audit.health(status=status, **state)
                await asyncio.sleep(5)

        try:
            topic=await asyncio.wait_for(client.emissions.query.get_topic(GetTopicRequest(topic_id=90)),15)
            validate_contract(topic.to_dict()['topic'])
            audit.write(dict(kind='topic_contract',received_ns=time.time_ns(),topic=topic.to_dict()['topic']))
            await client.events.subscribe_new_block_events_typed(EventNetworkInferenceBundle,
                [EventAttributeCondition('topic_id', '=', json.dumps('90'))], publication)
            tasks = [asyncio.create_task(consume()), asyncio.create_task(heartbeat())]
            if args.duration:
                await asyncio.wait_for(asyncio.gather(*tasks), args.duration)
            else:
                await asyncio.gather(*tasks)
        except asyncio.TimeoutError:
            pass
        finally:
            for task in locals().get('tasks', []):
                task.cancel()
            await asyncio.gather(*locals().get('tasks', []), return_exceptions=True)
            await client.events.stop()
            client.grpc_client.close()
            if nc:
                try:
                    await control(dict(command='set_portfolio_alpha_source_health', received_ns=time.time_ns(), healthy=False))
                except Exception:
                    pass  # Native lease still expires within15s if the control service is unavailable.
                finally:
                    await nc.close()
            audit.health(status='stopped; native alpha source lease expires', **state)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--key-file', type=Path, help='Authorized local env file; reads only FORGE_API_KEY, never logs it')
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--nats', default='nats://127.0.0.1:4222')
    parser.add_argument('--strategy-id', help='Exact native simulation strategy ID required with control subject')
    parser.add_argument('--control-subject', help='Omit for read-only observation; native paper control subject only')
    parser.add_argument('--duration', type=float, default=0)
    args = parser.parse_args()
    if args.control_subject and not args.strategy_id:
        parser.error('--strategy-id is required for native control delivery')
    if args.control_subject and not args.nats.startswith(('nats://127.0.0.1:', 'nats://localhost:')):
        parser.error('paper controls require local NATS')
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
