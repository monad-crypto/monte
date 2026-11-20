"""Deterministic ABI logs served through the writer's real RPC acquisition path."""
from contextlib import contextmanager
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading

START = int(datetime(2026, 8, 13, 15, 6, tzinfo=timezone.utc).timestamp())
FIRST_BLOCK = 1000
# The scenario's events span 240 seconds of the 15:00-15:15 window. The chain
# runs on, empty, to the window's last block so that a bounded recording closes
# the window and writes it; one stopping partway through writes nothing.
LAST_OFFSET = 539
ADDRESS = '0x34b6552d57a35a1d042ccae1951bd1c370112a6f'
# Hashes of the official Exchange ABI event signatures (not writer constants).
TOPICS = {
    'request': '02d2bf39d2355aaa5486487e934403fd3ba3f88c73ab71938cee11931fddeb7b',
    'request_v2': 'b585865280072cb0f2cb5cf0f49f0e0224c09fa012c92c5f33eabf10287b8beb',
    'placed': '5d5d31f82cb7d7cf1b09787031cd282c6accc62145d50de980d298bb340a9aba',
    'changed': 'bf5d27a683d1ce858f6095fde2cc9837ba595c533e97576c5ff3de4376ccbf3c',
    'cancelled': 'e9805f82cb3729e97b234bb6bb4f90ea971e2c274201ff71818ebde153e1b0a6',
    'maker': 'f5f5aef063f495816b6982c44c70c97c8fbec2fa24b73487e6542ce021431214',
    'maker_v2': 'a59d6df87b5cb9e8cca8c09e8f1e240b7a1d4a2ee8f6c636c12ce22b43b82d70',
    'taker_v2': '9d9bc0117914a61672fc4d289495e1031d64c5f8d4a714db38b52c85856d4999',
    'batch': 'c2813e86d911b51775079b03b9fcab443ec450bc1634cf75dd578874a0af7add',
    'position_closed': '599b5f439ed4daf1f28ae8638e5439d3982e8001fb26dd8f70021b38672eb26f',
}


# The collateral token and the one perpetual the scenario trades, as the
# exchange's views report them, so the recorder can resolve market 10.
COLLATERAL = '0x00000000efe302beaa2b3e6e1b18d08d69a9012a'
MARKET_ID = 10


def _word(value):
    return f'{value:064x}'


def _string(text):
    data = text.encode().hex()
    return _word(len(text)) + data.ljust(-(-len(data) // 64) * 64, '0')


def _perpetual_info(symbol, price_decimals, lot_decimals):
    # The tuple's offset, its 30-word head (name and symbol offsets, price and
    # lot decimals, ..., the status at field 22, 4 for trading), then the two
    # strings.
    name = _string(f'{symbol} Perp')
    head = [0] * 30
    head[0] = 30 * 32
    head[1] = 30 * 32 + len(name) // 2
    head[2] = price_decimals
    head[3] = lot_decimals
    head[22] = 4
    return '0x' + _word(32) + ''.join(map(_word, head)) + name + _string(symbol)


# `eth_call` data (selector and arguments) to return data, per contract.
VIEWS = {
    (ADDRESS, '0x8bc5b3c5'): '0x' + _word(0) * 3 + _word(6) + COLLATERAL[2:].rjust(64, '0') + _word(0),
    (ADDRESS, '0x00092cce' + _word(MARKET_ID)): _perpetual_info('MON', 6, 0),
    (COLLATERAL, '0x95d89b41'): '0x' + _word(32) + _string('AUSD'),
    (COLLATERAL, '0x313ce567'): '0x' + _word(6),
}


def logs():
    rows = []
    def emit(t, name, words):
        index = sum(int(r['blockNumber'], 16) == FIRST_BLOCK+t for r in rows)
        rows.append(dict(address=ADDRESS, topics=['0x'+TOPICS[name]],
                         data='0x'+''.join(f'{w % (1 << 256):064x}' for w in words),
                         blockNumber=hex(FIRST_BLOCK+t), transactionIndex='0x0',
                         logIndex=hex(index), transactionHash=f'0x{FIRST_BLOCK+t:064x}',
                         blockHash=f'0x{FIRST_BLOCK+t:064x}',
                         blockTimestamp=hex(START+t), removed=False))
    def request(t, order, kind, price, qty, expiry=0, v2=False, market=10):
        words = [market, 7, 1, order, kind, price*10**6, qty,
                 FIRST_BLOCK+expiry if expiry else 0, 0, 0, 0, 20, 100, 0, 0, 0, 100000]
        # ABI bytes extension: 18-word head followed by length and padded bytes.
        if v2:
            words += [18*32, 3, int.from_bytes(b'abc'+b'\0'*29, 'big')]
        emit(t, 'request_v2' if v2 else 'request', words)
    def place(t, order, kind, price, qty, expiry=0, v2=False):
        request(t, 0, kind, price, qty, expiry, v2)
        emit(t, 'placed', [order, qty, 0, 0, 0])
        emit(t, 'batch', [1])
    def change(t, order, price, qty, expiry=0, v2=False):
        request(t, order, 6, price, qty, expiry, v2)
        emit(t, 'changed', [order, price*10**6, qty, FIRST_BLOCK+expiry if expiry else 0, 0, 0])
        emit(t, 'batch', [1])
    def fill(t, order, price, qty, v2=False, close=False):
        request(t, 0, 0, price, qty, v2=v2)
        if close:
            emit(t, 'position_closed', [10, 7, 0, price*10**6, 0, 0])
        emit(t, 'maker_v2' if v2 else 'maker', [10, 7, order, price*10**6, qty, 0, 0, 0, 0] + ([3, 17] if v2 else []))
        if v2: emit(t, 'taker_v2', [price*10**6, 10**6, 10**6, qty, 0, 0, 0, 3, 19])
        emit(t, 'batch', [1])
    place(0, 50, 0, 95, 100)
    place(0, 2, 0, 95, 200)
    place(0, 11, 1, 110, 100)
    place(0, 20, 0, 99, 100, expiry=30)
    place(0, 30, 1, 101, 100, expiry=75)
    change(20, 50, 95, 150)
    change(40, 20, 99, 80, expiry=100)
    fill(50, 20, 99, 10)
    # No selected event until after the 60-second snapshot and ask expiry.
    place(80, 21, 0, 96, 100)
    # An expiring placement after the replay seed tests expiry serialization.
    place(85, 31, 1, 102, 60, expiry=105)
    # Upgrade halfway through the same historical replay.
    place(121, 40, 0, 98, 120, v2=True)
    place(122, 41, 1, 103, 90, v2=True)
    change(125, 40, 98, 130, v2=True)
    fill(130, 41, 103, 20, v2=True)
    place(140, 45, 2, 102, 30, v2=True)
    fill(145, 45, 102, 5, v2=True, close=True)
    request(155, 40, 4, 0, 0, v2=True)
    emit(155, 'cancelled', [0, 0, 0])
    emit(155, 'batch', [1])
    fill(170, 41, 103, 10, v2=True)
    # Independent transactions clear request context; unconfigured markets
    # must not donate request context to a configured market.
    request(180, 0, 0, 500, 10, v2=True, market=999)
    emit(180, 'placed', [60, 10, 0, 0, 0])
    emit(180, 'batch', [1])
    return rows


@contextmanager
def rpc_server():
    rows = logs()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args): pass
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            # The shared JSON-RPC client sends batches as a JSON array.
            response = [self.answer(r) for r in body] if isinstance(body, list) else self.answer(body)
            payload = json.dumps(response).encode()
            self.send_response(200)
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        def answer(self, request):
            method, params = request['method'], request['params']
            if method == 'eth_blockNumber':
                result = hex(FIRST_BLOCK+LAST_OFFSET)
            elif method == 'eth_getBlockByNumber':
                # The engine follows finalized blocks and asks for the tag by
                # name; this chain is wholly final, so its last block is it.
                tag = params[0]
                block = FIRST_BLOCK+LAST_OFFSET if tag in ('finalized', 'latest') else int(tag, 16)
                result = {
                    'number': hex(block),
                    'hash': f'0x{block:064x}',
                    'timestamp': hex(START+block-FIRST_BLOCK),
                }
            elif method == 'eth_call' and (params[0]['to'].lower(), params[0]['data'].lower()) in VIEWS:
                result = VIEWS[(params[0]['to'].lower(), params[0]['data'].lower())]
            elif method == 'eth_getLogs':
                f = params[0]
                result = [r for r in rows if int(f['fromBlock'],16) <= int(r['blockNumber'],16) <= int(f['toBlock'],16)
                          and r['topics'][0] in f['topics'][0] and r['address'] == f['address']]
            else:
                raise AssertionError(method)
            return {'jsonrpc':'2.0', 'id':request['id'], 'result':result}
    server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread = threading.Thread(target=server.serve_forever,daemon=True)
    thread.start()
    try: yield f'http://127.0.0.1:{server.server_port}'
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
