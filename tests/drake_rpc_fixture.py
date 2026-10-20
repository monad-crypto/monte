"""A deterministic Drake chain, served through the writer's real RPC path.

The writer talks to a contract per market, discovered by calling
`getOrderBookByInstId` on the common helper, and reads order events from both
that order book and the shared trading contract. This serves all of it from
synthetic logs so recording can be exercised without an endpoint.

`DRAKE_SNAPSHOT_DEPTH=0` keeps `getTopNBuyOrders` out of the picture, so the
book is built purely from events, which is the path live recording takes.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading

START = int(datetime(2026, 9, 2, 12, 0, tzinfo=timezone.utc).timestamp())
FIRST_BLOCK = 5000
LAST_OFFSET = 240

TRADING = '0xe6dfd064f1cff4f62236fc862a2543ea98380f32'
COMMON_HELPER = '0x4939aef78cd2dc2bae5bf9da51c61a113cae909a'
PLATFORM_MANAGER = '0x7940575377c3c2abda23813c123b4c880e217d6d'
# Discovery asks for every market in the checked-in config, so derive an
# order book address from the id rather than listing a few.
def order_book(market_id: int) -> str:
    return f'0x{0x0b0000 + market_id:040x}'


# The markets this chain actually trades on; the rest stay empty, as they do
# in a real recording where only some markets see activity.
ACTIVE_MARKETS = (1, 2)

GET_ORDER_BOOK_BY_INST_ID = '0xde4a872c'
GET_TOP_N_BUY_ORDERS = '0x034f9c38'
GET_TOP_N_SELL_ORDERS = '0x0d9c0d95'

# The writer's own event signature hashes, so its filters match.
TOPICS = {
    'limit_order_created':
        '0xeaf5470433a5179c06bf6ad36a2c85fe298226723b1541d01efbf4812ddbba7b',
    'order_cancelled':
        '0x61b9399f2f0f32ca39ce8d7be32caed5ec22fe07a6daba3a467ed479ec606582',
    'maker_order_matched':
        '0xac00b2d1936743fb0963bb175b6d8eb668d279df563a726672254db16df3ea7b',
}


def word(value: int) -> str:
    return f'{value % (1 << 256):064x}'


def address_topic(address: str) -> str:
    return '0x' + word(int(address, 16))


def log(block_offset: int, index: int, address: str, topics, words) -> dict:
    block = FIRST_BLOCK + block_offset
    return dict(address=address,
                topics=topics,
                data='0x' + ''.join(word(w) for w in words),
                blockNumber=hex(block),
                transactionIndex='0x0',
                logIndex=hex(index),
                transactionHash=f'0x{block:064x}',
                blockHash=f'0x{block:064x}',
                blockTimestamp=hex(START + block_offset),
                removed=False)


BUY, SELL = 1, 2
MAKER = '0x' + '11' * 20
TAKER = '0x' + '22' * 20


# Drake order ids are unique across markets, and the writer leans on that:
# an event that names no market is attributed by finding the book its order
# rests on. Ids that collide would make that attribution ambiguous.
def bid_id(market_id: int, n: int) -> int:
    return 1_000 * market_id + n


def ask_id(market_id: int, n: int) -> int:
    return 1_000 * market_id + 500 + n


def resting_bid_id(market_id: int, n: int) -> int:
    return 1_000 * market_id + 900 + n


def resting_ask_id(market_id: int, n: int) -> int:
    return 1_000 * market_id + 950 + n


def logs() -> list:
    """Order activity on two markets, spread across four minutes.

    LimitOrderCreated and OrderCancelled come from the shared trading
    contract; MakerOrderMatched from the market's own order book.
    """
    rows = []

    def emit(offset, address, topic_key, topics, words):
        index = sum(1 for r in rows if int(r['blockNumber'], 16) == FIRST_BLOCK + offset)
        rows.append(log(offset, index, address, [TOPICS[topic_key], *topics], words))

    for market_id in ACTIVE_MARKETS:
        book = order_book(market_id)
        base_price = 50_000_000 * market_id
        for n in range(3):
            # side, totalSize, postedSize, limitPrice, reduceOnly
            emit(n, TRADING, 'limit_order_created',
                 [address_topic(MAKER), '0x' + word(bid_id(market_id, n)),
                  '0x' + word(market_id)],
                 [BUY, 500, 500, base_price - 1_000 * n, 0])
            emit(n, TRADING, 'limit_order_created',
                 [address_topic(MAKER), '0x' + word(ask_id(market_id, n)),
                  '0x' + word(market_id)],
                 [SELL, 400, 400, base_price + 1_000 * n, 0])
        # A fill against the best bid, then a cancel of an ask.
        # instId, orderSide, size, price
        emit(70, book, 'maker_order_matched',
             ['0x' + word(bid_id(market_id, 0)), address_topic(MAKER), address_topic(TAKER)],
             [market_id, BUY, 120, base_price])
        emit(140, TRADING, 'order_cancelled',
             ['0x' + word(ask_id(market_id, 1))], [])
    rows.sort(key=lambda r: (int(r['blockNumber'], 16), int(r['logIndex'], 16)))
    return rows


def resting_book(market_id: int, side: int):
    """The orders a chain walk finds, as (price, [(order_id, size)]) levels.

    These rest from before the recorded range and no event touches them, which
    is what a seed is for: depth that exists but was never seen placed. A
    seeded run should therefore be the event-only run plus these.
    """
    base_price = 50_000_000 * market_id
    if side == BUY:
        return [(base_price - 10_000 * (n + 1), [(resting_bid_id(market_id, n), 700)])
                for n in range(2)]
    return [(base_price + 10_000 * (n + 1), [(resting_ask_id(market_id, n), 600)])
            for n in range(2)]


def encode_top_n(levels) -> str:
    """ABI-encode `(uint256[] prices, uint256[] amounts, Order[][] details)`.

    Returned behind a leading offset, as a dynamic tuple is.
    """
    prices = [price for price, _ in levels]
    amounts = [sum(size for _, size in orders) for _, orders in levels]

    def uint_array(values):
        return [len(values), *values]

    # Each level is [len, (orderId, portfolio, size) * len], reached by an
    # offset relative to the first word after the details length.
    level_blocks, offsets, cursor = [], [], len(levels)
    for _, orders in levels:
        offsets.append(cursor * 32)
        block = [len(orders)]
        for order_id, size in orders:
            block += [order_id, int(MAKER, 16), size]
        level_blocks.append(block)
        cursor += len(block)
    details = [len(levels), *offsets, *[w for block in level_blocks for w in block]]

    prices_words, amounts_words = uint_array(prices), uint_array(amounts)
    # Three head words, then each dynamic part in order.
    head = [3 * 32,
            (3 + len(prices_words)) * 32,
            (3 + len(prices_words) + len(amounts_words)) * 32]
    tuple_words = head + prices_words + amounts_words + details
    return '0x' + word(32) + ''.join(word(w) for w in tuple_words)


def recorded() -> dict:
    """The whole chain as data, for the Rust archive test to replay.

    The test reads this rather than standing up a server, so both baselines
    come from one description of the chain.
    """
    return {
        'first_block': FIRST_BLOCK,
        'last_offset': LAST_OFFSET,
        'start_timestamp_s': START,
        'logs': logs(),
        'resting': {
            str(market_id): {
                'bids': [[price, orders] for price, orders in resting_book(market_id, BUY)],
                'asks': [[price, orders] for price, orders in resting_book(market_id, SELL)],
            }
            for market_id in ACTIVE_MARKETS
        },
    }


@contextmanager
def rpc_server():
    rows = logs()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            method, params = request['method'], request['params']
            if method == 'eth_blockNumber':
                result = hex(FIRST_BLOCK + LAST_OFFSET)
            elif method == 'eth_getBlockByNumber':
                tag = params[0]
                block = (FIRST_BLOCK + LAST_OFFSET if tag in ('finalized', 'latest')
                         else int(tag, 16))
                result = {'number': hex(block), 'hash': f'0x{block:064x}',
                          'timestamp': hex(START + block - FIRST_BLOCK)}
            elif method == 'eth_getLogs':
                f = params[0]
                wanted = f.get('topics') or []
                topic0s = wanted[0] if wanted else None
                result = [
                    r for r in rows
                    if int(f['fromBlock'], 16) <= int(r['blockNumber'], 16) <= int(f['toBlock'], 16)
                    and r['address'].lower() == f['address'].lower()
                    and (topic0s is None or r['topics'][0] in topic0s)
                ]
            elif method == 'eth_call':
                data = params[0]['data']
                selector, argument = data[:10], int(data[10:], 16)
                if selector == GET_ORDER_BOOK_BY_INST_ID:
                    result = '0x' + word(int(order_book(argument), 16))
                elif selector in (GET_TOP_N_BUY_ORDERS, GET_TOP_N_SELL_ORDERS):
                    side = BUY if selector == GET_TOP_N_BUY_ORDERS else SELL
                    book = params[0]['to'].lower()
                    market_id = next(
                        (m for m in ACTIVE_MARKETS if order_book(m) == book), None)
                    levels = resting_book(market_id, side) if market_id else []
                    result = encode_top_n(levels[:argument])
                else:
                    raise AssertionError(f'unexpected eth_call {selector}')
            else:
                raise AssertionError(method)
            payload = json.dumps({'jsonrpc': '2.0', 'id': request['id'],
                                  'result': result}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}'
    finally:
        server.shutdown()
        server.server_close()
