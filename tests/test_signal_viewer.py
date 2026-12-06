from __future__ import annotations

import contextlib
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from urllib.request import urlopen

from algo_trading.signal_sampling import build_signal_viewer
from algo_trading.signal_sampling.signal_viewer._html import _viewer_html
from algo_trading.signal_sampling.signal_viewer._server import (
    _IndexedTrace,
    copy_signal_viewer_trace_index,
    _trace_index_path,
    serve_signal_viewer_trace,
)
from algo_trading.signal_sampling.signal_viewer._simulation import (
    _simulation_response_paths,
    _annotate_viewer_trace,
    _enrich_viewer_trace_signal_tree_from_strategy,
)
from algo_trading.signal_sampling.signal_viewer_sim import (
    build_simulation_viewer_request,
    serve_simulation_viewer,
)
from algo_trading.signals import Constant, Expression, PriceForSize


class SignalViewerTests(unittest.TestCase):
    FIXTURES = Path(__file__).parent / "fixtures"

    def test_build_signal_viewer_writes_trace_and_serves_ui(self) -> None:
        with TemporaryDirectory() as root:
            fake_signal_sampling = Path(root) / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            signal = PriceForSize("KURU1.MONUSDC", target_qty=10000, metric="mean")
            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                server = build_signal_viewer(
                    "KURU1.MONUSDC",
                    [signal],
                    "2026-06-29 01:00:00Z",
                    "2026-06-29 01:01:00Z",
                    binary_path=[sys.executable, fake_signal_sampling],
                    book_depth=2,
                    open_browser=False,
                    block=False,
                )
            try:
                self.assertIsNotNone(server._trace_store)
                self.assertIsNotNone(server._trace_store._index)
                expected_title = (
                    "Signal viewer: KURU1.MONUSDC "
                    "PriceForSize(KURU1.MONUSDC, qty=10000, metric=mean)"
                )
                self.assertEqual(server.title, expected_title)
                spec = json.loads(server.trace_path.with_name("spec.json").read_text())
                price_signal = next(
                    item for item in spec["signals"] if item["type"] == "PriceForSize"
                )
                self.assertEqual(price_signal["target_qty"], 10000)
                self.assertNotIn("size", price_signal)
                self.assertEqual(spec["start_ts"], "2026-06-29T01:00:00Z")
                self.assertEqual(spec["end_ts"], "2026-06-29T01:01:00Z")

                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(trace["viewer_instrument"], "KURU1.MONUSDC")
                self.assertEqual(trace["viewer_instruments"], ["KURU1.MONUSDC"])
                self.assertEqual(trace["book_depth"], 2)
                self.assertEqual([frame["kind"] for frame in trace["frames"]], [
                    "market_update",
                    "end_of_packet",
                ])
                self.assertEqual(
                    trace["frames"][0]["books"][0]["instrument"],
                    "KURU1.MONUSDC",
                )
                self.assertEqual(
                    trace["frames"][1]["update"]["packet_exchanges"],
                    ["KURU"],
                )
                self.assertEqual(
                    trace["frames"][1]["update"]["packet_instruments"],
                    ["KURU1.MONUSDC"],
                )

                with urlopen(server.url, timeout=2) as response:
                    html = response.read().decode("utf-8")
                _assert_viewer_shell(self, html, expected_title)
                _assert_order_book_ladder_shell(self, html)
                self.assertIn("KURU1.MONUSDC", html)
                self.assertIn("PriceForSize(KURU1.MONUSDC, qty=10000, metric=mean)", html)
                self.assertIn("Previous MarketUpdate in packet", html)
                self.assertIn("Next MarketUpdate in packet", html)
                self.assertLess(
                    html.index('id="order-books"'),
                    html.index('class="everything-pane"'),
                )
                self.assertNotIn("signal-marker-label", html)

                with urlopen(f"{server.url}trace.json", timeout=2) as response:
                    served_trace = json.loads(response.read())
                self.assertEqual(served_trace["signals"][0]["id"], signal.id)
                self.assertEqual(
                    served_trace["top_level_signals"],
                    [{"id": signal.id, "label": signal.readable_str()}],
                )
                self.assertEqual(
                    signal.readable_str(),
                    "PriceForSize(KURU1.MONUSDC, qty=10000, metric=mean)",
                )
                self.assertEqual(
                    served_trace["signal_tree"],
                    [{"id": signal.id, "label": signal.readable_str(), "children": []}],
                )
                with urlopen(f"{server.url}trace-manifest.json", timeout=2) as response:
                    manifest = json.loads(response.read())
                self.assertTrue(manifest["lazy_frames"])
                self.assertEqual(manifest["frame_count"], 2)
                self.assertEqual(manifest["packet_count"], 1)
                self.assertEqual(
                    [frame["kind"] for frame in manifest["frames"]],
                    ["market_update", "end_of_packet"],
                )
                self.assertNotIn("signals", manifest["frames"][0])
                self.assertIn("signals", manifest["frames"][1])
                self.assertEqual(
                    manifest["frames"][1]["books"][0]["bids"],
                    [{"price": 1.0, "quantity": 10000.0}],
                )

                with urlopen(f"{server.url}packets/0.json", timeout=2) as response:
                    packet = json.loads(response.read())
                self.assertEqual(packet["packet"], 0)
                self.assertEqual(
                    [frame["kind"] for frame in packet["frames"]],
                    ["market_update", "end_of_packet"],
                )
                self.assertEqual(
                    packet["frames"][0]["books"][0]["instrument"],
                    "KURU1.MONUSDC",
                )
                self.assertEqual(
                    packet["frames"][0]["signals"][signal.id]["formatted"],
                    "1.050000",
                )
                self.assertIn(server.url, stdout.getvalue())
            finally:
                server.shutdown()

    def test_serve_signal_viewer_trace_serves_existing_trace(self) -> None:
        with TemporaryDirectory() as root:
            trace_path = Path(root) / "trace.json"
            trace_path.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "viewer_instrument": "KURU1.MONUSDC",
                        "viewer_instruments": ["KURU1.MONUSDC"],
                        "start_ns": 1782694800000000000,
                        "end_ns": 1782694860000000000,
                        "start": "2026-06-29T01:00:00Z",
                        "end": "2026-06-29T01:01:00Z",
                        "book_depth": 2,
                        "book_depths": {"KURU1.MONUSDC": 2},
                        "signals": [],
                        "frames": [
                            {
                                "index": 0,
                                "kind": "end_of_packet",
                                "packet_index": 0,
                                "packet_update_count": 0,
                                "timestamp_ns": 1782694800000000000,
                                "timestamp": "2026-06-29T01:00:00Z",
                                "books": [],
                                "signals": {},
                                "notifications": [],
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                server = serve_signal_viewer_trace(
                    trace_path,
                    title="Existing trace",
                    open_browser=False,
                    block=False,
                )
            try:
                self.assertEqual(server.trace_path, trace_path)
                self.assertIsNotNone(server._trace_store)
                self.assertIsNotNone(server._trace_store._index)
                index_path = _trace_index_path(trace_path)
                self.assertTrue(index_path.is_file())
                with urlopen(server.url, timeout=2) as response:
                    html = response.read().decode("utf-8")
                self.assertIn("<title>Existing trace</title>", html)
                with urlopen(f"{server.url}trace-manifest.json", timeout=2) as response:
                    manifest = json.loads(response.read())
                self.assertTrue(manifest["lazy_frames"])
                self.assertEqual(manifest["frame_count"], 1)
                self.assertIn(server.url, stdout.getvalue())
            finally:
                server.shutdown()

            cached_index = json.loads(index_path.read_text(encoding="utf-8"))
            cached_index["manifest"]["cached_marker"] = "from-index"
            index_path.write_text(json.dumps(cached_index), encoding="utf-8")

            server = serve_signal_viewer_trace(
                trace_path,
                title="Existing trace",
                open_browser=False,
                block=False,
            )
            try:
                with urlopen(f"{server.url}trace-manifest.json", timeout=2) as response:
                    manifest = json.loads(response.read())
                self.assertEqual(manifest["cached_marker"], "from-index")
            finally:
                server.shutdown()

    def test_copy_signal_viewer_trace_index_rebases_for_destination_trace(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            source_path = root_path / "source.trace.json"
            destination_path = root_path / "destination.trace.json"
            source_path.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "viewer_instrument": "KURU1.MONUSDC",
                        "viewer_instruments": ["KURU1.MONUSDC"],
                        "start_ns": 1782694800000000000,
                        "end_ns": 1782694860000000000,
                        "start": "2026-06-29T01:00:00Z",
                        "end": "2026-06-29T01:01:00Z",
                        "book_depth": 2,
                        "book_depths": {"KURU1.MONUSDC": 2},
                        "signals": [],
                        "frames": [
                            {
                                "index": 0,
                                "kind": "end_of_packet",
                                "packet_index": 0,
                                "packet_update_count": 0,
                                "timestamp_ns": 1782694800000000000,
                                "timestamp": "2026-06-29T01:00:00Z",
                                "books": [],
                                "signals": {},
                                "notifications": [],
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            indexed = _IndexedTrace.from_trace(source_path)
            indexed.close()
            shutil.copyfile(source_path, destination_path)

            self.assertTrue(
                copy_signal_viewer_trace_index(source_path, destination_path)
            )

            destination_index = _trace_index_path(destination_path)
            self.assertTrue(destination_index.is_file())
            payload = json.loads(destination_index.read_text(encoding="utf-8"))
            destination_stat = destination_path.stat()
            self.assertEqual(payload["trace"]["size"], destination_stat.st_size)
            self.assertEqual(payload["trace"]["mtime_ns"], destination_stat.st_mtime_ns)

    def test_annotate_viewer_trace_records_strategy_source(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            trace_path = root_path / "trace.json"
            strategy_path = root_path / "strategy.json"
            left = Constant(1)
            right = Constant(2)
            signal = Expression("s0 + s1", [left, right])
            signal_specs = [
                {"id": left.id, "type": "Constant", "value": 1},
                {"id": right.id, "type": "Constant", "value": 2},
                {
                    "id": signal.id,
                    "type": "Expression",
                    "expression": "s0 + s1",
                    "signals": [left.id, right.id],
                },
            ]
            strategy_path.write_text(
                json.dumps(
                    {
                        "actors": [{"valuation": signal.id}],
                        "signals": signal_specs,
                    }
                ),
                encoding="utf-8",
            )
            trace_path.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "viewer_instrument": "KURU1.MONUSDC",
                        "viewer_instruments": ["KURU1.MONUSDC"],
                        "start_ns": 1782694800000000000,
                        "end_ns": 1782694860000000000,
                        "start": "2026-06-29T01:00:00Z",
                        "end": "2026-06-29T01:01:00Z",
                        "book_depth": 2,
                        "book_depths": {"KURU1.MONUSDC": 2},
                        "signals": [
                            {"id": item.id, "label": item.readable_str()}
                            for item in signal.closure()
                        ],
                        "frames": [
                            {
                                "index": 0,
                                "kind": "end_of_packet",
                                "packet_index": 0,
                                "packet_update_count": 0,
                                "timestamp_ns": 1782694800000000000,
                                "timestamp": "2026-06-29T01:00:00Z",
                                "books": [],
                                "signals": {},
                                "notifications": [],
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            _annotate_viewer_trace(
                trace_path,
                [signal],
                signal_specs=signal_specs,
                strategy_source=strategy_path,
            )

            trace = json.loads(trace_path.read_text(encoding="utf-8"))
            self.assertEqual(trace["strategy_source"], str(strategy_path))
            self.assertEqual(trace["signal_tree_strategy_source"], str(strategy_path))
            self.assertEqual(
                [(child["role"], child["id"]) for child in trace["signal_tree"][0]["children"]],
                [("s0", left.id), ("s1", right.id)],
            )
            self.assertFalse(_enrich_viewer_trace_signal_tree_from_strategy(trace_path))

    def test_serve_signal_viewer_trace_enriches_signal_tree_from_strategy_json(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            actions_csv = root_path / "actions.csv"
            actions_csv.write_text("timestamp,action_type,instrument\n", encoding="utf-8")
            strategy_path = root_path / "strategy.json"
            strategy_path.write_text(
                json.dumps(
                    {
                        "actors": [
                            {"valuation": "LinearCombination:aaaaaaaaaaaaaaaa"}
                        ],
                        "signals": [
                            {
                                "id": "Constant:bbbbbbbbbbbbbbbb",
                                "type": "Constant",
                                "value": 1,
                            },
                            {
                                "id": "Constant:cccccccccccccccc",
                                "type": "Constant",
                                "value": 2,
                            },
                            {
                                "id": "LinearCombination:aaaaaaaaaaaaaaaa",
                                "type": "LinearCombination",
                                "signals": [
                                    "Constant:bbbbbbbbbbbbbbbb",
                                    "Constant:cccccccccccccccc",
                                ],
                                "weights": [0.25, 0.75],
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            trace_path = root_path / "trace.json"
            trace_path.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "viewer_instrument": "KURU1.MONUSDC",
                        "viewer_instruments": ["KURU1.MONUSDC"],
                        "start_ns": 1782694800000000000,
                        "end_ns": 1782694860000000000,
                        "start": "2026-06-29T01:00:00Z",
                        "end": "2026-06-29T01:01:00Z",
                        "book_depth": 2,
                        "book_depths": {"KURU1.MONUSDC": 2},
                        "signals": [
                            {
                                "id": "LinearCombination:aaaaaaaaaaaaaaaa",
                                "label": "LinearCombination",
                            },
                            {
                                "id": "Constant:bbbbbbbbbbbbbbbb",
                                "label": "Constant(1)",
                            },
                            {
                                "id": "Constant:cccccccccccccccc",
                                "label": "Constant(2)",
                            },
                        ],
                        "top_level_signals": [
                            {
                                "id": "LinearCombination:aaaaaaaaaaaaaaaa",
                                "label": "LinearCombination",
                            }
                        ],
                        "signal_tree": [
                            {
                                "id": "LinearCombination:aaaaaaaaaaaaaaaa",
                                "label": "LinearCombination",
                                "children": [],
                            }
                        ],
                        "simulation_actions_source": str(actions_csv),
                        "frames": [
                            {
                                "index": 0,
                                "kind": "end_of_packet",
                                "packet_index": 0,
                                "packet_update_count": 0,
                                "timestamp_ns": 1782694800000000000,
                                "timestamp": "2026-06-29T01:00:00Z",
                                "books": [],
                                "signals": {},
                                "notifications": [],
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            server = serve_signal_viewer_trace(
                trace_path,
                title="Existing trace",
                open_browser=False,
                block=False,
            )
            try:
                with urlopen(f"{server.url}trace-manifest.json", timeout=2) as response:
                    manifest = json.loads(response.read())
                tree = manifest["signal_tree"][0]
                self.assertEqual(tree["id"], "LinearCombination:aaaaaaaaaaaaaaaa")
                self.assertEqual(
                    [(child["role"], child["id"]) for child in tree["children"]],
                    [
                        ("s0", "Constant:bbbbbbbbbbbbbbbb"),
                        ("s1", "Constant:cccccccccccccccc"),
                    ],
                )
                self.assertEqual(
                    manifest["signal_tree_strategy_source"],
                    str(strategy_path),
                )
            finally:
                server.shutdown()

            saved_trace = json.loads(trace_path.read_text(encoding="utf-8"))
            self.assertEqual(saved_trace["signal_tree"][0]["children"][0]["role"], "s0")

    def test_order_book_ladder_marks_two_sided_levels_without_hiding_price(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            const book = {
              instrument: "BYBIT.MONUSDT",
              bids: [
                { price: 0.0202, quantity: 12780.0 },
                { price: 0.02018, quantity: 41867.0 },
              ],
              asks: [
                { price: 0.0202, quantity: 309420.4 },
                { price: 0.02022, quantity: 310555.3 },
              ],
              best_bid: { price: 0.0202, quantity: 12780.0 },
              best_ask: { price: 0.0202, quantity: 309420.4 },
            };
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            const rows = renderDenseBook(book, meta, null, null);
            this.__result = {
              rows,
              twoSided: rows.find(row => row.includes("book-both-sided")),
            };
            """
        )

        two_sided = result["twoSided"]
        self.assertIsInstance(two_sided, str)
        self.assertIn('class="book-bid-start book-both-sided"', two_sided)
        self.assertIn('class="book-both-price">0.02020</td>', two_sided)
        self.assertIn(
            'title="Bid and ask both have quantity at 0.02020; '
            'bid 12780; ask 309420.4"',
            two_sided,
        )
        self.assertIn('class="ask book-both-quantity quantity"', two_sided)
        self.assertNotIn("B/A", two_sided)

    def test_order_book_ladder_ignores_zero_quantity_for_two_sided_levels(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            const book = {
              instrument: "KURU1.MONUSDC",
              bids: [
                { price: 0.018766, quantity: 26630.0 },
              ],
              asks: [
                { price: 0.018766, quantity: 0 },
                { price: 0.018772, quantity: 26642.0 },
              ],
              best_bid: { price: 0.018766, quantity: 26630.0 },
              best_ask: { price: 0.018772, quantity: 26642.0 },
            };
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            const rows = renderDenseBook(book, meta, null, null);
            this.__result = {
              row: rows.find(row => row.includes("0.018766")),
            };
            """
        )

        row = result["row"]
        self.assertIsInstance(row, str)
        self.assertIn('class="bid">0.018766</td>', row)
        self.assertIn('class="bid quantity"', row)
        self.assertNotIn("book-both-sided", row)
        self.assertNotIn("book-both-price", row)

    def test_compact_order_book_keeps_fill_on_existing_market_bid(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            trace = { book_depth: 2, book_depths: {} };
            orderBookCell = (priceKey, orderCellsByPrice) => {
              const entries = orderCellsByPrice?.get(priceKey) || [];
              return '<td class="orders-cell">'
                + entries.map(() => '<span class="order-fill-box">F 1000</span>').join("")
                + '</td>';
            };
            const book = {
              instrument: "KURU1.MONUSDC",
              bids: [
                { price: 0.018766, quantity: 26630.0 },
                { price: 0.018763, quantity: 26642.0 },
              ],
              asks: [
                { price: 0.018772, quantity: 26642.0 },
                { price: 0.018776, quantity: 26630.0 },
              ],
              best_bid: { price: 0.018766, quantity: 26630.0 },
              best_ask: { price: 0.018772, quantity: 26642.0 },
            };
            const orderCellsByPrice = new Map([
              [priceInt(0.018766), [{ side: "sell", fillQuantity: 1000 }]],
            ]);
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            const rows = renderCompactBook(book, meta, orderCellsByPrice);
            const matchingRows = rows.filter(row => row.includes("0.018766"));
            this.__result = {
              matchingRows,
              fillCount: rows.join("").split("order-fill-box").length - 1,
            };
            """
        )

        self.assertEqual(len(result["matchingRows"]), 1)
        self.assertIn('class="book-bid-start"', result["matchingRows"][0])
        self.assertIn('class="bid">0.018766</td>', result["matchingRows"][0])
        self.assertEqual(result["fillCount"], 1)

    def test_compact_order_only_levels_are_colored_by_price_not_order_side(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            trace = { book_depth: 1, book_depths: {} };
            orderBookCell = (priceKey, orderCellsByPrice) => {
              const entries = orderCellsByPrice?.get(priceKey) || [];
              return '<td class="orders-cell">' + entries.map(entry => entry.side).join(",") + '</td>';
            };
            const book = {
              instrument: "KURU1.MONUSDC",
              bids: [
                { price: 0.018765, quantity: 26640.0 },
              ],
              asks: [
                { price: 0.018772, quantity: 26630.0 },
              ],
              best_bid: { price: 0.018765, quantity: 26640.0 },
              best_ask: { price: 0.018772, quantity: 26630.0 },
            };
            const orderCellsByPrice = new Map([
              [priceInt(0.018761), [{ side: "sell" }]],
              [priceInt(0.018775), [{ side: "buy" }]],
              [priceInt(0.018768), [{ side: "sell" }]],
            ]);
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            const rows = renderCompactBook(book, meta, orderCellsByPrice);
            const rowFor = price => rows.find(row => row.includes(price));
            this.__result = {
              belowBid: rowFor("0.018761"),
              aboveAsk: rowFor("0.018775"),
              insideSpread: rowFor("0.018768"),
            };
            """
        )

        self.assertIn('class="bid">0.018761</td>', result["belowBid"])
        self.assertIn("sell", result["belowBid"])
        self.assertIn('class="ask">0.018775</td>', result["aboveAsk"])
        self.assertIn("buy", result["aboveAsk"])
        self.assertIn('class="">0.018768</td>', result["insideSpread"])
        self.assertNotIn('class="bid">0.018768</td>', result["insideSpread"])
        self.assertNotIn('class="ask">0.018768</td>', result["insideSpread"])

    def test_order_book_ladder_aligns_quantities_to_decimal_point(self) -> None:
        result = _run_order_book_js(
            """
            function frameBooks(frame) { return frame.books || []; }
            const book = {
              instrument: "BYBIT.MONUSDT",
              bids: [
                { price: 1.0, quantity: 26666 },
                { price: 0.9, quantity: 1276.216036 },
              ],
              asks: [],
              best_bid: { price: 1.0, quantity: 26666 },
              best_ask: null,
            };
            bookDisplayMeta = inferBookDisplayMeta([{ books: [book] }]);
            const meta = bookMeta(book);
            this.__result = {
              style: bookPanelStyle(meta),
              whole: quantityCell(26666, "bid", meta),
              decimal: quantityCell(1276.216036, "bid", meta),
            };
            """
        )

        self.assertIn("--book-qty-int-width:5ch", result["style"])
        self.assertIn("--book-qty-dot-width:1ch", result["style"])
        self.assertIn("--book-qty-frac-width:6ch", result["style"])
        self.assertIn('<span class="quantity-int">26666</span>', result["whole"])
        self.assertIn('<span class="quantity-dot empty">.</span>', result["whole"])
        self.assertIn('<span class="quantity-int">1276</span>', result["decimal"])
        self.assertIn('<span class="quantity-frac">216036</span>', result["decimal"])

    def test_simulation_event_metadata_shows_order_details_without_actor_id(self) -> None:
        result = _run_viewer_js(
            """
            trace = {
              simulation_actions: [
                {
                  timestamp_ns: 10,
                  record_index: 0,
                  action_type: "submit",
                  actor_id: "Quoter:abc",
                  internal_order_id: "42",
                  instrument: "KURU1.MONUSDC",
                  price: 1.23,
                  fair_value: 1.25,
                },
              ],
              simulation_fills: [],
            };
            this.__result = {
              action: actionMetaText(trace.simulation_actions[0]),
              fill: fillMetaText({
                timestamp_ns: 11,
                internal_order_id: "42",
                instrument: "KURU1.MONUSDC",
                price: 1.24,
                fill_edge_bps: 3.4,
              }),
            };
            """
        )

        self.assertEqual(result["action"], "42 | fv 1.25")
        self.assertNotIn("Quoter:abc", result["action"])
        self.assertEqual(result["fill"], "42 | order @ 1.23 | edge 3.4 bps")

    def test_simulation_response_events_and_pending_order_states(self) -> None:
        result = _run_viewer_js(
            """
            trace = {
              simulation_actions: [
                {
                  timestamp_ns: 100,
                  packet_index: 0,
                  action_type: "submit",
                  internal_order_id: "1",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                  time_in_force: "gtc",
                },
                {
                  timestamp_ns: 120,
                  packet_index: 2,
                  action_type: "cancel",
                  internal_order_id: "1",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                },
                {
                  timestamp_ns: 101,
                  packet_index: 0,
                  action_type: "submit",
                  internal_order_id: "3",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.24,
                  quantity: 5,
                  time_in_force: "gtc",
                },
                {
                  timestamp_ns: 130,
                  packet_index: 2,
                  action_type: "submit",
                  internal_order_id: "2",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.25,
                  quantity: 7,
                  time_in_force: "gtc",
                },
                {
                  timestamp_ns: 135,
                  packet_index: 2,
                  action_type: "cancel",
                  internal_order_id: "2",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.25,
                  quantity: 7,
                },
              ],
              simulation_responses: [
                {
                  timestamp_ns: 115,
                  packet_index: 1,
                  response_type: "accepted",
                  internal_order_id: "1",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                  remaining_quantity: 10,
                },
                {
                  timestamp_ns: 116,
                  packet_index: 1,
                  response_type: "accepted",
                  internal_order_id: "3",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.24,
                  quantity: 5,
                  remaining_quantity: 5,
                },
                {
                  timestamp_ns: 140,
                  packet_index: 3,
                  response_type: "cancel_accepted",
                  internal_order_id: "1",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                  remaining_quantity: 0,
                },
              ],
              simulation_fills: [
                {
                  timestamp_ns: 117,
                  packet_index: 1,
                  internal_order_id: "3",
                  instrument: "KURU1.MONUSDC",
                  side: "sell",
                  price: 1.24,
                  quantity: 5,
                  remaining_quantity: 0,
                },
              ],
            };
            const pendingSubmitFrame = { timestamp_ns: 110, packet_index: 0 };
            const pendingLaterPacketFrame = { timestamp_ns: 112, packet_index: 1 };
            const ackedFrame = { timestamp_ns: 118, packet_index: 1 };
            const pendingCancelFrame = { timestamp_ns: 136, packet_index: 2 };
            const pendingSubmit = orderCellEntryFromOrder(
              simulationOrderState(pendingSubmitFrame).activeOrders[0],
              pendingSubmitFrame
            );
            const pendingLaterPacket = orderCellEntryFromOrder(
              simulationOrderState(pendingLaterPacketFrame).activeOrders[0],
              pendingLaterPacketFrame
            );
            const ackedThisPacket = orderCellEntryFromOrder(
              simulationOrderState(ackedFrame).activeOrders[0],
              ackedFrame
            );
            const pendingCancelOrders = simulationOrderState(pendingCancelFrame).activeOrders;
            const pendingCancelAcked = orderCellEntryFromOrder(
              pendingCancelOrders.find(order => order.internal_order_id === "1"),
              pendingCancelFrame
            );
            const pendingCancelUnacked = orderCellEntryFromOrder(
              pendingCancelOrders.find(order => order.internal_order_id === "2"),
              pendingCancelFrame
            );
            const fillEntries = Array.from(
              bookOrderCellsByPrice({ timestamp_ns: 118, packet_index: 1 }, "KURU1.MONUSDC").values()
            ).flat();
            const fillHtml = fillEntries.map(renderBookOrderEntry).join("");
            const afterCancelAckIds = simulationOrderState({ timestamp_ns: 145, packet_index: 3 })
              .activeOrders.map(order => order.internal_order_id);
            this.__result = {
              ackRow: renderResponseRow(trace.simulation_responses[0]),
              cancelAckRow: renderResponseRow(
                trace.simulation_responses.find(response => response.response_type === "cancel_accepted")
              ),
              pendingSubmit,
              pendingSubmitHtml: renderBookOrderEntry(pendingSubmit),
              pendingLaterPacket,
              pendingLaterPacketHtml: renderBookOrderEntry(pendingLaterPacket),
              ackedThisPacket,
              ackedThisPacketHtml: renderBookOrderEntry(ackedThisPacket),
              pendingCancelAcked,
              pendingCancelAckedHtml: renderBookOrderEntry(pendingCancelAcked),
              pendingCancelUnacked,
              pendingCancelUnackedHtml: renderBookOrderEntry(pendingCancelUnacked),
              fillHtml,
              afterCancelAckIds,
            };
            """
        )

        self.assertIn(">Ack<", result["ackRow"])
        self.assertIn(">Cancel Ack<", result["cancelAckRow"])
        self.assertFalse(result["pendingSubmit"]["acknowledged"])
        self.assertFalse(result["pendingSubmit"]["pendingCancel"])
        self.assertTrue(result["pendingSubmit"]["submittedThisPacket"])
        self.assertIn("pending-submit", result["pendingSubmitHtml"])
        self.assertIn('class="order-id-box">#1</span>', result["pendingSubmitHtml"])
        self.assertIn(
            '<span class="order-submit-box">S</span><span class="order-size-box">10</span>',
            result["pendingSubmitHtml"],
        )
        self.assertIn(
            '<span class="order-size-box">10</span><span class="order-id-box">#1</span>',
            result["pendingSubmitHtml"],
        )
        self.assertNotIn("order-cancel-box", result["pendingSubmitHtml"])
        self.assertFalse(result["pendingLaterPacket"]["acknowledged"])
        self.assertFalse(result["pendingLaterPacket"]["submittedThisPacket"])
        self.assertIn("pending-submit", result["pendingLaterPacketHtml"])
        self.assertNotIn("order-submit-box", result["pendingLaterPacketHtml"])
        self.assertTrue(result["ackedThisPacket"]["acknowledged"])
        self.assertFalse(result["ackedThisPacket"]["pendingCancel"])
        self.assertFalse(result["ackedThisPacket"]["submittedThisPacket"])
        self.assertNotIn("pending-submit", result["ackedThisPacketHtml"])
        self.assertNotIn("order-submit-box", result["ackedThisPacketHtml"])
        self.assertIn('class="order-id-box">#1</span>', result["ackedThisPacketHtml"])
        self.assertTrue(result["pendingCancelAcked"]["acknowledged"])
        self.assertTrue(result["pendingCancelAcked"]["pendingCancel"])
        self.assertIn("pending-cancel", result["pendingCancelAckedHtml"])
        self.assertIn('class="order-id-box">#1</span>', result["pendingCancelAckedHtml"])
        self.assertIn('class="order-cancel-box">C</span>', result["pendingCancelAckedHtml"])
        self.assertFalse(result["pendingCancelUnacked"]["acknowledged"])
        self.assertTrue(result["pendingCancelUnacked"]["pendingCancel"])
        self.assertIn("pending-submit", result["pendingCancelUnackedHtml"])
        self.assertIn("pending-cancel", result["pendingCancelUnackedHtml"])
        self.assertIn('class="order-id-box">#2</span>', result["pendingCancelUnackedHtml"])
        self.assertIn('class="order-cancel-box">C</span>', result["pendingCancelUnackedHtml"])
        self.assertIn('class="order-submit-box">S</span>', result["pendingCancelUnackedHtml"])
        self.assertIn("order-fill-box", result["fillHtml"])
        self.assertIn('class="order-id-box">#3</span>', result["fillHtml"])
        self.assertIn(
            '<span class="order-fill-box">F 5</span><span class="order-id-box">#3</span>',
            result["fillHtml"],
        )
        self.assertIn("F 5", result["fillHtml"])
        self.assertNotIn("1", result["afterCancelAckIds"])

    def test_filled_only_ladder_order_entry_renders_single_fill_chip(self) -> None:
        result = _run_viewer_js(
            """
            const filledOnly = {
              acknowledged: true,
              internal_order_id: "2",
              fillQuantity: 1000,
              pendingCancel: false,
              price: 0.018766,
              remainingQuantity: 0,
              side: "sell",
              status: "filled",
            };
            this.__result = {
              html: renderBookOrderEntry(filledOnly),
            };
            """
        )

        self.assertIn("order-fill-box", result["html"])
        self.assertIn('class="order-id-box">#2</span>', result["html"])
        self.assertIn(
            '<span class="order-fill-box">F 1000</span><span class="order-id-box">#2</span>',
            result["html"],
        )
        self.assertIn("F 1000", result["html"])
        self.assertNotIn("order-size-box", result["html"])

    def test_simulation_order_state_uses_frame_order_not_raw_packet_ids(self) -> None:
        result = _run_viewer_js(
            """
            trace = {
              simulation_actions: [
                {
                  timestamp_ns: 2_000,
                  frame_index: 20,
                  packet_index: 10,
                  action_type: "submit",
                  internal_order_id: "future-low-packet",
                  instrument: "KURU1.MONUSDC",
                  side: "buy",
                  price: 1.23,
                  quantity: 10,
                  time_in_force: "gtc",
                },
              ],
              simulation_responses: [],
              simulation_fills: [],
            };
            this.__result = {
              early: simulationOrderState({ index: 5, timestamp_ns: 1_000, packet_index: 100 })
                .activeOrders.map(order => order.internal_order_id),
              late: simulationOrderState({ index: 25, timestamp_ns: 2_500, packet_index: 110 })
                .activeOrders.map(order => order.internal_order_id),
            };
            """
        )

        self.assertEqual(result["early"], [])
        self.assertEqual(result["late"], ["future-low-packet"])

    def test_simulation_positions_prefer_instrument_positions(self) -> None:
        result = _run_viewer_js(
            """
            trace = {
              simulation_actions: [
                {
                  timestamp_ns: 100,
                  frame_index: 10,
                  record_index: 0,
                  action_type: "cancel",
                  instrument: "KURU1.MONUSDC",
                  position_instr: -1000,
                },
              ],
              simulation_responses: [],
              simulation_fills: [
                {
                  timestamp_ns: 200,
                  frame_index: 20,
                  record_index: 0,
                  instrument: "KURU1.MONUSDC",
                  position_instr_after_fill: -2000,
                },
                {
                  timestamp_ns: 201,
                  frame_index: 20,
                  record_index: 1,
                  instrument: "PERPL.MONAUSDP",
                  position_instr_after_fill: 12000,
                },
              ],
            };
            const beforeFill = simulationPositionsThroughFrame({ index: 15, timestamp_ns: 150 });
            const afterFill = simulationPositionsThroughFrame({ index: 25, timestamp_ns: 250 });
            this.__result = {
              beforeKuru: beforeFill.get("KURU1.MONUSDC"),
              afterKuru: afterFill.get("KURU1.MONUSDC"),
              afterPerpl: afterFill.get("PERPL.MONAUSDP"),
            };
            """
        )

        self.assertEqual(result["beforeKuru"], -1000)
        self.assertEqual(result["afterKuru"], -2000)
        self.assertEqual(result["afterPerpl"], 12000)

    def test_signal_tree_starts_collapsed_and_state_survives_packet_rerender(self) -> None:
        result = _run_viewer_js(
            """
            const tree = {
              id: "parent",
              label: "ParentSignal",
              children: [
                { id: "child", label: "ChildSignal", role: "s0", children: [] },
              ],
            };
            trace = { signal_tree: [tree], signals: [] };
            const byId = new Map([
              ["parent", { id: "parent", label: "ParentSignal" }],
              ["child", { id: "child", label: "ChildSignal" }],
            ]);
            const firstFrame = {
              signals: {
                parent: { is_valid: true, formatted: "10" },
                child: { is_valid: true, formatted: "1" },
              },
              notifications: [],
            };
            const nextFrame = {
              signals: {
                parent: { is_valid: true, formatted: "11" },
                child: { is_valid: true, formatted: "2" },
              },
              notifications: [],
            };

            initializeExpandedSignalIds();
            const initial = renderSignalNode(tree, firstFrame, new Set(), byId, 0, 0);
            expandedSignalIds.add("parent");
            const expanded = renderSignalNode(tree, firstFrame, new Set(), byId, 0, 0);
            const expandedAfterPacket = renderSignalNode(tree, nextFrame, new Set(), byId, 0, 0);
            expandedSignalIds.delete("parent");
            const collapsedAgain = renderSignalNode(tree, nextFrame, new Set(), byId, 0, 0);

            this.__result = {
              initial,
              expanded,
              expandedAfterPacket,
              collapsedAgain,
            };
            """
        )

        self.assertIn('class="signal-toggle"', result["initial"])
        self.assertIn('data-signal-id="parent"', result["initial"])
        self.assertIn('aria-expanded="false"', result["initial"])
        self.assertIn(">+<", result["initial"])
        self.assertIn("ParentSignal", result["initial"])
        self.assertNotIn("ChildSignal", result["initial"])
        self.assertIn('class="signal-toggle"', result["expanded"])
        self.assertIn('data-signal-id="parent"', result["expanded"])
        self.assertIn('aria-expanded="true"', result["expanded"])
        self.assertIn(">-<", result["expanded"])
        self.assertIn("ChildSignal", result["expanded"])
        self.assertIn('aria-expanded="true"', result["expandedAfterPacket"])
        self.assertIn('<div class="value">11</div>', result["expandedAfterPacket"])
        self.assertIn("ChildSignal", result["expandedAfterPacket"])
        self.assertIn('aria-expanded="false"', result["collapsedAgain"])
        self.assertNotIn("ChildSignal", result["collapsedAgain"])

    def test_lazy_packet_loading_preserves_existing_ladder_dom(self) -> None:
        result = _run_viewer_js(
            """
            const elements = new Map([
              ["range", { textContent: "" }],
              ["position", { innerHTML: "" }],
              ["frame-title", { textContent: "" }],
              ["frame-kind", { textContent: "" }],
              ["order-books", { innerHTML: "<section class=\\"order-book-panel\\">existing ladder</section>" }],
            ]);
            document = {
              getElementById: id => elements.get(id),
            };
            trace = {
              start: "start",
              end: "end",
              viewer_instruments: ["KURU1.MONUSDC"],
              frames: [
                {
                  index: 0,
                  kind: "end_of_packet",
                  packet_index: 0,
                  packet_update_count: 0,
                  timestamp_ns: 1,
                  timestamp: "t0",
                },
                {
                  index: 1,
                  kind: "end_of_packet",
                  packet_index: 1,
                  packet_update_count: 0,
                  timestamp_ns: 2,
                  timestamp: "t1",
                },
              ],
            };
            buildPacketOrdinals();
            renderLoadingFrame(trace.frames[1]);
            this.__result = {
              orderBooks: elements.get("order-books").innerHTML,
              position: elements.get("position").innerHTML,
              frameKind: elements.get("frame-kind").textContent,
            };
            """
        )

        self.assertEqual(
            result["orderBooks"],
            '<section class="order-book-panel">existing ladder</section>',
        )
        self.assertIn("loading packet data", result["position"])
        self.assertEqual(result["frameKind"], "loading")

    def test_order_books_split_traded_and_reference_groups(self) -> None:
        result = _run_viewer_js(
            """
            trace = {
              book_depth: 8,
              book_depths: {
                "KURU1.MONUSDC": 20,
                "BINANCE.MONUSDTP": 8,
                "BYBIT.MONUSDT": 8,
                "COINBASE.MONUSD": 8,
              },
              traded_instruments: ["KURU1.MONUSDC"],
              simulation_actions: [],
              simulation_responses: [],
              simulation_fills: [],
              viewer_instruments: ["KURU1.MONUSDC", "BINANCE.MONUSDTP", "BYBIT.MONUSDT", "COINBASE.MONUSD"],
            };
            const books = [
              { instrument: "BINANCE.MONUSDTP", bids: [], asks: [] },
              { instrument: "BYBIT.MONUSDT", bids: [], asks: [] },
              { instrument: "COINBASE.MONUSD", bids: [], asks: [] },
              { instrument: "KURU1.MONUSDC", bids: [], asks: [] },
            ];
            const groups = groupedBooks(books);
            this.__result = {
              traded: groups.traded.map(book => book.instrument),
              reference: groups.reference.map(book => book.instrument),
              tradedRows: bookVisibleRows(books[3]),
              referenceRows: bookVisibleRows(books[0]),
              tradedHtml: orderBookGroupHtml(
                "traded",
                groups.traded.map((book, index) => ({ ...book, index })),
                new Set(),
                new Map()
              ),
              referenceHtml: orderBookGroupHtml(
                "reference",
                groups.reference.map((book, index) => ({ ...book, index })),
                new Set(),
                new Map()
              ),
            };
            """
        )

        self.assertEqual(result["traded"], ["KURU1.MONUSDC"])
        self.assertEqual(
            result["reference"],
            ["BINANCE.MONUSDTP", "BYBIT.MONUSDT", "COINBASE.MONUSD"],
        )
        self.assertEqual(result["tradedRows"], 25)
        self.assertEqual(result["referenceRows"], 16)
        self.assertIn('data-book-group="traded"', result["tradedHtml"])
        self.assertIn('data-book-group="reference"', result["referenceHtml"])
        self.assertIn("--book-visible-levels:25", result["tradedHtml"])
        self.assertIn("--book-visible-levels:16", result["referenceHtml"])
        self.assertIn("--book-viewport-height:628px", result["tradedHtml"])
        self.assertIn("--book-viewport-height:412px", result["referenceHtml"])
        self.assertIn("--reference-book-row-count:2", result["referenceHtml"])
        self.assertNotIn("--reference-book-column-width", result["referenceHtml"])
        self.assertNotIn("book-group-title", result["tradedHtml"])
        self.assertNotIn(">Traded<", result["tradedHtml"])
        self.assertNotIn(">Reference<", result["referenceHtml"])

    def test_simulation_responses_and_fills_come_from_their_own_files(self) -> None:
        """A simulation writes fills to fills.csv and every other response to
        responses.csv; one from before it did has both in responses.csv."""
        with TemporaryDirectory() as root:
            root_path = Path(root)
            actions = root_path / "actions.csv"
            responses = root_path / "responses.csv"
            fills = root_path / "fills.csv"
            for path in (actions, responses):
                path.write_text("timestamp\n", encoding="utf-8")
            paths = _simulation_response_paths
            # Nothing named: both are found beside the actions.
            self.assertEqual(paths(None, None, actions), (responses, responses))
            fills.write_text("timestamp\n", encoding="utf-8")
            self.assertEqual(paths(None, None, actions), (responses, fills))
            # Named files are the only ones read: a responses.csv beside the
            # actions that the run did not name may be stale.
            self.assertEqual(paths(None, fills, actions), (fills, fills))
            self.assertEqual(paths(None, fills, None), (fills, fills))
            self.assertEqual(paths(responses, fills, actions), (responses, fills))
            # A named responses file is read without actions.
            self.assertEqual(paths(responses, fills, None), (responses, fills))
            self.assertEqual(paths(responses, None, actions), (responses, None))
            # An older run's responses.csv, named as both.
            self.assertEqual(paths(responses, responses, None), (responses, responses))
            responses.unlink()
            self.assertEqual(paths(None, None, actions), (None, fills))
            self.assertEqual(paths(None, None, None), (None, None))

    def test_build_signal_viewer_loads_simulation_actions_from_fixture(self) -> None:
        with TemporaryDirectory() as root:
            fake_signal_sampling = Path(root) / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            actions_csv = (
                self.FIXTURES
                / "simulations/kuru2_coinbase_2026-12-04_150000_151459/actions.csv"
            )
            signal = PriceForSize("KURU2.MONUSDC", target_qty=10000, metric="mean")
            server = build_signal_viewer(
                "KURU2.MONUSDC",
                [signal],
                "2026-12-04 15:00:00Z",
                "2026-12-04 15:01:00Z",
                binary_path=[sys.executable, fake_signal_sampling],
                book_depth=2,
                actions_csv=actions_csv,
                open_browser=False,
                block=False,
            )
            try:
                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(trace["simulation_actions_source"], str(actions_csv))
                self.assertEqual(
                    trace["simulation_responses_source"],
                    str(actions_csv.with_name("responses.csv")),
                )
                self.assertEqual(
                    trace["simulation_fills_source"],
                    str(actions_csv.with_name("fills.csv")),
                )
                actions = trace["simulation_actions"]
                responses = trace["simulation_responses"]
                fills = trace["simulation_fills"]
                self.assertEqual(len(actions), 5108)
                self.assertEqual(len(responses), 5100)
                self.assertEqual(len(fills), 62)

                first = actions[0]
                self.assertEqual(first["timestamp_ns"], 1796396400026230876)
                self.assertEqual(first["timestamp"], "2026-12-04T15:00:00.026230876Z")
                self.assertEqual(first["strategy_id"], "Strategy:default")
                self.assertEqual(first["actor_type"], "Quoter")
                self.assertEqual(first["action_type"], "submit")
                self.assertEqual(first["instrument"], "KURU2.MONUSDC")
                self.assertEqual(first["side"], "buy")
                self.assertAlmostEqual(first["price"], 0.008091)
                self.assertEqual(first["quantity"], 2000.0)
                self.assertTrue(first["fair_value_is_valid"])
                self.assertAlmostEqual(first["fair_value"], 0.0080915)
                self.assertEqual(first["frame_index"], 1)
                self.assertEqual(first["packet_index"], 0)

                cancel = next(
                    action for action in actions if action["action_type"] == "cancel"
                )
                self.assertEqual(cancel["side"], "buy")
                self.assertAlmostEqual(cancel["price"], 0.008091)
                self.assertEqual(cancel["quantity"], 2000.0)
                self.assertEqual(cancel["frame_index"], 1)
                self.assertEqual(cancel["packet_index"], 0)

                first_response = responses[0]
                self.assertEqual(first_response["timestamp_ns"], 1796396400426230876)
                self.assertEqual(first_response["response_type"], "accepted")
                self.assertEqual(first_response["internal_order_id"], "1")
                self.assertEqual(first_response["side"], "buy")
                self.assertAlmostEqual(first_response["price"], 0.008091)
                self.assertEqual(first_response["quantity"], 2000.0)
                self.assertEqual(first_response["remaining_quantity"], 2000.0)
                self.assertEqual(first_response["frame_index"], 1)
                self.assertEqual(first_response["packet_index"], 0)

                cancel_ack = next(
                    response
                    for response in responses
                    if response["response_type"] == "cancel_accepted"
                )
                self.assertEqual(cancel_ack["internal_order_id"], "1")
                self.assertAlmostEqual(cancel_ack["price"], 0.008091)
                self.assertEqual(cancel_ack["quantity"], 2000.0)

                first_fill = fills[0]
                self.assertEqual(first_fill["timestamp_ns"], 1796396404676225342)
                self.assertEqual(first_fill["fill_id"], "sim-fill-1")
                self.assertEqual(first_fill["internal_order_id"], "18")
                self.assertEqual(first_fill["side"], "sell")
                self.assertAlmostEqual(first_fill["price"], 0.008084)
                self.assertEqual(first_fill["quantity"], 2000.0)
                self.assertEqual(first_fill["remaining_quantity"], 0.0)
                self.assertEqual(first_fill["frame_index"], 1)
                self.assertEqual(first_fill["packet_index"], 0)

                with urlopen(server.url, timeout=2) as response:
                    html = response.read().decode("utf-8")
                _assert_viewer_shell(
                    self,
                    html,
                    "Signal viewer: KURU2.MONUSDC "
                    "PriceForSize(KURU2.MONUSDC, qty=10000, metric=mean)",
                )
                _assert_order_book_ladder_shell(self, html)
                self.assertIn("Simulation Events", html)
                self.assertIn('data-panel="actions"', html)
                self.assertIn("onclick=\"togglePanel('actions')\"", html)
                self.assertIn('data-strategy-position hidden title="Current strategy position"', html)
                self.assertIn("order-size-box", html)
                self.assertIn("order-fill-box", html)
                self.assertIn("order-cancel-box", html)
                self.assertIn("Cancel Ack", html)
                self.assertIn("No simulation events for this packet", html)
                self.assertIn("position_instr_after_fill", html)
                self.assertNotIn("strategy_position", html)
                self.assertNotIn("Orders/cancels</span>", html)
                self.assertNotIn("Fills</span>", html)

                with urlopen(f"{server.url}trace.json", timeout=2) as response:
                    served_trace = json.loads(response.read())
                self.assertEqual(
                    served_trace["simulation_actions"][0]["internal_order_id"],
                    "1",
                )
                self.assertEqual(
                    served_trace["simulation_responses"][0]["response_type"],
                    "accepted",
                )
                self.assertEqual(
                    served_trace["simulation_fills"][0]["fill_id"],
                    "sim-fill-1",
                )
            finally:
                server.shutdown()

    def test_build_signal_viewer_captures_constituent_signal_tree(self) -> None:
        with TemporaryDirectory() as root:
            fake_signal_sampling = Path(root) / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            left = Constant(1)
            right = Constant(2)
            signal = Expression("s0 + s1", [left, right])
            server = build_signal_viewer(
                "KURU1.MONUSDC",
                [signal],
                "2026-06-29 01:00:00Z",
                "2026-06-29 01:01:00Z",
                binary_path=[sys.executable, fake_signal_sampling],
                book_depth=2,
                open_browser=False,
                block=False,
            )
            try:
                spec = json.loads(server.trace_path.with_name("spec.json").read_text())
                self.assertEqual(spec["output_signals"], [left.id, right.id, signal.id])

                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(
                    [item["id"] for item in trace["signals"]],
                    [left.id, right.id, signal.id],
                )
                self.assertEqual(
                    trace["top_level_signals"],
                    [{"id": signal.id, "label": signal.readable_str()}],
                )
                self.assertEqual(
                    trace["signal_tree"],
                    [
                        {
                            "id": signal.id,
                            "label": signal.readable_str(),
                            "children": [
                                {
                                    "id": left.id,
                                    "label": left.readable_str(),
                                    "role": "s0",
                                    "children": [],
                                },
                                {
                                    "id": right.id,
                                    "label": right.readable_str(),
                                    "role": "s1",
                                    "children": [],
                                },
                            ],
                        }
                    ],
                )
                self.assertEqual(
                    sorted(trace["frames"][0]["signals"]),
                    sorted([left.id, right.id, signal.id]),
                )
            finally:
                server.shutdown()

    def test_build_signal_viewer_accepts_multiple_viewer_instruments(self) -> None:
        with TemporaryDirectory() as root:
            fake_signal_sampling = Path(root) / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            signal = PriceForSize("KURU1.MONUSDC", target_qty=10000, metric="mean")
            server = build_signal_viewer(
                ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                [signal],
                "2026-06-29 01:00:00Z",
                "2026-06-29 01:01:00Z",
                binary_path=[sys.executable, fake_signal_sampling],
                book_depth=2,
                open_browser=False,
                block=False,
            )
            try:
                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(trace["viewer_instrument"], "KURU1.MONUSDC")
                self.assertEqual(
                    trace["viewer_instruments"],
                    ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                )
                self.assertEqual(
                    [book["instrument"] for book in trace["frames"][0]["books"]],
                    ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                )
                self.assertEqual(
                    trace["frames"][1]["update"]["packet_instruments"],
                    ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                )
            finally:
                server.shutdown()

    def test_build_signal_viewer_defaults_to_mixed_book_depths(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            fake_signal_sampling = root_path / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)
            actions_csv = root_path / "actions.csv"
            actions_csv.write_text(
                "\n".join(
                    [
                        "timestamp,action_type,instrument",
                        "1782694800000000000,submit,KURU1.MONUSDC",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            signal = PriceForSize("KURU1.MONUSDC", target_qty=10000, metric="mean")
            server = build_signal_viewer(
                ["KURU1.MONUSDC", "BINANCE.MONUSDTP"],
                [signal],
                "2026-06-29 01:00:00Z",
                "2026-06-29 01:01:00Z",
                binary_path=[sys.executable, fake_signal_sampling],
                actions_csv=actions_csv,
                open_browser=False,
                block=False,
            )
            try:
                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(trace["book_depth"], 8)
                self.assertEqual(
                    trace["book_depths"],
                    {"KURU1.MONUSDC": 20, "BINANCE.MONUSDTP": 8},
                )
                self.assertEqual(trace["traded_instruments"], ["KURU1.MONUSDC"])
                first_books = {
                    book["instrument"]: book for book in trace["frames"][0]["books"]
                }
                self.assertEqual(len(first_books["KURU1.MONUSDC"]["bids"]), 20)
                self.assertEqual(len(first_books["KURU1.MONUSDC"]["asks"]), 20)
                self.assertEqual(len(first_books["BINANCE.MONUSDTP"]["bids"]), 8)
                self.assertEqual(len(first_books["BINANCE.MONUSDTP"]["asks"]), 8)
            finally:
                server.shutdown()

    def test_simulation_viewer_marks_multi_instrument_books_as_traded(self) -> None:
        fixture = (
            self.FIXTURES
            / "simulations"
            / "kuru2_perpl_coinbase_global_post_only_2026-12-04_150000_151459"
        )
        with TemporaryDirectory() as root:
            root_path = Path(root)
            fake_signal_sampling = root_path / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            request = build_simulation_viewer_request(
                fixture,
                repo_root=self.FIXTURES.parent.parent,
                binary_path=[sys.executable, fake_signal_sampling],
                prefer_prebuilt_binary=False,
            )
            server = serve_simulation_viewer(
                request,
                port=0,
                open_browser=False,
                use_cache=False,
                block=False,
            )
            try:
                trace = json.loads(server.trace_path.read_text())
                self.assertEqual(
                    trace["viewer_instruments"],
                    ["KURU2.MONUSDC", "PERPL.MONAUSDP", "COINBASE.MONUSD"],
                )
                self.assertEqual(
                    trace["traded_instruments"],
                    ["KURU2.MONUSDC", "PERPL.MONAUSDP"],
                )
                self.assertEqual(
                    trace["book_depths"],
                    {
                        "KURU2.MONUSDC": 20,
                        "PERPL.MONAUSDP": 20,
                        "COINBASE.MONUSD": 8,
                    },
                )
                first_books = {
                    book["instrument"]: book for book in trace["frames"][0]["books"]
                }
                self.assertEqual(len(first_books["KURU2.MONUSDC"]["bids"]), 20)
                self.assertEqual(len(first_books["PERPL.MONAUSDP"]["bids"]), 20)
                self.assertEqual(len(first_books["COINBASE.MONUSD"]["bids"]), 8)
                self.assertTrue(
                    {"KURU2.MONUSDC", "PERPL.MONAUSDP"}.issubset(
                        {
                            action["instrument"]
                            for action in trace["simulation_actions"]
                        }
                    )
                )
                self.assertEqual(
                    {fill["instrument"] for fill in trace["simulation_fills"]},
                    {"KURU2.MONUSDC", "PERPL.MONAUSDP"},
                )
            finally:
                server.shutdown()

    def test_build_signal_viewer_can_prefetch_from_cloud_storage(self) -> None:
        with TemporaryDirectory() as root:
            root_path = Path(root)
            fake_signal_sampling = root_path / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(_FAKE_SIGNAL_SAMPLING, encoding="utf-8")
            fake_signal_sampling.chmod(0o755)

            market_data_root = root_path / "market_data"
            catalog_root = root_path / "catalog"
            segment_body = b"closed"
            segment_hash = hashlib.sha256(segment_body).hexdigest()
            calls: list[list[str]] = []

            def fake_fetch_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
                calls.append(argv)
                if argv[1] == "copy":
                    # A sidecar the bucket does not have: nothing copied.
                    return subprocess.CompletedProcess(argv, 0, "", "")
                local_path = Path(argv[3])
                local_path.parent.mkdir(parents=True, exist_ok=True)
                if argv[2].endswith("/manifest.json"):
                    local_path.write_text(
                        json.dumps(
                            {
                                "schema_version": 1,
                                "exchange": "COINBASE",
                                "instrument": "MONUSD",
                                "channel": "default",
                                "date": "2026-06-29",
                                "segments": [
                                    {
                                        "path": "coinbase/events/MON-USD/2026/06/29/1782694800000000000_1782694860000000000.avro",
                                        "source_stream": "events",
                                        "start_ns": 1782694800000000000,
                                        "end_ns": 1782694860000000000,
                                        "closed": True,
                                        "byte_size": len(segment_body),
                                        "sha256": segment_hash,
                                    },
                                    {
                                        "path": "coinbase/events/MON-USD/2026/06/29/1782698400000000000_1782698460000000000.avro",
                                        "source_stream": "events",
                                        "start_ns": 1782698400000000000,
                                        "end_ns": 1782698460000000000,
                                        "closed": True,
                                        "byte_size": len(segment_body),
                                        "sha256": segment_hash,
                                    }
                                ],
                            }
                        ),
                        encoding="utf-8",
                    )
                else:
                    local_path.write_bytes(segment_body)
                return subprocess.CompletedProcess(argv, 0, "", "")

            signal = PriceForSize("COINBASE.MONUSD", target_qty=10000, metric="mean")
            server = build_signal_viewer(
                "COINBASE.MONUSD",
                [signal],
                "2026-06-29 01:00:00Z",
                "2026-06-29 01:01:00Z",
                market_data_root=market_data_root,
                binary_path=[sys.executable, fake_signal_sampling],
                source_from_cloud=True,
                colo="tok",
                remote="hetzner:team-bucket",
                catalog_root=catalog_root,
                fetch_runner=fake_fetch_runner,
                open_browser=False,
                block=False,
            )
            try:
                # The manifest, the market directory's sidecar, then the segment.
                self.assertEqual([call[1] for call in calls], ["copyto", "copy", "copyto"])
                self.assertEqual(
                    calls[0][2],
                    "hetzner:team-bucket/tok/catalog/v1/COINBASE/MONUSD/default/2026-06-29/manifest.json",
                )
                self.assertEqual(
                    calls[1][-2], "hetzner:team-bucket/tok/market-data/v1/coinbase/events/MON-USD"
                )
                self.assertEqual(
                    calls[2][2],
                    "hetzner:team-bucket/tok/market-data/v1/coinbase/events/MON-USD/2026/06/29/1782694800000000000_1782694860000000000.avro",
                )
                self.assertTrue(
                    (
                        market_data_root
                        / "coinbase/events/MON-USD/2026/06/29/1782694800000000000_1782694860000000000.avro"
                    ).exists()
                )
            finally:
                server.shutdown()


def _assert_viewer_shell(
    case: unittest.TestCase,
    html: str,
    expected_title: str,
) -> None:
    case.assertIn(f"<title>{expected_title}</title>", html)
    case.assertIn('aria-label="Packet navigation"', html)
    case.assertIn('id="prev-eop"', html)
    case.assertIn('id="prev-update"', html)
    case.assertIn('id="next-eop"', html)
    case.assertIn('id="next-update"', html)
    case.assertIn('id="dark-mode-toggle"', html)
    case.assertIn('class="frame-timestamp" id="frame-title"', html)
    case.assertIn('class="page-footer"', html)
    case.assertIn(
        "Use left/right arrows to move between packets; "
        "up/down arrows move within the current packet.",
        html,
    )
    case.assertIn('data-panel="timeline"', html)
    case.assertIn('data-panel="update"', html)
    case.assertIn('data-panel="signals"', html)


def _assert_order_book_ladder_shell(case: unittest.TestCase, html: str) -> None:
    case.assertIn('id="hide-empty-levels" type="checkbox" checked', html)
    case.assertIn("Compact view", html)
    case.assertIn('id="order-books"', html)
    case.assertIn("order-book-panel", html)
    case.assertIn("<th>Qty</th>", html)
    case.assertIn("<th>Price</th>", html)
    case.assertIn("book-both-price", html)
    case.assertIn("book-both-quantity", html)
    case.assertNotIn('<th class="ask">Ask Qty</th>', html)
    case.assertNotIn('<th class="bid">Bid</th>', html)


def _run_order_book_js(script: str) -> dict[str, object]:
    node = shutil.which("node")
    if node is None:
        raise unittest.SkipTest("node is required for signal viewer JS tests")

    asset_path = (
        Path(__file__).resolve().parents[1]
        / "src/algo_trading/signal_sampling/signal_viewer/assets/order_book.js"
    )
    wrapper = f"""
const fs = require("fs");
const vm = require("vm");
const context = {{
  console,
  orderBookCell: () => "",
}};
vm.createContext(context);
vm.runInContext(fs.readFileSync({json.dumps(str(asset_path))}, "utf8"), context);
vm.runInContext({json.dumps(script)}, context);
console.log(JSON.stringify(context.__result));
"""
    result = subprocess.run(
        [node, "-e", wrapper],
        text=True,
        capture_output=True,
        check=True,
    )
    return json.loads(result.stdout)


def _run_viewer_js(script: str) -> dict[str, object]:
    node = shutil.which("node")
    if node is None:
        raise unittest.SkipTest("node is required for signal viewer JS tests")

    viewer_script = (
        _viewer_html("Signal viewer: test")
        .split("<script>\n", 1)[1]
        .rsplit("\n</script>", 1)[0]
        .split("\nboot().catch(error => {", 1)[0]
    )
    with TemporaryDirectory() as root:
        script_path = Path(root) / "viewer.js"
        script_path.write_text(viewer_script, encoding="utf-8")
        wrapper = f"""
const fs = require("fs");
const vm = require("vm");
const context = {{
  console,
}};
vm.createContext(context);
vm.runInContext(fs.readFileSync({json.dumps(str(script_path))}, "utf8"), context);
vm.runInContext({json.dumps(script)}, context);
console.log(JSON.stringify(context.__result));
"""
        result = subprocess.run(
            [node, "-e", wrapper],
            text=True,
            capture_output=True,
            check=True,
        )
    return json.loads(result.stdout)


_FAKE_SIGNAL_SAMPLING = """\
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--trace-json", action="store_true")
parser.add_argument("--viewer-instrument", action="append", required=True)
parser.add_argument("--book-depth", type=int, required=True)
parser.add_argument("--viewer-instrument-depth", action="append", default=[])
parser.add_argument("--spec", required=True)
parser.add_argument("--output-path", required=True)
args = parser.parse_args()

spec = json.loads(Path(args.spec).read_text())
signal_ids = spec["output_signals"]
viewer_instrument = args.viewer_instrument[0]
book_depths = {instrument: args.book_depth for instrument in args.viewer_instrument}
for item in args.viewer_instrument_depth:
    instrument, raw_depth = item.split("=", 1)
    book_depths[instrument] = int(raw_depth)

def book(instrument):
    depth = book_depths[instrument]
    return {
        "instrument": instrument,
        "bids": [
            {"price": 1.0 - level * 0.01, "quantity": 10000.0 + level}
            for level in range(depth)
        ],
        "asks": [
            {"price": 1.1 + level * 0.01, "quantity": 10000.0 + level}
            for level in range(depth)
        ],
        "best_bid": {"price": 1.0, "quantity": 10000.0},
        "best_ask": {"price": 1.1, "quantity": 10000.0},
    }

def _parse_ts_ns(raw):
    if isinstance(raw, int):
        return raw
    text = str(raw).strip()
    if text.endswith(" GMT"):
        text = text[:-4] + "+00:00"
    elif text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1_000_000_000)

start_ns = _parse_ts_ns(spec["start_ts"])
end_ns = _parse_ts_ns(spec["end_ts"])

trace = {
    "schema_version": 1,
    "viewer_instrument": viewer_instrument,
    "viewer_instruments": args.viewer_instrument,
    "start_ns": start_ns,
    "end_ns": end_ns,
    "start": spec["start_ts"],
    "end": spec["end_ts"],
    "book_depth": args.book_depth,
    "book_depths": book_depths,
    "signals": [{"id": signal_id, "label": signal_id} for signal_id in signal_ids],
    "frames": [
        {
            "index": 0,
            "kind": "market_update",
            "packet_index": 0,
            "packet_update_index": 0,
            "packet_update_count": 1,
            "timestamp_ns": start_ns,
            "timestamp": spec["start_ts"],
            "update": {
                "update_type": "book",
                "instrument": viewer_instrument,
                "source_event_type": "fixture",
                "side": "buy",
                "price": 1.0,
                "qty_after": 10000.0,
            },
            "book": book(viewer_instrument),
            "books": [book(instrument) for instrument in args.viewer_instrument],
            "signals": {
                signal_id: {"is_valid": True, "formatted": "1.050000", "value": 1.05}
                for signal_id in signal_ids
            },
            "notifications": [],
        },
        {
            "index": 1,
            "kind": "end_of_packet",
            "packet_index": 0,
            "packet_update_index": None,
            "packet_update_count": 1,
            "timestamp_ns": start_ns,
            "timestamp": spec["start_ts"],
            "update": {
                "update_type": "end_of_packet",
                "packet_exchanges": ["KURU"],
                "packet_instruments": args.viewer_instrument,
            },
            "book": book(viewer_instrument),
            "books": [book(instrument) for instrument in args.viewer_instrument],
            "signals": {
                signal_id: {"is_valid": True, "formatted": "1.050000", "value": 1.05}
                for signal_id in signal_ids
            },
            "notifications": [
                {"id": signal_id, "value_dirty": True, "validity_changed": False}
                for signal_id in signal_ids
            ],
        },
    ],
}
Path(args.output_path).write_text(json.dumps(trace), encoding="utf-8")
"""


if __name__ == "__main__":
    unittest.main()
