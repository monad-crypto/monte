"""Write the synthetic Upbit segment under this directory.

This segment stands in for recorded Upbit data, which may not be
redistributed. Every price, size, and timestamp in it is synthetic; only the
archive layout, the Avro schema
(`crates/market_data/schemas/upbit_market_event.avsc`), the `market_definition`
header, and the shape of Upbit's feed follow the recorder:

- Full 30-level orderbook snapshots on a 100 ms grid.
- Real-time buy and sell aggressor trades whose matching-engine
  `trade_timestamp` (stored in `timestampNs`) precedes local receive time by a
  ~46 ms publish lag, so roughly half arrive after the reflecting 100 ms book
  snapshot and half before.
- `USDT-BTC` (`UPBIT.BTCUSDT`) with top-of-book depth around 0.02-0.12 BTC per
  level so `PriceForNotional(..., 10_000, 'mean')` walks past level 0.

Run from the repository root to rewrite the segment, then rerun
`tests.test_level_book_signal_sampling`:

    python3 tests/fixtures/market_data/upbit/generate_synthetic.py
"""

from __future__ import annotations

import json
import random
from pathlib import Path

import fastavro

ROOT = Path(__file__).resolve().parent
SCHEMA = fastavro.parse_schema(
    json.loads(
        (
            ROOT.parents[3] / "crates/market_data/schemas/upbit_market_event.avsc"
        ).read_text(encoding="utf-8")
    )
)

# 2026-12-06T22:00:00Z .. 2026-12-06T22:00:25Z (within one 15-minute window).
START_NS = 1_796_594_400_000_000_000
END_NS = START_NS + 25 * 1_000_000_000
TICK = 0.01
DEPTH = 30
SYNC_MARKER = b"synthetic-upbit!"

DEFINITION = {
    "schema_version": 1,
    "instrument": "UPBIT.BTCUSDT",
    "market": "USDT-BTC",
    "kind": "spot",
    "base": "BTC",
    "quote": "USDT",
    "tick_size": "0.01",
}


def _round_px(px: float) -> float:
    return round(round(px / TICK) * TICK, 2)


def _round_sz(sz: float) -> float:
    return round(sz, 8)


def generate_rows() -> list[dict]:
    rng = random.Random("upbit-usdt-btc-2026-12-06-v1")
    fair = 90_000.00
    events: list[tuple[int, dict]] = []

    # 1. Build 100 ms orderbook snapshots + matching-engine trades.
    step_ms = 100
    total_steps = 250
    trade_seq = 1_796_594_400_000_0000

    for step in range(total_steps + 1):
        grid_ms = (START_NS // 1_000_000) + step * step_ms
        # Random walk on fair price with realistic tick moves.
        fair = _round_px(fair + rng.gauss(0.0, 2.50))
        half_spread = rng.choice([1.00, 1.50, 2.00, 3.00])
        best_bid = _round_px(fair - half_spread)
        best_ask = _round_px(fair + half_spread)
        if best_bid >= best_ask:
            best_ask = _round_px(best_bid + 1.00)

        bids = []
        asks = []
        bid_px = best_bid
        ask_px = best_ask
        for lvl in range(DEPTH):
            if lvl > 0:
                bid_px = _round_px(bid_px - rng.uniform(0.50, 4.00))
                ask_px = _round_px(ask_px + rng.uniform(0.50, 4.00))
            # Shallow top levels (0.015-0.08 BTC ≈ $1.3k-$7.2k) so $10k notional
            # routinely walks through levels 0..3.
            scale = 1.0 + 0.15 * lvl
            bid_sz = _round_sz(rng.uniform(0.015, 0.08) * scale)
            ask_sz = _round_sz(rng.uniform(0.015, 0.08) * scale)
            bids.append({"price": bid_px, "size": bid_sz})
            asks.append({"price": ask_px, "size": ask_sz})

        recv_ns = grid_ms * 1_000_000 + rng.randint(2_000_000, 6_000_000)
        events.append(
            (
                recv_ns,
                {
                    "eventType": "Snapshot",
                    "sourceSequence": None,
                    "eventTimestampNs": grid_ms * 1_000_000,
                    "timestampNs": grid_ms * 1_000_000,
                    "receivedTimestampNs": recv_ns,
                    "market": "USDT-BTC",
                    "symbol": "BTCUSDT",
                    "payload": (
                        "io.upbit.marketdata.v1.SnapshotPayload",
                        {"bids": bids, "asks": asks},
                    ),
                },
            )
        )

        # Emit ~1 trade every ~3 snapshots (~200 trades total), with ~46 ms
        # publish lag so ~half arrive before the next snapshot and ~half after.
        if step < total_steps and rng.random() < 0.30:
            trade_seq += 1
            exec_offset_ms = rng.randint(1, step_ms - 1)
            trade_exec_ms = grid_ms + exec_offset_ms
            publish_lag_ms = rng.randint(35, 55)
            trade_pub_ms = trade_exec_ms + publish_lag_ms
            trade_recv_ns = trade_pub_ms * 1_000_000 + rng.randint(
                100_000, 900_000
            )
            if trade_recv_ns >= END_NS:
                continue
            is_buy = rng.random() < 0.52
            side = "Buy" if is_buy else "Sell"
            px = best_ask if is_buy else best_bid
            sz = _round_sz(rng.uniform(0.002, 0.05))
            events.append(
                (
                    trade_recv_ns,
                    {
                        "eventType": "Trade",
                        "sourceSequence": trade_seq,
                        "eventTimestampNs": trade_pub_ms * 1_000_000,
                        "timestampNs": trade_exec_ms * 1_000_000,
                        "receivedTimestampNs": trade_recv_ns,
                        "market": "USDT-BTC",
                        "symbol": "BTCUSDT",
                        "payload": (
                            "io.upbit.marketdata.v1.TradePayload",
                            {
                                "side": side,
                                "price": px,
                                "size": sz,
                                "tradeId": str(trade_seq),
                            },
                        ),
                    },
                )
            )

    events.sort(key=lambda item: item[0])
    rows = []
    for seq, (_, row) in enumerate(events, start=1):
        row["sequenceNumber"] = seq
        rows.append(row)
    return rows


def main() -> None:
    rows = generate_rows()
    first_ns = rows[0]["receivedTimestampNs"]
    last_ns = rows[-1]["receivedTimestampNs"]
    out_dir = ROOT / "events" / "USDT-BTC" / "2026" / "12" / "06"
    out_dir.mkdir(parents=True, exist_ok=True)
    for existing in out_dir.glob("*.avro"):
        existing.unlink()
    out_path = out_dir / f"{first_ns}_{last_ns}.avro"
    metadata = {
        "dataset_kind": "events",
        "exchange": "upbit",
        "market": "USDT-BTC",
        "market_symbol": "BTCUSDT",
        "market_definition": json.dumps(DEFINITION, separators=(",", ":")),
        "schema_version": "v1",
    }
    with out_path.open("wb") as handle:
        fastavro.writer(
            handle,
            SCHEMA,
            rows,
            codec="zstandard",
            sync_marker=SYNC_MARKER,
            metadata=metadata,
        )
    print(f"wrote {len(rows)} rows to {out_path} ({out_path.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
