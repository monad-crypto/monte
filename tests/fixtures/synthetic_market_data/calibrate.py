"""Measure the recorded segments the synthetic generator replaces, once,
while the recordings are still on hand.

For each window (a risk asset over a stretch of time; see `segments.py`)
this writes:

- `anchors/<window>.csv`: the anchor instrument's midpoint once a second,
  the only price path the synthetic data takes from a recording;
- `change_counts.json`: how many levels each recorded update changed, per
  segment, which the generator matches rather than reading its own output;
- an entry in `params.json` for each synthetic instrument: its tick, size
  step, spread, snapshot depth, the occupancy and sizes of its levels by
  distance from the touch, how many levels each update changes and where,
  its trade sizes, and its median ratio to the anchor (its basis).

Run it from the repository root against the recordings, before
`generate.py` replaces them:

    PYTHONPATH=src python3 tests/fixtures/synthetic_market_data/calibrate.py
"""

from __future__ import annotations

import csv
import json
import math
import statistics
import sys
import tempfile
from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import fastavro

sys.path.insert(0, str(Path(__file__).resolve().parent))

import kraken_messages  # noqa: E402
from segments import (  # noqa: E402
    MAKER_SIDE_VENUES,
    MARKET_DATA,
    REAL_VENUES,
    SYNTHETIC,
    SYNTHETIC_VENUES,
    Group,
    SegmentFile,
    asset,
    discover,
    encode_counts,
    groups,
)

# Distance from the touch, in ticks, of each bucket's lower edge. Bucket 0
# is the best level itself.
EDGES = [0, 1, 2, 3, 4, 6, 9, 14, 20, 30, 50, 80, 130, 200, 320, 500, 800, 1300, 2000,
         3200, 5000, 8000, 13000, 20000, 32000, 50000, 80000, 130000, 200000, 320000,
         500000, 800000, 1300000, 2000000, 3200000, 5000000, 8000000, 13000000,
         20000000, 50000000, 100000000, 1000000000]
# Depths venues cap their snapshots and update streams at.
# Sizes are kept as this many quantiles of their logs, so a synthetic size
# stays within what the recording showed.
SIZE_QUANTILES = 20
LIMITED_DEPTHS = (1, 5, 10, 20, 25, 50, 100, 200, 400, 500, 1000, 5000)
BOOK_SAMPLES = 200


def bucket(distance: int) -> int:
    lo, hi = 0, len(EDGES) - 1
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if EDGES[mid] <= distance:
            lo = mid
        else:
            hi = mid - 1
    return lo


def quantum(values: list[float]) -> Decimal:
    """The coarsest power of ten, times 1, 2, or 5, that every value is a
    multiple of."""
    decimals = [Decimal(repr(v)) for v in values if v]
    exponent = min(d.as_tuple().exponent for d in decimals)
    base = Decimal(1).scaleb(exponent)
    best = base
    for power in range(0, 12):
        for mult in (1, 2, 5):
            q = base * mult * Decimal(10) ** power
            if all((d / q) == (d / q).to_integral_value() for d in decimals[:5000]):
                best = max(best, q)
    return best


def payload(row: dict) -> dict:
    value = row["payload"]
    return value[1] if isinstance(value, tuple) else value


def read_rows(segment: SegmentFile) -> list[dict]:
    with segment.path.open("rb") as handle:
        return list(fastavro.reader(handle))


def measure(instrument: str, rows: list[dict]) -> dict:
    prices: list[float] = []
    sizes: list[float] = []
    spreads: Counter[int] = Counter()
    depths: list[int] = []
    trade_sizes: list[float] = []
    order_sizes: list[float] = []
    for row in rows:
        body = payload(row)
        if "bids" in body:
            for level in body["bids"][:200] + body["asks"][:200]:
                prices.append(level["price"])
                sizes.append(level["size"])
                if level.get("numOrders"):
                    order_sizes.append(level["size"] / level["numOrders"])
            if row["eventType"] in ("Snapshot", "L2Book"):
                depths.append(max(len(body["bids"]), len(body["asks"])))
        elif "changes" in body:
            for change in body["changes"]:
                prices.append(change["price"])
                if change["size"]:
                    sizes.append(change["size"])
        elif row["eventType"] == "Trade":
            trade_sizes.append(body["size"])
            prices.append(body["price"])
    tick = quantum(prices)
    step = quantum(sizes + trade_sizes)
    t = float(tick)

    # Replay the book to see its shape.
    bids: dict[int, float] = {}
    asks: dict[int, float] = {}
    image = not any(row["eventType"] == "L2Update" for row in rows)
    book_rows = [i for i, row in enumerate(rows) if row["eventType"] in ("Snapshot", "L2Update", "L2Book")]
    sample_at = set(book_rows[:: max(1, len(book_rows) // BOOK_SAMPLES)])
    log_sizes: list[list[float]] = [[] for _ in EDGES]
    change_distance: Counter[int] = Counter()
    bucket_resizes: Counter[int] = Counter()
    changes_per_row: list[int] = []
    removals = resizes = adds = 0
    previous_image = False
    samples = 0
    max_levels = 0
    mid_changes = 0
    last_mid: int | None = None
    trades = at_touch = 0
    for index, row in enumerate(rows):
        body = payload(row)
        kind = row["eventType"]
        if kind in ("Snapshot", "L2Book"):
            new_bids = {round(l["price"] / t): l["size"] for l in body["bids"]}
            new_asks = {round(l["price"] / t): l["size"] for l in body["asks"]}
            if image and previous_image and bids and asks:
                changed = 0
                for old, new, side in ((bids, new_bids, "b"), (asks, new_asks, "a")):
                    best = max(old) if side == "b" else min(old)
                    for price in set(old) | set(new):
                        if old.get(price) != new.get(price):
                            changed += 1
                            distance = (best - price) if side == "b" else (price - best)
                            change_distance[bucket(max(0, distance))] += 1
                            if price not in new:
                                removals += 1
                            elif price in old:
                                resizes += 1
                                bucket_resizes[bucket(max(0, distance))] += 1
                            else:
                                adds += 1
                changes_per_row.append(changed)
            bids, asks = new_bids, new_asks
            previous_image = True
        elif kind == "L2Update":
            changes_per_row.append(len(body["changes"]))
            for change in body["changes"]:
                price = round(change["price"] / t)
                book = bids if change["side"] == "Buy" else asks
                where = 0
                if book:
                    best = max(book) if change["side"] == "Buy" else min(book)
                    distance = (best - price) if change["side"] == "Buy" else (price - best)
                    where = bucket(max(0, distance))
                    change_distance[where] += 1
                if change["size"] == 0:
                    removals += 1
                    book.pop(price, None)
                else:
                    if price in book:
                        resizes += 1
                        bucket_resizes[where] += 1
                    else:
                        adds += 1
                    book[price] = change["size"]
        max_levels = max(max_levels, len(bids), len(asks))
        if kind == "Trade" and bids and asks:
            trades += 1
            price = round(body["price"] / t)
            taker = body["side"]
            if instrument.split(".")[0] in MAKER_SIDE_VENUES:
                taker = "Sell" if taker == "Buy" else "Buy"
            if price == (min(asks) if taker == "Buy" else max(bids)):
                at_touch += 1
        if bids and asks:
            best_bid, best_ask = max(bids), min(asks)
            if kind != "Trade" and best_ask > best_bid:
                if last_mid is not None and best_bid + best_ask != last_mid:
                    mid_changes += 1
                last_mid = best_bid + best_ask
            if best_ask > best_bid and kind in ("Snapshot", "L2Update", "L2Book"):
                spreads[best_ask - best_bid] += 1
            if index in sample_at and best_ask > best_bid:
                samples += 1
                for book, best, sign in ((bids, best_bid, 1), (asks, best_ask, -1)):
                    for price, size in book.items():
                        if size <= 0:
                            continue
                        b = bucket(sign * (best - price))
                        log_sizes[b].append(math.log(size))
    levels = []
    for i, logs in enumerate(log_sizes):
        if not logs:
            continue
        width = (EDGES[i + 1] - EDGES[i]) if i + 1 < len(EDGES) else EDGES[i]
        levels.append({
            "bucket": i,
            "occupancy": min(1.0, len(logs) / (2 * samples * width)),
            "log_size_quantiles": quantiles(logs),
        })
    depth = max(depths) if depths else max_levels
    for limited in LIMITED_DEPTHS:
        if abs(depth - limited) <= 0.05 * limited:
            depth = limited
            break
    total_changes = sum(change_distance.values()) or 1
    book_times = [rows[i].get("receivedTimestampNs") or rows[i]["timestampNs"] for i in book_rows]
    book_seconds = max(1.0, (max(book_times) - min(book_times)) / 1e9) if book_times else 1.0
    logs = [math.log(s) for s in trade_sizes if s > 0]
    return {
        "instrument": instrument,
        "tick": str(tick),
        "size_step": str(step),
        "image": image,
        "snapshot_depth": depth,
        "spread": [[k, v] for k, v in spreads.most_common(16)],
        "levels": levels,
        "changes_per_row": statistics.mean(changes_per_row) if changes_per_row else 0.0,
        "change_buckets": [
            [k, v / total_changes, bucket_resizes[k] / v] for k, v in sorted(change_distance.items())
        ],
        "changes_per_second": sum(change_distance.values()) / book_seconds,
        "mid_changes_per_second": mid_changes / book_seconds,
        "touch_fraction": at_touch / trades if trades else 1.0,
        "remove_fraction": removals / max(1, removals + resizes + adds),
        "resize_fraction": resizes / max(1, removals + resizes + adds),
        "trade_log_size_quantiles": quantiles(logs or [math.log(float(step) * 10)]),
        "order_size": statistics.median(order_sizes) if order_sizes else None,
    }


def update_counts(rows: list[dict]) -> list[int]:
    """How many levels each update changed, in order: the one part of the
    skeleton the generator does not keep exactly, so it is kept here."""
    return [len(payload(row).get("changes") or []) for row in rows if row["eventType"] == "L2Update"]


def quantiles(values: list[float]) -> list[float]:
    """`SIZE_QUANTILES + 1` evenly spaced quantiles, minimum to maximum."""
    ordered = sorted(values)
    last = len(ordered) - 1
    out = []
    for i in range(SIZE_QUANTILES + 1):
        position = last * i / SIZE_QUANTILES
        lo = int(position)
        hi = min(last, lo + 1)
        out.append(ordered[lo] + (ordered[hi] - ordered[lo]) * (position - lo))
    return out


def midpoints(group: Group) -> dict[str, list[tuple[int, float]]]:
    """Each instrument's midpoint once a second over the window, from the
    replay engine, so on-chain books are read as replay reads them."""
    from algo_trading.signal_sampling import (  # type: ignore[import-not-found]
        ClockSampler,
        SignalSampling,
        SignalSamplingSpec,
    )
    from algo_trading.signals import Midpoint  # type: ignore[import-not-found]

    def stamp(ns: int) -> str:
        return datetime.fromtimestamp(ns // 1_000_000_000, UTC).strftime("%Y-%m-%dT%H:%M:%S GMT")

    instruments = group.instruments
    signals = [Midpoint(instrument) for instrument in instruments]
    with tempfile.TemporaryDirectory() as tmp:
        output = Path(tmp) / "mid.csv"
        spec = SignalSamplingSpec(
            signals=signals,
            output_signals=signals,
            samplers=[ClockSampler(1000)],
            start_ts=stamp(group.start_ns - 1_000_000_000),
            end_ts=stamp(group.end_ns + 2_000_000_000),
            output_path=str(output),
            output_format="csv",
        )
        SignalSampling.run(spec, env={"MARKET_DATA_ROOT": MARKET_DATA})
        rows = list(csv.DictReader(output.open()))
    result: dict[str, list[tuple[int, float]]] = {}
    for instrument, signal in zip(instruments, signals):
        series = []
        for row in rows:
            value = row.get(signal.id)
            if value not in (None, "", "nan") and float(value) > 0:
                series.append((int(row["timestamp"]), float(value)))
        result[instrument] = series
    return result


def basis(series: list[tuple[int, float]], anchor: list[tuple[int, float]], members: list[SegmentFile]) -> float:
    """The median ratio to the anchor while the instrument was recorded:
    after its recording ends its replayed midpoint goes stale."""
    anchor_at = dict(anchor)
    ratios = [
        value / anchor_at[ts]
        for ts, value in series
        if ts in anchor_at and any(s.start_ns <= ts <= s.end_ns for s in members)
    ]
    return statistics.median(ratios) if ratios else 1.0


def main() -> None:
    missing_only = "--missing" in sys.argv[1:]
    windows = groups(discover(SYNTHETIC_VENUES + REAL_VENUES))
    (SYNTHETIC / "anchors").mkdir(exist_ok=True)
    params_path = SYNTHETIC / "params.json"
    counts_path = SYNTHETIC / "change_counts.json"
    params: dict[str, dict] = json.loads(params_path.read_text()) if missing_only and params_path.exists() else {}
    change_counts: dict[str, str] = (
        json.loads(counts_path.read_text()) if missing_only and counts_path.exists() else {}
    )
    for group in windows:
        if missing_only and group.key in params:
            continue
        anchor = group.anchor()
        mids = midpoints(group)
        if len(mids[anchor]) < 2:
            raise SystemExit(f"{group.key}: the anchor {anchor} has no midpoint")
        with (SYNTHETIC / "anchors" / f"{group.key}.csv").open("w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["timestamp", "midpoint"])
            for ts, value in mids[anchor]:
                writer.writerow([ts, f"{value:.10g}"])
        entry: dict = {"anchor": anchor, "instruments": {}}
        for instrument in group.instruments:
            members = [s for s in group.segments if s.instrument == instrument]
            if not members[0].synthetic:
                continue
            measured = measure(instrument, [row for s in members for row in read_rows(s)])
            measured["basis"] = 1.0 if instrument == anchor else basis(mids[instrument], mids[anchor], members)
            measured["segments"] = [s.rel for s in members]
            for segment in members:
                change_counts[segment.rel] = encode_counts(update_counts(read_rows(segment)))
            entry["instruments"][instrument] = measured
            print(f"{group.key} {instrument}: tick {measured['tick']} depth {measured['snapshot_depth']} "
                  f"basis {measured['basis']:.5f} spread {measured['spread'][:3]}")
        params[group.key] = entry
    if not missing_only:
        for name in kraken_messages.CAPTURES:
            messages = kraken_messages.read(name)
            for symbol in kraken_messages.symbols(messages):
                # Each pair of a capture is a window of its own, anchored on its
                # own midpoint: no other recording covers those seconds.
                rows = kraken_messages.rows(messages, symbol)
                instrument = kraken_messages.instrument_of(symbol)
                key = f"{asset(instrument)}_{rows[0]['timestampNs'] // 1_000_000_000}_capture"
                with (SYNTHETIC / "anchors" / f"{key}.csv").open("w", newline="") as handle:
                    writer = csv.writer(handle)
                    writer.writerow(["timestamp", "midpoint"])
                    for ts, value in kraken_messages.midpoints(rows):
                        writer.writerow([ts, f"{value:.10g}"])
                measured = measure(instrument, rows)
                if sum(row["eventType"] == "Trade" for row in rows) < SIZE_QUANTILES:
                    # Too few trades to draw sizes from without repeating one:
                    # draw them as the pair's archived recording traded, or
                    # failing one, from the sizes the touch showed.
                    archived = [
                        entry["instruments"][instrument]
                        for entry in params.values()
                        if instrument in entry["instruments"] and "capture" not in entry["instruments"][instrument]
                    ]
                    touch = next(level for level in measured["levels"] if level["bucket"] == 0)
                    measured["trade_log_size_quantiles"] = (
                        archived[0]["trade_log_size_quantiles"] if archived else touch["log_size_quantiles"]
                    )
                measured.update(basis=1.0, capture=name, symbol=symbol)
                change_counts[f"kraken/{name}#{symbol}"] = encode_counts(update_counts(rows))
                params[key] = {"anchor": instrument, "instruments": {instrument: measured}}
                print(f"{key} {instrument}: tick {measured['tick']} spread {measured['spread'][:3]}")
    (SYNTHETIC / "params.json").write_text(json.dumps(params, indent=1, sort_keys=True) + "\n")
    (SYNTHETIC / "change_counts.json").write_text(json.dumps(change_counts, indent=1, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
