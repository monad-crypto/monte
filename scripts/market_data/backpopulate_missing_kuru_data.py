#!/usr/bin/env python3
"""Backpopulate missing Kuru market-data partitions.

The only command-line parameters are:

    backpopulate_missing_kuru_data.py <start_date> <start_time>

`start_date` and `start_time` are interpreted as UTC. Runtime settings such as
CLICKHOUSE_URL, RPC_URL, MARKET_DATA_ROOT, MARKET_DATA_CONFIG, CONFIRMATIONS,
and AVRO_CODEC are read from the environment or from the repo .env file,
matching the Rust writer.
"""

from __future__ import annotations

import base64
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, time as datetime_time, timezone
from pathlib import Path
from typing import Any, Iterable


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SECOND_NS = 1_000_000_000
WINDOW_NS = 3 * 60 * 60 * SECOND_NS
DEFAULT_MARKET_SYMBOL = "MON/USDC"
DEFAULT_MARKET_ADDRESS = "0x065c9d28e428a0db40191a54d33d5b7c71a9c394"
DEFAULT_RPC_URL = "https://rpc.monad.xyz"
DEFAULT_MARKET_DATA_CONFIG = (
    PROJECT_ROOT / "crates/market_data/config/kuru-market-data.json"
)
KURU_LOG_TOPICS = [
    "0xf16924fba1c18c108912fcacaac7450c98eb3f2d8c0a3cdf3df7066c08f21581",
    "0xb81bbaf150467ef3096ed6220cb963abc169bffd2eb88f26c47359ef344cf94c",
    "0xd9c089818ef223629c2af53488dc47cf2867f157caca778ce77aaa742b8c1079",
    "0xf81d3fdea8a7ee9c5c09179882e1bce1c513a741146e453167d9e8912c8eb3aa",
    "0x49496a41b922bdba3ff7f57bb0992ab1a1a3ee95b5ae5bd7271c67861f018352",
]


@dataclass(frozen=True)
class Market:
    symbol: str
    address: str


@dataclass(frozen=True)
class MissingPartition:
    dataset: str
    market: Market
    window_start_ns: int
    path: Path


class ChainHistoryClient:
    def __init__(self) -> None:
        self._block_timestamps: dict[int, int] = {}

    def block_number(self) -> int:
        raise NotImplementedError

    def fetch_block_timestamp_ns(self, block_number: int) -> int:
        raise NotImplementedError

    def has_kuru_logs(self, address: str, from_block: int, to_block: int) -> bool:
        raise NotImplementedError

    def block_timestamp_ns(self, block_number: int) -> int:
        cached = self._block_timestamps.get(block_number)
        if cached is not None:
            return cached

        timestamp_ns = self.fetch_block_timestamp_ns(block_number)
        self._block_timestamps[block_number] = timestamp_ns
        return timestamp_ns

    def first_block_at_or_after(
        self, target_ns: int, confirmed_head: int
    ) -> int:
        if self.block_timestamp_ns(confirmed_head) < target_ns:
            return confirmed_head

        lo = 0
        hi = confirmed_head
        answer = confirmed_head
        while lo <= hi:
            mid = (lo + hi) // 2
            if self.block_timestamp_ns(mid) >= target_ns:
                answer = mid
                hi = mid - 1
            else:
                lo = mid + 1
        return answer

    def last_block_before(self, target_ns: int, confirmed_head: int) -> int | None:
        if self.block_timestamp_ns(confirmed_head) < target_ns:
            return confirmed_head

        first = self.first_block_at_or_after(target_ns, confirmed_head)
        if first == 0:
            return None
        return first - 1


class RpcHistoryClient(ChainHistoryClient):
    def __init__(self, url: str, timeout_secs: int) -> None:
        super().__init__()
        self.url = url
        self.timeout_secs = timeout_secs

    def call(self, method: str, params: list[Any]) -> Any:
        payload = json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        ).encode("utf-8")
        request = urllib.request.Request(
            self.url,
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": "curl/8.7.1",
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(
                request, timeout=self.timeout_secs
            ) as response:
                body = response.read().decode("utf-8")
        except urllib.error.HTTPError as error:
            body = error.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"rpc {method} failed with HTTP {error.code}: {body}"
            ) from error
        except urllib.error.URLError as error:
            raise RuntimeError(f"rpc {method} failed: {error}") from error

        envelope = json.loads(body)
        if envelope.get("error") is not None:
            error = envelope["error"]
            raise RuntimeError(
                f"rpc {method} returned error {error.get('code')}: "
                f"{error.get('message')}"
            )
        if "result" not in envelope:
            raise RuntimeError(f"rpc {method} returned no result")
        return envelope["result"]

    def block_number(self) -> int:
        return parse_hex_quantity(self.call("eth_blockNumber", []))

    def fetch_block_timestamp_ns(self, block_number: int) -> int:
        block = self.call(
            "eth_getBlockByNumber", [hex_quantity(block_number), False]
        )
        if block is None:
            raise RuntimeError(f"rpc returned no block for {block_number}")
        return parse_hex_quantity(block["timestamp"]) * SECOND_NS

    def has_kuru_logs(self, address: str, from_block: int, to_block: int) -> bool:
        block = from_block
        while block <= to_block:
            chunk_end = min(block + 99, to_block)
            logs = self.call(
                "eth_getLogs",
                [
                    {
                        "address": address,
                        "fromBlock": hex_quantity(block),
                        "toBlock": hex_quantity(chunk_end),
                        "topics": [KURU_LOG_TOPICS],
                    }
                ],
            )
            if logs:
                return True
            block = chunk_end + 1
        return False


class ClickHouseHistoryClient(ChainHistoryClient):
    def __init__(self, raw_url: str, timeout_secs: int) -> None:
        super().__init__()
        parsed = urllib.parse.urlparse(raw_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise SystemExit("CLICKHOUSE_URL must be an http(s) URL")
        self.timeout_secs = timeout_secs
        self.username = urllib.parse.unquote(parsed.username) if parsed.username else None
        self.password = urllib.parse.unquote(parsed.password) if parsed.password else None
        self.database = parsed.path.strip("/").split("/", 1)[0] or None
        netloc = parsed.hostname or ""
        if parsed.port is not None:
            netloc = f"{netloc}:{parsed.port}"
        self.endpoint = urllib.parse.urlunparse(
            (parsed.scheme, netloc, "/", "", "", "")
        )

    def query(self, sql: str) -> list[dict[str, Any]]:
        body = f"{sql}\nFORMAT JSONEachRow\n".encode("utf-8")
        endpoint = self.endpoint
        if self.database:
            endpoint = f"{endpoint}?{urllib.parse.urlencode({'database': self.database})}"
        request = urllib.request.Request(
            endpoint,
            data=body,
            headers={
                "Content-Type": "text/plain",
                "Accept": "application/json",
                "User-Agent": "curl/8.7.1",
            },
            method="POST",
        )
        if self.username is not None:
            password = self.password or ""
            token = base64.b64encode(f"{self.username}:{password}".encode()).decode()
            request.add_header("Authorization", f"Basic {token}")

        try:
            with urllib.request.urlopen(
                request, timeout=self.timeout_secs
            ) as response:
                text = response.read().decode("utf-8")
        except urllib.error.HTTPError as error:
            text = error.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"ClickHouse query failed with HTTP {error.code}: {text}"
            ) from error
        except urllib.error.URLError as error:
            raise RuntimeError(f"ClickHouse query failed: {error}") from error

        return [
            json.loads(line)
            for line in text.splitlines()
            if line.strip()
        ]

    def block_number(self) -> int:
        rows = self.query(
            """
SELECT toUInt64(max(number)) AS number
FROM blocks
WHERE is_deleted = 0
"""
        )
        if not rows:
            raise RuntimeError("ClickHouse returned no block head")
        return int(rows[0]["number"])

    def fetch_block_timestamp_ns(self, block_number: int) -> int:
        rows = self.query(
            f"""
SELECT toUInt64(toUnixTimestamp(timestamp)) AS timestamp_s
FROM blocks
WHERE number = {block_number}
  AND is_deleted = 0
ORDER BY insert_time DESC
LIMIT 1
"""
        )
        if not rows:
            raise RuntimeError(f"ClickHouse missing block {block_number}")
        return int(rows[0]["timestamp_s"]) * SECOND_NS

    def has_kuru_logs(self, address: str, from_block: int, to_block: int) -> bool:
        topic_values = ", ".join(sql_string(topic) for topic in KURU_LOG_TOPICS)
        rows = self.query(
            f"""
SELECT 1 AS has_logs
FROM logs_by_address
WHERE address = {sql_string(normalize_address(address))}
  AND block_number >= {from_block}
  AND block_number <= {to_block}
  AND is_deleted = 0
  AND topics_array[1] IN ({topic_values})
LIMIT 1
"""
        )
        return bool(rows)


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")

    if len(sys.argv) != 3 or sys.argv[1] in {"-h", "--help"}:
        print_usage()
        return 0 if len(sys.argv) == 2 and sys.argv[1] in {"-h", "--help"} else 2

    start_ns = parse_start_ns(sys.argv[1], sys.argv[2])
    now_ns = time.time_ns()
    if start_ns >= now_ns:
        raise SystemExit("start_date/start_time must be before the current UTC time")

    market_data_root = env_path("MARKET_DATA_ROOT", "DATA_DIR", default="data")
    market_data_config = market_data_config_path()
    markets = load_markets(market_data_config)
    if not markets:
        raise SystemExit("no Kuru markets configured")

    history = build_history_client(parse_int_env("RPC_TIMEOUT_SECS", 30))
    confirmations = parse_int_env("CONFIRMATIONS", 3)
    latest_head = history.block_number()
    confirmed_head = max(0, latest_head - confirmations)
    confirmed_ts_ns = history.block_timestamp_ns(confirmed_head)
    if confirmed_ts_ns < start_ns:
        print("No confirmed blocks are available at or after the requested start time.")
        return 0

    print(
        "Scanning Kuru partitions from "
        f"{format_ns(start_ns)} through {format_ns(now_ns)} UTC"
    )
    print(f"Market data root: {market_data_root}")
    if market_data_config is not None:
        print(f"Market config: {market_data_config}")
    print(f"Confirmed head: {confirmed_head} at {format_ns(confirmed_ts_ns)} UTC")

    missing = find_missing_partitions(
        market_data_root, markets, start_ns, now_ns, history, confirmed_head
    )
    if not missing:
        print("No missing Kuru partitions found.")
        return 0

    windows = sorted({partition.window_start_ns for partition in missing})
    write_start_ns = max(windows[0], start_ns)
    write_end_ns = min(windows[-1] + WINDOW_NS, now_ns)
    start_block = history.first_block_at_or_after(start_ns, confirmed_head)
    end_block = writer_end_block(history, write_end_ns, confirmed_head)
    if end_block < start_block:
        print("No confirmed block range overlaps the missing partitions yet.")
        return 0

    print(
        f"Backpopulating {len(missing)} missing partition file(s) "
        f"across {len(windows)} window(s)."
    )
    print(
        f"Writer block range: {start_block}..{end_block}; "
        f"write range: {format_ns(write_start_ns)} through {format_ns(write_end_ns)} UTC"
    )

    with tempfile.TemporaryDirectory(prefix="kuru-backpopulate-") as tmp:
        tmp_root = Path(tmp) / "market_data"
        run_writer(
            tmp_root=tmp_root,
            market_data_config=market_data_config,
            start_block=start_block,
            end_block=end_block,
            write_start_ns=write_start_ns,
            write_end_ns=write_end_ns,
        )
        copy_generated_partitions(tmp_root, missing)

    return 0


def build_history_client(timeout_secs: int) -> ChainHistoryClient:
    clickhouse_url = os.environ.get("CLICKHOUSE_URL")
    if clickhouse_url:
        print("Using ClickHouse for Kuru backpopulation history queries.")
        return ClickHouseHistoryClient(clickhouse_url, timeout_secs)
    return RpcHistoryClient(
        env_any("RPC_URL", "HTTP_RPC_URL", "http_rpc_url") or DEFAULT_RPC_URL,
        timeout_secs,
    )


def find_missing_partitions(
    market_data_root: Path,
    markets: list[Market],
    start_ns: int,
    now_ns: int,
    history: ChainHistoryClient,
    confirmed_head: int,
) -> list[MissingPartition]:
    missing: list[MissingPartition] = []
    incremental_candidates: list[MissingPartition] = []

    for window_start_ns in iter_windows(start_ns, now_ns):
        window_has_missing_snapshot = False
        for market in markets:
            snapshot_path = partition_path(
                market_data_root, "snapshot", market.address, window_start_ns
            )
            if not partition_exists(
                market_data_root, "snapshot", market.address, window_start_ns
            ):
                window_has_missing_snapshot = True
                missing.append(
                    MissingPartition(
                        "snapshot", market, window_start_ns, snapshot_path
                    )
                )

        for market in markets:
            incremental_path = partition_path(
                market_data_root, "incremental", market.address, window_start_ns
            )
            if partition_exists(
                market_data_root, "incremental", market.address, window_start_ns
            ):
                continue
            candidate = MissingPartition(
                "incremental", market, window_start_ns, incremental_path
            )
            if window_has_missing_snapshot:
                missing.append(candidate)
            else:
                incremental_candidates.append(candidate)

    if incremental_candidates:
        print(
            "Checking absent incremental partitions for on-chain events "
            "so quiet windows are not treated as missing."
        )

    for candidate in incremental_candidates:
        query_start_ns = max(candidate.window_start_ns, start_ns)
        query_end_ns = min(candidate.window_start_ns + WINDOW_NS, now_ns)
        from_block = history.first_block_at_or_after(query_start_ns, confirmed_head)
        to_block = history.last_block_before(query_end_ns, confirmed_head)
        if to_block is None or to_block < from_block:
            continue
        if history.has_kuru_logs(candidate.market.address, from_block, to_block):
            missing.append(candidate)

    return sorted(
        missing,
        key=lambda item: (item.window_start_ns, item.market.address, item.dataset),
    )


def run_writer(
    *,
    tmp_root: Path,
    market_data_config: Path | None,
    start_block: int,
    end_block: int,
    write_start_ns: int,
    write_end_ns: int,
) -> None:
    env = os.environ.copy()
    env["MARKET_DATA_ROOT"] = str(tmp_root)
    env["START_BLOCK"] = str(start_block)
    env["END_BLOCK"] = str(end_block)
    env["FOLLOW"] = "false"
    env["WRITE_START_NS"] = str(write_start_ns)
    env["WRITE_END_NS"] = str(write_end_ns)
    env["CHECKPOINT_PATH"] = str(tmp_root / "kuru/checkpoints/backpopulate.checkpoint.json")
    if market_data_config is not None:
        env["MARKET_DATA_CONFIG"] = str(market_data_config)

    command = [
        "cargo",
        "run",
        "-q",
        "-p",
        "algo-mm-market-data",
        "--bin",
        "kuru_recorder",
    ]
    subprocess.run(command, cwd=PROJECT_ROOT, env=env, check=True)


def copy_generated_partitions(
    tmp_root: Path, missing: Iterable[MissingPartition]
) -> None:
    copied = 0
    skipped_existing = 0
    not_generated: list[MissingPartition] = []

    for partition in missing:
        generated_files = partition_files(
            tmp_root,
            partition.dataset,
            partition.market.address,
            partition.window_start_ns,
        )
        existing_files = []
        if partition.path.exists():
            existing_files.append(partition.path)
        existing_files.extend(
            sorted(partition.path.parent.glob(f"{partition.window_start_ns}_*.avro"))
        )
        if existing_files:
            skipped_existing += 1
            continue
        if not generated_files:
            not_generated.append(partition)
            continue
        partition.path.parent.mkdir(parents=True, exist_ok=True)
        for generated in generated_files:
            destination = partition.path.with_name(generated.name)
            if destination.exists():
                skipped_existing += 1
                continue
            shutil.copy2(generated, destination)
            copied += 1

    print(f"Copied {copied} generated partition file(s).")
    if skipped_existing:
        print(f"Skipped {skipped_existing} file(s) that appeared during the run.")
    if not_generated:
        print(
            f"{len(not_generated)} requested partition file(s) were not generated. "
            "For incremental files this usually means the window had no matching events."
        )
        for partition in not_generated[:20]:
            print(
                "  missing output: "
                f"{partition.dataset} {partition.market.symbol} "
                f"{format_ns(partition.window_start_ns)}"
            )
        if len(not_generated) > 20:
            print(f"  ... and {len(not_generated) - 20} more")


def load_markets(config_path: Path | None) -> list[Market]:
    if config_path is None:
        return [
            Market(
                os.environ.get("MARKET_SYMBOL", DEFAULT_MARKET_SYMBOL),
                normalize_address(os.environ.get("MARKET_ADDRESS", DEFAULT_MARKET_ADDRESS)),
            )
        ]

    raw = json.loads(config_path.read_text())
    markets = raw.get("markets", [])
    if not isinstance(markets, list):
        raise SystemExit(f"{config_path} has invalid markets; expected a list")

    result = []
    for market in markets:
        result.append(
            Market(
                str(market["symbol"]),
                normalize_address(str(market["address"])),
            )
        )
    return result


def market_data_config_path() -> Path | None:
    configured = env_any("MARKET_DATA_CONFIG", "KURU_MARKET_DATA_CONFIG")
    if configured:
        path = resolve_path(configured)
        if not path.exists():
            raise SystemExit(f"market data config does not exist: {path}")
        return path
    if DEFAULT_MARKET_DATA_CONFIG.exists():
        return DEFAULT_MARKET_DATA_CONFIG
    return None


def partition_path(
    market_data_root: Path, dataset: str, address: str, window_start_ns: int
) -> Path:
    return partition_dir(market_data_root, dataset, address, window_start_ns) / (
        f"{window_start_ns}.avro"
    )


def partition_dir(
    market_data_root: Path, dataset: str, address: str, window_start_ns: int
) -> Path:
    dt = datetime.fromtimestamp(window_start_ns // SECOND_NS, tz=timezone.utc)
    return (
        market_data_root
        / "kuru"
        / dataset
        / address
        / f"{dt.year:04}"
        / f"{dt.month:02}"
        / f"{dt.day:02}"
    )


def partition_files(
    market_data_root: Path, dataset: str, address: str, window_start_ns: int
) -> list[Path]:
    directory = partition_dir(market_data_root, dataset, address, window_start_ns)
    active = directory / f"{window_start_ns}.avro"
    files = []
    if active.exists():
        files.append(active)
    files.extend(sorted(directory.glob(f"{window_start_ns}_*.avro")))
    return files


def partition_exists(
    market_data_root: Path, dataset: str, address: str, window_start_ns: int
) -> bool:
    return bool(partition_files(market_data_root, dataset, address, window_start_ns))


def writer_end_block(
    history: ChainHistoryClient, write_end_ns: int, confirmed_head: int
) -> int:
    if history.block_timestamp_ns(confirmed_head) < write_end_ns:
        return confirmed_head
    return history.first_block_at_or_after(write_end_ns, confirmed_head)


def iter_windows(start_ns: int, end_ns: int) -> Iterable[int]:
    window_start = floor_window(start_ns)
    while window_start < end_ns:
        yield window_start
        window_start += WINDOW_NS


def floor_window(timestamp_ns: int) -> int:
    return timestamp_ns // WINDOW_NS * WINDOW_NS


def parse_start_ns(start_date: str, start_time: str) -> int:
    try:
        parsed_date = date.fromisoformat(start_date)
    except ValueError as error:
        raise SystemExit("start_date must use YYYY-MM-DD") from error

    raw_time = start_time.removesuffix("Z")
    try:
        parsed_time = datetime_time.fromisoformat(raw_time)
    except ValueError as error:
        raise SystemExit("start_time must use HH:MM[:SS[.fraction]]") from error
    if parsed_time.tzinfo is not None:
        raise SystemExit("start_time must not include a timezone; it is interpreted as UTC")

    dt = datetime.combine(parsed_date, parsed_time, tzinfo=timezone.utc)
    return (
        int(dt.timestamp()) * SECOND_NS
        + parsed_time.microsecond * 1_000
    )


def format_ns(timestamp_ns: int) -> str:
    seconds, nanos = divmod(timestamp_ns, SECOND_NS)
    dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    if nanos:
        return f"{dt:%Y-%m-%d %H:%M:%S}.{nanos:09d}"
    return f"{dt:%Y-%m-%d %H:%M:%S}"


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return

    for raw_line in path.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key or key in os.environ:
            continue
        if (
            len(value) >= 2
            and value[0] == value[-1]
            and value[0] in {"'", '"'}
        ):
            value = value[1:-1]
        os.environ[key] = value


def env_any(*keys: str) -> str | None:
    for key in keys:
        value = os.environ.get(key)
        if value:
            return value
    return None


def env_path(*keys: str, default: str) -> Path:
    value = env_any(*keys) or default
    return resolve_path(value)


def resolve_path(value: str) -> Path:
    path = Path(value).expanduser()
    if path.is_absolute():
        return path
    return PROJECT_ROOT / path


def parse_int_env(key: str, default: int) -> int:
    value = os.environ.get(key)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError as error:
        raise SystemExit(f"{key} must be an integer") from error


def parse_hex_quantity(value: str) -> int:
    return int(value.removeprefix("0x"), 16)


def hex_quantity(value: int) -> str:
    return f"0x{value:x}"


def normalize_address(value: str) -> str:
    address = value.lower()
    if not address.startswith("0x"):
        address = f"0x{address}"
    if len(address) != 42:
        raise SystemExit(f"invalid market address length: {value}")
    try:
        int(address[2:], 16)
    except ValueError as error:
        raise SystemExit(f"invalid market address: {value}") from error
    return address


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def print_usage() -> None:
    print(
        "usage: scripts/market_data/backpopulate_missing_kuru_data.py "
        "start_date start_time"
    )
    print()
    print("start_date: YYYY-MM-DD")
    print("start_time: HH:MM[:SS[.fraction]], interpreted as UTC")


if __name__ == "__main__":
    raise SystemExit(main())
