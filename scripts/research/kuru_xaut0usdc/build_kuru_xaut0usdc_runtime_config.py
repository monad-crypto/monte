#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Any, Sequence


SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from strategy_recipe import (  # noqa: E402
    CASE_CONFIGS,
    DEFAULT_VALUATION_PATH,
    REPO_ROOT,
    TARGET_INSTRUMENT,
    StrategyCaseConfig,
    build_strategy,
)


DEFAULT_CASE_NAME = "qty_0p002_edge_2bps"
DEFAULT_OUTPUT_ROOT = REPO_ROOT / "target" / "live" / "kuru_xaut0usdc"
DEFAULT_REMOTE_OUTPUT_ROOT = Path("/data/runtime/kuru_xaut0usdc")
DEFAULT_STRATEGY_JSON_FILENAME = "strategy.json"
DEFAULT_SECRETS_ENV_FILENAME = "secrets.env"
DEFAULT_TICK_SIZE = 0.01
DEFAULT_PROD_STRATEGY_ID = 0
KURU_XAUT0USDC_MARKET_ADDRESS = "0x851145eaefdc37956b08da829fa31722199f3f07"
KURU_XAUT0USDC_SYMBOL = "XAUT0_USDC"
POST_TRADE_PATH_TEMPLATE = "/data/post_trade/kuru_xaut0usdc/{case_name}.jsonl"
DEFAULT_POST_TRADE_ASYNC_QUEUE_CAPACITY = 65_536
DEFAULT_MAX_ORDER_QUANTITY = 0.002
DEFAULT_MAX_ORDER_QUOTE_NOTIONAL = 10.0

JsonObject = dict[str, Any]


def case_config_by_name(case_name: str) -> StrategyCaseConfig:
    """Return the strategy case config with the requested stable case name."""
    for config in CASE_CONFIGS:
        if config.name == case_name:
            return config
    choices = ", ".join(available_case_names())
    raise ValueError(f"unknown case {case_name!r}; expected one of: {choices}")


def available_case_names() -> list[str]:
    """Return the strategy case names supported by the checked-in XAUT recipe."""
    return [config.name for config in CASE_CONFIGS]


def default_output_path(case_name: str) -> Path:
    """Return the default local path for the generated runtime config."""
    return DEFAULT_OUTPUT_ROOT / case_name / "runtime.json"


def default_remote_output_path(case_name: str) -> Path:
    """Return the standard Hetzner path for one strategy runtime config."""
    return DEFAULT_REMOTE_OUTPUT_ROOT / case_name / "runtime.json"


def secrets_env_path(config_path: str | Path) -> Path:
    """Return the per-strategy secret env path next to a runtime config."""
    return Path(config_path).parent / DEFAULT_SECRETS_ENV_FILENAME


def strategy_json_path(config_path: str | Path) -> Path:
    """Return the behavior-only strategy JSON path next to a runtime config."""
    return Path(config_path).parent / DEFAULT_STRATEGY_JSON_FILENAME


def build_strategy_payload(
    *,
    case_name: str = DEFAULT_CASE_NAME,
    valuation_path: str | Path = DEFAULT_VALUATION_PATH,
) -> JsonObject:
    """Build the behavior-only Strategy JSON payload shared by simulation and prod."""
    strategy = build_strategy(case_config_by_name(case_name), Path(valuation_path))
    strategy_payload = strategy.to_dict()
    pnl_valuation = strategy_payload.get("pnl_mark_signal")
    if not isinstance(pnl_valuation, str):
        raise ValueError("XAUT runtime strategy must have a single PnL valuation signal")
    return strategy_payload


def json_hash(payload: JsonObject) -> str:
    """Return a deterministic SHA-256 hash for a JSON payload."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_runtime_config_payload(
    *,
    case_name: str = DEFAULT_CASE_NAME,
    valuation_path: str | Path = DEFAULT_VALUATION_PATH,
    strategy_id: str | None = None,
    post_trade_jsonl: str | Path | None = None,
    post_trade_actions_csv: str | Path | None = None,
    post_trade_responses_csv: str | Path | None = None,
    post_trade_async_queue_capacity: int = DEFAULT_POST_TRADE_ASYNC_QUEUE_CAPACITY,
    market_address: str = KURU_XAUT0USDC_MARKET_ADDRESS,
    symbol: str = KURU_XAUT0USDC_SYMBOL,
    tick_size: float = DEFAULT_TICK_SIZE,
    max_order_quantity: float | None = DEFAULT_MAX_ORDER_QUANTITY,
    max_order_quote_notional: float | None = DEFAULT_MAX_ORDER_QUOTE_NOTIONAL,
) -> JsonObject:
    """Build a non-secret prod RuntimeConfig wrapper for one XAUT Kuru strategy case."""
    build_strategy_payload(case_name=case_name, valuation_path=valuation_path)

    if post_trade_jsonl is None:
        post_trade_jsonl = POST_TRADE_PATH_TEMPLATE.format(case_name=case_name)
    else:
        post_trade_jsonl = str(post_trade_jsonl).format(case_name=case_name)
    if post_trade_actions_csv is None:
        post_trade_actions_csv = Path(str(post_trade_jsonl)).with_suffix("") / "actions.csv"
    else:
        post_trade_actions_csv = str(post_trade_actions_csv).format(case_name=case_name)
    if post_trade_responses_csv is None:
        post_trade_responses_csv = Path(str(post_trade_jsonl)).with_suffix("") / "responses.csv"
    else:
        post_trade_responses_csv = str(post_trade_responses_csv).format(case_name=case_name)

    venue = {
        "type": "Kuru1",
        "instrument": TARGET_INSTRUMENT,
        "market_address": market_address,
        "symbol": symbol,
        "tick_size": tick_size,
    }
    if max_order_quantity is not None:
        venue["max_order_quantity"] = max_order_quantity
    if max_order_quote_notional is not None:
        venue["max_order_quote_notional"] = max_order_quote_notional

    return {
        "strategy_id": strategy_id or f"Strategy:kuru_xaut0usdc_{case_name}",
        "venue": venue,
        "post_trade": {
            "jsonl_path": str(post_trade_jsonl),
            "actions_csv_path": str(post_trade_actions_csv),
            "responses_csv_path": str(post_trade_responses_csv),
            "async_queue_capacity": post_trade_async_queue_capacity,
        },
    }


def write_runtime_config(path: str | Path, payload: JsonObject) -> Path:
    """Write a runtime config payload as stable, pretty JSON and return its path."""
    return _write_json(path, payload)


def write_strategy_config(path: str | Path, payload: JsonObject) -> Path:
    """Write a behavior-only Strategy JSON payload as stable, pretty JSON."""
    return _write_json(path, payload)


def _write_json(path: str | Path, payload: JsonObject) -> Path:
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        f"{json.dumps(payload, indent=2, sort_keys=True)}\n",
        encoding="utf-8",
    )
    return output


def validation_command(
    config_path: str | Path,
    strategy_path: str | Path | None = None,
    *,
    prod_strategy_id: int = DEFAULT_PROD_STRATEGY_ID,
    mode: str = "validate-only",
) -> list[str]:
    """Return the repo-local algo_mm_bot command for validating or dry-running a config."""
    if mode not in {"validate-only", "dry-run"}:
        raise ValueError("mode must be validate-only or dry-run")
    return [
        "cargo",
        "run",
        "-q",
        "-p",
        "algo-mm-runtime",
        "--bin",
        "algo_mm_bot",
        "--",
        "--config",
        str(config_path),
        "--strategy",
        str(strategy_path or strategy_json_path(config_path)),
        "--prod-strategy-id",
        str(prod_strategy_id),
        f"--{mode}",
    ]


def live_command(
    config_path: str | Path,
    *,
    strategy_path: str | Path | None = None,
    secrets_env: str | Path | None = None,
    prod_strategy_id: int = DEFAULT_PROD_STRATEGY_ID,
    nats_url: str = "nats://127.0.0.1:4222",
    max_messages: int | None = None,
    status_every_messages: int | None = None,
) -> list[str]:
    """Return the Hetzner algo_mm_bot command for real Kuru live execution."""
    if secrets_env is None:
        secrets_env = secrets_env_path(config_path)
    command = [
        "target/release/algo_mm_bot",
        "--config",
        str(config_path),
        "--strategy",
        str(strategy_path or strategy_json_path(config_path)),
        "--secrets-env",
        str(secrets_env),
        "--prod-strategy-id",
        str(prod_strategy_id),
        "--live",
        "--nats-url",
        nats_url,
    ]
    if max_messages is not None:
        command.extend(["--max-messages", str(max_messages)])
    if status_every_messages is not None:
        command.extend(["--status-every-messages", str(status_every_messages)])
    return command


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build a live Kuru RuntimeConfig for the KURU1.XAUT0USDC strategy."
    )
    parser.add_argument(
        "--case-name",
        default=DEFAULT_CASE_NAME,
        choices=available_case_names(),
        help="strategy case from strategy_recipe.py",
    )
    parser.add_argument(
        "--valuation-path",
        type=Path,
        default=DEFAULT_VALUATION_PATH,
        help="saved valuation signal JSON",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="runtime config JSON output path",
    )
    parser.add_argument(
        "--remote-output",
        action="store_true",
        help="write to the standard /data/runtime/kuru_xaut0usdc/<case>/runtime.json path",
    )
    parser.add_argument(
        "--strategy-id",
        help="runtime strategy_id; defaults to Strategy:kuru_xaut0usdc_<case>",
    )
    parser.add_argument(
        "--post-trade-jsonl",
        default=POST_TRADE_PATH_TEMPLATE,
        help="post-trade JSONL path; {case_name} is expanded",
    )
    parser.add_argument(
        "--post-trade-actions-csv",
        help="post-trade actions CSV path; defaults to <jsonl stem>/actions.csv",
    )
    parser.add_argument(
        "--post-trade-responses-csv",
        help="post-trade responses CSV path; defaults to <jsonl stem>/responses.csv",
    )
    parser.add_argument(
        "--post-trade-async-queue-capacity",
        type=int,
        default=DEFAULT_POST_TRADE_ASYNC_QUEUE_CAPACITY,
        help="bounded async post-trade logging queue capacity",
    )
    parser.add_argument("--market-address", default=KURU_XAUT0USDC_MARKET_ADDRESS)
    parser.add_argument("--symbol", default=KURU_XAUT0USDC_SYMBOL)
    parser.add_argument(
        "--tick-size",
        type=float,
        default=DEFAULT_TICK_SIZE,
        help="exchange tick size for the Kuru market",
    )
    parser.add_argument(
        "--max-order-quantity",
        type=float,
        default=DEFAULT_MAX_ORDER_QUANTITY,
        help="maximum base quantity allowed for any live Kuru order",
    )
    parser.add_argument(
        "--max-order-quote-notional",
        type=float,
        default=DEFAULT_MAX_ORDER_QUOTE_NOTIONAL,
        help="maximum quote notional allowed for any live Kuru order",
    )
    parser.add_argument(
        "--prod-strategy-id",
        type=int,
        default=DEFAULT_PROD_STRATEGY_ID,
        help="numeric ID passed to algo_mm_bot validation/dry-run commands",
    )
    parser.add_argument(
        "--validate",
        action="store_true",
        help="run algo_mm_bot --validate-only after writing the config",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="run algo_mm_bot --dry-run after writing the config",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    if args.validate and args.dry_run:
        raise ValueError("choose at most one of --validate or --dry-run")
    if args.output and args.remote_output:
        raise ValueError("choose at most one of --output or --remote-output")

    if args.remote_output:
        output = default_remote_output_path(args.case_name)
    else:
        output = args.output or default_output_path(args.case_name)
    output = output.expanduser()
    strategy_path = strategy_json_path(output)
    strategy_payload = build_strategy_payload(
        case_name=args.case_name,
        valuation_path=args.valuation_path.expanduser(),
    )
    payload = build_runtime_config_payload(
        case_name=args.case_name,
        valuation_path=args.valuation_path.expanduser(),
        strategy_id=args.strategy_id,
        post_trade_jsonl=args.post_trade_jsonl,
        post_trade_actions_csv=args.post_trade_actions_csv,
        post_trade_responses_csv=args.post_trade_responses_csv,
        post_trade_async_queue_capacity=args.post_trade_async_queue_capacity,
        market_address=args.market_address,
        symbol=args.symbol,
        tick_size=args.tick_size,
        max_order_quantity=args.max_order_quantity,
        max_order_quote_notional=args.max_order_quote_notional,
    )
    strategy_output = write_strategy_config(strategy_path, strategy_payload)
    output = write_runtime_config(output, payload)

    print(f"runtime_config={output}", flush=True)
    print(f"strategy_config={strategy_output}", flush=True)
    print(f"strategy_hash={json_hash(strategy_payload)}", flush=True)
    print(f"strategy_id={payload['strategy_id']}", flush=True)
    print(f"post_trade_jsonl={payload['post_trade']['jsonl_path']}", flush=True)
    print(f"post_trade_actions_csv={payload['post_trade']['actions_csv_path']}", flush=True)
    print(f"post_trade_responses_csv={payload['post_trade']['responses_csv_path']}", flush=True)
    print(f"secrets_env={secrets_env_path(output)}", flush=True)

    mode = "dry-run" if args.dry_run else "validate-only"
    command = validation_command(
        output,
        strategy_output,
        prod_strategy_id=args.prod_strategy_id,
        mode=mode,
    )
    print("validation_command=" + " ".join(command), flush=True)
    print(
        "live_command="
        + " ".join(
            live_command(
                output,
                strategy_path=strategy_output,
                prod_strategy_id=args.prod_strategy_id,
            )
        ),
        flush=True,
    )
    if args.validate or args.dry_run:
        subprocess.run(command, cwd=REPO_ROOT, check=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
