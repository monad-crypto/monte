from __future__ import annotations

import argparse
from dataclasses import dataclass
import filecmp
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Callable

from algo_trading.signal_sampling.historical_dispatch import parse_timestamp_ns
from algo_trading.market_data.catalog import CatalogBuildSummary, build_catalog
from algo_trading.market_data.sync import ObjectStore, build_upload_plan, execute_upload_plan

JsonObject = dict[str, Any]
Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]
NS_PER_SECOND = 1_000_000_000


RECORDER_PACKAGE = "algo-mm-market-data-recorder"
BACKFILL_PACKAGE = "algo-mm-market-data-backfill"


@dataclass(frozen=True)
class ExchangeBackfillDefinition:
    exchange: str
    binary: str
    config_env: str
    default_config_path: str
    data_subdir: str
    extra_env: dict[str, str]
    block_based: bool = True
    writer_finalizes_segments: bool = False
    # Cargo package that builds `binary`: on-chain venues backfill with their
    # recorder; Databento has a separate historical-API binary.
    package: str = RECORDER_PACKAGE


EXCHANGES: dict[str, ExchangeBackfillDefinition] = {
    "databento": ExchangeBackfillDefinition(
        exchange="databento",
        binary="databento_backfill",
        config_env="DATABENTO_MARKET_DATA_CONFIG",
        default_config_path="crates/market_data/config/databento-market-data.json",
        data_subdir="databento",
        extra_env={},
        block_based=False,
        writer_finalizes_segments=True,
        package=BACKFILL_PACKAGE,
    ),
    "kuru": ExchangeBackfillDefinition(
        exchange="kuru",
        binary="kuru_recorder",
        config_env="KURU_MARKET_DATA_CONFIG",
        default_config_path="crates/market_data/config/kuru-market-data.json",
        data_subdir="kuru",
        extra_env={},
    ),
    "perpl": ExchangeBackfillDefinition(
        exchange="perpl",
        binary="perpl_recorder",
        config_env="PERPL_MARKET_DATA_CONFIG",
        default_config_path="crates/market_data/config/perpl-market-data.json",
        data_subdir="perpl",
        extra_env={},
    ),
    "drake": ExchangeBackfillDefinition(
        exchange="drake",
        binary="drake_recorder",
        config_env="DRAKE_MARKET_DATA_CONFIG",
        default_config_path="crates/market_data/config/drake-market-data.json",
        data_subdir="drake",
        extra_env={},
    ),
}


@dataclass(frozen=True)
class BackfillRequest:
    exchange: str
    write_start_ns: int
    write_end_ns: int
    market_data_root: Path
    staging_root: Path
    repo_root: Path
    config_path: Path | None = None
    binary_dir: Path | None = None
    replay_start_block: int | None = None
    end_block: int | None = None
    seed_checkpoint_path: Path | None = None
    avro_codec: str | None = None
    segment_seconds: int | None = None
    rpc_url: str | None = None
    rpc_timeout_secs: int = 30
    no_warmup: bool = False
    overwrite: bool = False
    skip_finalize: bool = False
    skip_promote: bool = False
    catalog_root: Path | None = None
    remote: str | None = None
    data_prefix: str = "market-data/v1"
    catalog_prefix: str = "catalog/v1"
    rclone_bin: str = "rclone"
    skip_catalog: bool = False
    skip_upload: bool = False

    def validate(self) -> None:
        definition = EXCHANGES.get(self.exchange.lower())
        if definition is None:
            raise ValueError(f"unsupported exchange: {self.exchange}")
        if self.write_start_ns >= self.write_end_ns:
            raise ValueError("start must be before end")
        if self.rpc_timeout_secs <= 0:
            raise ValueError("rpc_timeout_secs must be positive")
        if self.segment_seconds is not None and self.segment_seconds <= 0:
            raise ValueError("segment_seconds must be positive")
        if (
            definition.block_based
            and self.seed_checkpoint_path is None
            and self.replay_start_block is None
            and not self.no_warmup
        ):
            raise ValueError(
                "backfill needs --seed-checkpoint or --replay-start-block; "
                "use --no-warmup only when an incomplete starting book is acceptable"
            )
        if not definition.block_based:
            block_options = {
                "seed_checkpoint": self.seed_checkpoint_path,
                "replay_start_block": self.replay_start_block,
                "end_block": self.end_block,
                "rpc_url": self.rpc_url,
            }
            used = [name for name, value in block_options.items() if value is not None]
            if used:
                raise ValueError(
                    f"{definition.exchange} backfill is timestamp-based; "
                    f"block/RPC options are not supported: {', '.join(used)}"
                )
        if self.remote is not None and self.catalog_root is None:
            raise ValueError("catalog_root is required when remote upload is configured")


@dataclass(frozen=True)
class BackfillPlan:
    request: BackfillRequest
    definition: ExchangeBackfillDefinition
    run_root: Path
    staging_market_data_root: Path
    checkpoint_path: Path
    config_path: Path
    replay_start_block: int | None
    end_block: int | None
    writer_command: tuple[str, ...]
    finalize_command: tuple[str, ...]
    writer_env: dict[str, str]
    warmup_warning: str | None = None

    def to_dict(self) -> JsonObject:
        return {
            "exchange": self.definition.exchange,
            "write_start_ns": self.request.write_start_ns,
            "write_end_ns": self.request.write_end_ns,
            "target_market_data_root": str(self.request.market_data_root),
            "staging_market_data_root": str(self.staging_market_data_root),
            "checkpoint_path": str(self.checkpoint_path),
            "config_path": str(self.config_path),
            "replay_start_block": self.replay_start_block,
            "end_block": self.end_block,
            "writer_command": list(self.writer_command),
            "finalize_command": list(self.finalize_command),
            "writer_env": self.writer_env,
            "writer_finalizes_segments": self.definition.writer_finalizes_segments,
            "warmup_warning": self.warmup_warning,
        }


@dataclass(frozen=True)
class PromotionResult:
    copied: tuple[str, ...]
    skipped_existing: tuple[str, ...]

    def to_dict(self) -> JsonObject:
        return {
            "copied": list(self.copied),
            "skipped_existing": list(self.skipped_existing),
        }


@dataclass(frozen=True)
class BackfillResult:
    plan: BackfillPlan
    writer: subprocess.CompletedProcess[str]
    finalizer: subprocess.CompletedProcess[str] | None
    promotion: PromotionResult | None
    catalog: CatalogBuildSummary | None
    uploaded_actions: int | None

    def to_dict(self) -> JsonObject:
        return {
            "plan": self.plan.to_dict(),
            "writer_returncode": self.writer.returncode,
            "finalizer_returncode": None if self.finalizer is None else self.finalizer.returncode,
            "promotion": None if self.promotion is None else self.promotion.to_dict(),
            "catalog": None if self.catalog is None else self.catalog.to_dict(),
            "uploaded_actions": self.uploaded_actions,
        }


class RpcClient:
    def __init__(self, url: str, timeout_secs: int = 30) -> None:
        self.url = url
        self.timeout_secs = timeout_secs
        self._block_timestamps: dict[int, int] = {}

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
            },
            method="POST",
        )
        for attempt in range(6):
            try:
                with urllib.request.urlopen(request, timeout=self.timeout_secs) as response:
                    body = response.read().decode("utf-8")
                break
            except urllib.error.HTTPError as error:
                body = error.read().decode("utf-8", errors="replace")
                if error.code == 429 and attempt < 5:
                    time.sleep(0.5 * (attempt + 1))
                    continue
                raise RuntimeError(f"rpc {method} failed with HTTP {error.code}: {body}") from error
            except urllib.error.URLError as error:
                raise RuntimeError(f"rpc {method} failed: {error}") from error
        else:
            raise RuntimeError(f"rpc {method} failed after retries")

        envelope = json.loads(body)
        if envelope.get("error") is not None:
            error = envelope["error"]
            raise RuntimeError(
                f"rpc {method} returned error {error.get('code')}: {error.get('message')}"
            )
        if "result" not in envelope:
            raise RuntimeError(f"rpc {method} returned no result")
        return envelope["result"]

    def finalized_block_number(self) -> int:
        # The recorders process only finalized blocks, so a backfill can end no
        # later than the finalized head.
        block = self.call("eth_getBlockByNumber", ["finalized", False])
        if block is None:
            raise RuntimeError("rpc returned no finalized block")
        return parse_hex_quantity(block["number"])

    def block_timestamp_ns(self, block_number: int) -> int:
        cached = self._block_timestamps.get(block_number)
        if cached is not None:
            return cached
        block = self.call("eth_getBlockByNumber", [hex_quantity(block_number), False])
        if block is None:
            raise RuntimeError(f"rpc returned no block for {block_number}")
        timestamp_ns = parse_hex_quantity(block["timestamp"]) * NS_PER_SECOND
        self._block_timestamps[block_number] = timestamp_ns
        return timestamp_ns

    def first_block_at_or_after(self, target_ns: int, finalized_head: int) -> int:
        if self.block_timestamp_ns(finalized_head) < target_ns:
            return finalized_head

        lo = 0
        hi = finalized_head
        answer = finalized_head
        while lo <= hi:
            mid = (lo + hi) // 2
            if self.block_timestamp_ns(mid) >= target_ns:
                answer = mid
                hi = mid - 1
            else:
                lo = mid + 1
        return answer


def build_backfill_plan(
    request: BackfillRequest,
    *,
    rpc: RpcClient | None = None,
) -> BackfillPlan:
    request.validate()
    definition = EXCHANGES[request.exchange.lower()]
    repo_root = request.repo_root.resolve()
    config_path = _resolve_config_path(request.config_path, definition, repo_root)
    run_root = request.staging_root / (
        f"{definition.exchange}-{request.write_start_ns}-{request.write_end_ns}"
    )
    staging_market_data_root = run_root / "market_data"
    checkpoint_path = run_root / "checkpoints" / f"{definition.exchange}.checkpoint.json"

    replay_start_block = request.replay_start_block
    end_block = request.end_block
    warmup_warning = None
    if definition.block_based:
        if replay_start_block is None and request.seed_checkpoint_path is None:
            if not request.no_warmup:
                raise ValueError("unreachable missing warmup validation")
            rpc = rpc or _default_rpc_client(request)
            finalized_head = rpc.finalized_block_number()
            replay_start_block = rpc.first_block_at_or_after(request.write_start_ns, finalized_head)
            warmup_warning = (
                "this plan starts replay at the write start; resting orders created "
                "before that point will be absent"
            )
        if end_block is None:
            rpc = rpc or _default_rpc_client(request)
            finalized_head = rpc.finalized_block_number()
            end_block = rpc.first_block_at_or_after(request.write_end_ns, finalized_head)

    writer_env = _writer_env(
        request=request,
        definition=definition,
        config_path=config_path,
        checkpoint_path=checkpoint_path,
        staging_market_data_root=staging_market_data_root,
        replay_start_block=replay_start_block,
        end_block=end_block,
    )
    return BackfillPlan(
        request=request,
        definition=definition,
        run_root=run_root,
        staging_market_data_root=staging_market_data_root,
        checkpoint_path=checkpoint_path,
        config_path=config_path,
        replay_start_block=replay_start_block,
        end_block=end_block,
        writer_command=_rust_command(
            binary=definition.binary,
            package=definition.package,
            repo_root=repo_root,
            binary_dir=request.binary_dir,
        ),
        finalize_command=_rust_command(
            binary="finalize_market_data_files",
            package=BACKFILL_PACKAGE,
            repo_root=repo_root,
            binary_dir=request.binary_dir,
            args=["--root", str(staging_market_data_root), "--apply"],
        ),
        writer_env=writer_env,
        warmup_warning=warmup_warning,
    )


def execute_backfill_plan(
    plan: BackfillPlan,
    *,
    runner: Runner | None = None,
) -> BackfillResult:
    runner = runner or _run_checked
    plan.staging_market_data_root.mkdir(parents=True, exist_ok=True)
    plan.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    if plan.request.seed_checkpoint_path is not None:
        shutil.copy2(plan.request.seed_checkpoint_path, plan.checkpoint_path)

    writer_env = os.environ.copy()
    writer_env.update(plan.writer_env)
    writer = runner_with_env(
        runner,
        plan.writer_command,
        writer_env,
        cwd=plan.request.repo_root,
    )

    finalizer = None
    if not plan.request.skip_finalize and not plan.definition.writer_finalizes_segments:
        finalizer = runner_with_env(
            runner,
            plan.finalize_command,
            os.environ.copy(),
            cwd=plan.request.repo_root,
        )

    promotion = None
    if not plan.request.skip_promote:
        promotion = promote_closed_segments(
            staging_market_data_root=plan.staging_market_data_root,
            target_market_data_root=plan.request.market_data_root,
            exchange_subdir=plan.definition.data_subdir,
            overwrite=plan.request.overwrite,
        )

    catalog = None
    uploaded_actions = None
    if not plan.request.skip_catalog and plan.request.catalog_root is not None:
        catalog = build_catalog(
            market_data_root=plan.request.market_data_root,
            catalog_root=plan.request.catalog_root,
            closed_only=True,
        )
        if not plan.request.skip_upload and plan.request.remote is not None:
            upload_plan = build_upload_plan(
                market_data_root=plan.request.market_data_root,
                catalog_root=plan.request.catalog_root,
                store=ObjectStore(
                    remote=plan.request.remote,
                    data_prefix=plan.request.data_prefix,
                    catalog_prefix=plan.request.catalog_prefix,
                ),
            )
            execute_upload_plan(upload_plan, rclone_bin=plan.request.rclone_bin)
            uploaded_actions = len(upload_plan.actions)

    return BackfillResult(
        plan=plan,
        writer=writer,
        finalizer=finalizer,
        promotion=promotion,
        catalog=catalog,
        uploaded_actions=uploaded_actions,
    )


def promote_closed_segments(
    *,
    staging_market_data_root: Path,
    target_market_data_root: Path,
    exchange_subdir: str,
    overwrite: bool = False,
) -> PromotionResult:
    source_root = staging_market_data_root / exchange_subdir
    if not source_root.exists():
        return PromotionResult(copied=(), skipped_existing=())

    copied: list[str] = []
    skipped_existing: list[str] = []
    for source in sorted(source_root.rglob("*.avro")):
        if not _is_closed_segment(source):
            raise ValueError(f"refusing to promote active segment: {source}")
        relative = source.relative_to(staging_market_data_root)
        target = target_market_data_root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            if filecmp.cmp(source, target, shallow=False):
                skipped_existing.append(str(target))
                continue
            if not overwrite:
                raise FileExistsError(f"target segment already exists with different content: {target}")
        shutil.copy2(source, target)
        copied.append(str(target))
    return PromotionResult(copied=tuple(copied), skipped_existing=tuple(skipped_existing))


def runner_with_env(
    runner: Runner,
    argv: tuple[str, ...],
    env: dict[str, str],
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    if runner is _run_checked:
        completed = subprocess.run(
            list(argv),
            text=True,
            capture_output=True,
            env=env,
            cwd=cwd,
        )
        if completed.stdout:
            print(completed.stdout, end="")
        if completed.stderr:
            print(completed.stderr, end="", file=sys.stderr)
        completed.check_returncode()
        return completed
    return runner(list(argv))


def parse_hex_quantity(value: str) -> int:
    if not isinstance(value, str) or not value.startswith("0x"):
        raise ValueError(f"expected hex quantity, got {value!r}")
    return int(value, 16)


def hex_quantity(value: int) -> str:
    if value < 0:
        raise ValueError("hex quantity must be non-negative")
    return hex(value)


def request_from_args(args: argparse.Namespace) -> BackfillRequest:
    write_start_ns = parse_timestamp_ns(args.start)
    write_end_ns = parse_timestamp_ns(args.end)
    market_data_root = Path(args.market_data_root)
    staging_root = Path(args.staging_root) if args.staging_root else market_data_root.parent / "backfill-staging"
    return BackfillRequest(
        exchange=args.exchange,
        write_start_ns=write_start_ns,
        write_end_ns=write_end_ns,
        market_data_root=market_data_root,
        staging_root=staging_root,
        repo_root=Path(args.repo_root),
        config_path=Path(args.config) if args.config else None,
        binary_dir=Path(args.binary_dir) if args.binary_dir else None,
        replay_start_block=args.replay_start_block,
        end_block=args.end_block,
        seed_checkpoint_path=Path(args.seed_checkpoint) if args.seed_checkpoint else None,
        avro_codec=args.avro_codec,
        segment_seconds=args.segment_seconds,
        rpc_url=args.rpc_url,
        rpc_timeout_secs=args.rpc_timeout_secs,
        no_warmup=args.no_warmup,
        overwrite=args.overwrite,
        skip_finalize=args.skip_finalize,
        skip_promote=args.skip_promote,
        catalog_root=Path(args.catalog_root) if args.catalog_root else None,
        remote=args.remote,
        data_prefix=args.data_prefix,
        catalog_prefix=args.catalog_prefix,
        rclone_bin=args.rclone_bin,
        skip_catalog=args.skip_catalog,
        skip_upload=args.skip_upload,
    )


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    if args.command == "plan":
        plan = build_backfill_plan(request_from_args(args))
        print(json.dumps(plan.to_dict(), indent=2))
        return 0
    if args.command == "run":
        plan = build_backfill_plan(request_from_args(args))
        result = execute_backfill_plan(plan)
        print(json.dumps(result.to_dict(), indent=2))
        return 0
    parser.error("a command is required")
    return 2


def _writer_env(
    *,
    request: BackfillRequest,
    definition: ExchangeBackfillDefinition,
    config_path: Path,
    checkpoint_path: Path,
    staging_market_data_root: Path,
    replay_start_block: int | None,
    end_block: int | None,
) -> dict[str, str]:
    env = {
        "MARKET_DATA_ROOT": str(staging_market_data_root),
        "MARKET_DATA_CONFIG": str(config_path),
        definition.config_env: str(config_path),
        "WRITE_START_NS": str(request.write_start_ns),
        "WRITE_END_NS": str(request.write_end_ns),
    }
    if definition.block_based:
        if end_block is None:
            raise ValueError("block-based backfill requires end_block")
        env["CHECKPOINT_PATH"] = str(checkpoint_path)
        env["END_BLOCK"] = str(end_block)
        if replay_start_block is not None:
            env["START_BLOCK"] = str(replay_start_block)
    if request.avro_codec is not None:
        env["AVRO_CODEC"] = request.avro_codec
    if request.segment_seconds is not None:
        env["SEGMENT_SECONDS"] = str(request.segment_seconds)
    if request.rpc_url is not None:
        env["RPC_URL"] = request.rpc_url
    env.update(definition.extra_env)
    return env


def _resolve_config_path(
    config_path: Path | None,
    definition: ExchangeBackfillDefinition,
    repo_root: Path,
) -> Path:
    path = config_path or Path(definition.default_config_path)
    if not path.is_absolute():
        path = repo_root / path
    return path


def _rust_command(
    *,
    binary: str,
    package: str,
    repo_root: Path,
    binary_dir: Path | None,
    args: list[str] | None = None,
) -> tuple[str, ...]:
    args = args or []
    if binary_dir is not None:
        return tuple([str(binary_dir / binary), *args])
    command = [
        "cargo",
        "run",
        "-q",
        "-p",
        package,
        "--bin",
        binary,
    ]
    if args:
        command.extend(["--", *args])
    return tuple(command)


def _default_rpc_client(request: BackfillRequest) -> RpcClient:
    return RpcClient(
        request.rpc_url or os.environ.get("RPC_URL") or "https://rpc.monad.xyz",
        timeout_secs=request.rpc_timeout_secs,
    )


def _is_closed_segment(path: Path) -> bool:
    stem = path.stem
    if "_" not in stem:
        return False
    start, end = stem.split("_", 1)
    return start.isdigit() and end.isdigit()


def _run_checked(argv: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, text=True, capture_output=True, check=True)


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="market-data-backfill",
        description="Run bounded historical market-data backfills.",
    )
    subparsers = parser.add_subparsers(dest="command")
    for name in ("plan", "run"):
        subparser = subparsers.add_parser(name)
        _add_common_args(subparser)
    return parser


def _add_common_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--exchange", choices=sorted(EXCHANGES), required=True)
    parser.add_argument("--start", required=True, help="UTC write start, RFC3339 or ns")
    parser.add_argument("--end", required=True, help="UTC write end, RFC3339 or ns")
    parser.add_argument("--market-data-root", required=True)
    parser.add_argument("--staging-root")
    parser.add_argument("--repo-root", default=".")
    parser.add_argument("--config")
    parser.add_argument("--binary-dir")
    parser.add_argument("--replay-start-block", type=int)
    parser.add_argument("--end-block", type=int)
    parser.add_argument("--seed-checkpoint")
    parser.add_argument("--no-warmup", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--skip-finalize", action="store_true")
    parser.add_argument("--skip-promote", action="store_true")
    parser.add_argument("--avro-codec")
    parser.add_argument("--segment-seconds", type=int)
    parser.add_argument("--rpc-url")
    parser.add_argument("--rpc-timeout-secs", type=int, default=30)
    parser.add_argument("--catalog-root")
    parser.add_argument("--remote")
    parser.add_argument("--data-prefix", default="market-data/v1")
    parser.add_argument("--catalog-prefix", default="catalog/v1")
    parser.add_argument("--rclone-bin", default="rclone")
    parser.add_argument("--skip-catalog", action="store_true")
    parser.add_argument("--skip-upload", action="store_true")


if __name__ == "__main__":
    raise SystemExit(main())
