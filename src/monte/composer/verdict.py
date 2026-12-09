"""Classify Composer HTTP errors and simulation responses.

Ported from ``parseComposerError``, ``verdictTone``, ``verdictLabel``, and
``summarizeSimulation`` in ``staccDOTsol/ftl`` ``app/src/lib/composer.ts``.
A stale blockhash means the transaction must be rebuilt, not resent.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any

_STALE = re.compile(
    r"blockhash ?not ?found|blockhashnotfound|block height exceeded|"
    r"transaction expired|blockhash (has )?expired|stale blockhash",
    re.IGNORECASE,
)

VERDICT_LABEL = {
    "simulated": "Simulates clean",
    "simulation-failed": "Simulation failed",
    "unbuildable": "Could not build",
    "built-unsimulated": "Built · not simulated",
    "gave-up": "Gave up",
    "build-failed": "Build failed",
}


def _is_object(value: object) -> bool:
    return isinstance(value, dict)


@dataclass(frozen=True)
class ComposerFailure:
    status: int
    message: str
    guidance: dict[str, Any] | None
    raw: str
    missing_field: str | None
    stale: bool
    rebuild: bool


def parse_composer_error(status: int, raw: str) -> ComposerFailure:
    message = raw.strip()
    guidance: dict[str, Any] | None = None
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        data = None
    if _is_object(data):
        error = data.get("error")
        if isinstance(error, str):
            message = error
        elif _is_object(error) and isinstance(error.get("message"), str):
            message = error["message"]
        if _is_object(data.get("guidance")):
            guidance = data["guidance"]
    message = re.sub(
        r"^Failed to deserialize the JSON body into the target type: ",
        "",
        message,
    )
    message = re.sub(r" at line \d+ column \d+$", "", message)
    missing = re.search(r"missing field `([^`]+)`", message)
    note = guidance.get("note") if guidance and isinstance(guidance.get("note"), str) else ""
    stale = _STALE.search(message) is not None
    return ComposerFailure(
        status=status,
        message=message or f"The Composer returned HTTP {status}",
        guidance=guidance,
        raw=raw,
        missing_field=missing.group(1) if missing else None,
        stale=stale,
        rebuild=stale or (re.search(r"rebuil", note, re.IGNORECASE) is not None),
    )


def verdict_tone(verdict: object) -> str:
    text = str(verdict if verdict is not None else "").lower()
    if text in {"simulated", "ok", "success", "landed", "succeeded"}:
        return "good"
    if "fail" in text or text in {"gave-up", "error", "rejected"}:
        return "bad"
    if text in {"unbuildable", "skipped"}:
        return "muted"
    return "warn"


def verdict_label(verdict: object) -> str:
    key = "unknown" if verdict is None else str(verdict)
    if verdict is None:
        return "unknown"
    return VERDICT_LABEL.get(str(verdict), key)


def _json_text(value: object) -> str:
    return value if isinstance(value, str) else json.dumps(value)


@dataclass
class BundleRow:
    index: int
    ok: bool
    err: str | None
    logs: tuple[str, ...]
    units_consumed: int | None


@dataclass
class SimulationSummary:
    ok: bool = False
    kind: str = "transaction"
    error_name: str | None = None
    error_message: str | None = None
    error_code: str | None = None
    failing_program: str | None = None
    instruction_index: int | None = None
    thrown_in: str | None = None
    note: str | None = None
    logs: tuple[str, ...] = ()
    units_consumed: int | None = None
    fee: int | None = None
    bundle: tuple[BundleRow, ...] | None = None


def summarize_simulation(simulation: object) -> SimulationSummary | None:
    if not _is_object(simulation):
        return None
    result = simulation.get("result") if _is_object(simulation.get("result")) else None
    if result and _is_object(result.get("value")):
        value = result["value"]
    elif _is_object(simulation.get("value")):
        value = simulation["value"]
    else:
        value = simulation
    error = simulation.get("error") if _is_object(simulation.get("error")) else None
    kind = simulation["kind"] if isinstance(simulation.get("kind"), str) else "transaction"
    summary = SimulationSummary(kind=kind)
    if kind == "bundle" and _is_object(value):
        results = value.get("transactionResults") if isinstance(value.get("transactionResults"), list) else []
        rows: list[BundleRow] = []
        for index, item in enumerate(results):
            row = item if _is_object(item) else {}
            err = row.get("err")
            logs = tuple(str(line) for line in row["logs"]) if isinstance(row.get("logs"), list) else ()
            units = row.get("unitsConsumed")
            rows.append(
                BundleRow(
                    index=index,
                    ok=err is None,
                    err=None if err is None else _json_text(err),
                    logs=logs,
                    units_consumed=units if isinstance(units, int) and not isinstance(units, bool) else None,
                )
            )
        summary.bundle = tuple(rows)
        bundle_summary = value.get("summary")
        summary.ok = bundle_summary == "succeeded" or (
            _is_object(bundle_summary) and "succeeded" in bundle_summary
        )
        if not summary.ok and _is_object(bundle_summary) and _is_object(bundle_summary.get("failed")):
            failed = bundle_summary["failed"]
            failure = failed.get("error")
            if _is_object(failure) and isinstance(failure.get("TransactionFailure"), list):
                parts = failure["TransactionFailure"]
                failure = parts[1] if len(parts) > 1 else failure
            summary.error_message = failure if isinstance(failure, str) else _json_text(failure)
        summary.logs = tuple(line for row in rows for line in row.logs)
    elif _is_object(value):
        if "err" not in value:
            summary.ok = error is None
        else:
            summary.ok = value["err"] is None
            if value["err"] is not None:
                summary.error_code = _json_text(value["err"])
        logs = value.get("logs")
        summary.logs = tuple(str(line) for line in logs) if isinstance(logs, list) else ()
        units = value.get("unitsConsumed")
        fee = value.get("fee")
        summary.units_consumed = units if isinstance(units, int) and not isinstance(units, bool) else None
        summary.fee = fee if isinstance(fee, int) and not isinstance(fee, bool) else None
    if error:
        summary.ok = False
        summary.error_name = error.get("name") if isinstance(error.get("name"), str) else None
        if isinstance(error.get("message"), str):
            summary.error_message = error["message"]
        if error.get("code") is not None:
            summary.error_code = str(error["code"])
        summary.failing_program = error.get("failingProgram") if isinstance(error.get("failingProgram"), str) else None
        index = error.get("instructionIndex")
        summary.instruction_index = index if isinstance(index, int) and not isinstance(index, bool) else None
        summary.thrown_in = error.get("thrownIn") if isinstance(error.get("thrownIn"), str) else None
        summary.note = error.get("note") if isinstance(error.get("note"), str) else None
    return summary
