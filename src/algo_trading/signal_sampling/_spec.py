from __future__ import annotations

from collections.abc import Mapping, Sequence
import hashlib
import json
from typing import Any

from algo_trading.signals import Signal

JsonObject = dict[str, Any]


def json_value(value: Any, *, signal_refs: bool = False) -> Any:
    if isinstance(value, Signal):
        return value.id if signal_refs else value.to_json()
    if hasattr(value, "to_json"):
        return value.to_json()
    if isinstance(value, Mapping):
        return {
            str(key): json_value(item, signal_refs=signal_refs)
            for key, item in value.items()
        }
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [json_value(item, signal_refs=signal_refs) for item in value]
    return value


def find_instruments(value: Any) -> set[str]:
    instruments: set[str] = set()
    required_instruments = getattr(value, "required_instruments", None)
    if required_instruments is not None:
        return set(required_instruments)
    if isinstance(value, Mapping):
        instrument = value.get("instrument")
        if isinstance(instrument, str):
            instruments.add(instrument)
        for item in value.values():
            instruments.update(find_instruments(item))
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for item in value:
            instruments.update(find_instruments(item))
    return instruments


def sampler_id(sampler_type: str, params: Mapping[str, Any]) -> str:
    identity = {"type": sampler_type, **json_value(params, signal_refs=True)}
    digest = hashlib.sha256(
        json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:16]
    return f"{sampler_type}:{digest}"


def lookahead_id(lookahead_type: str, params: Mapping[str, Any]) -> str:
    identity = {"type": lookahead_type, **json_value(params, signal_refs=True)}
    digest = hashlib.sha256(
        json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:16]
    return f"{lookahead_type}:{digest}"

