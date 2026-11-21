from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from math import isfinite
from typing import Any, Mapping, Sequence

from algo_trading.market_data.venue_names import canonical_instrument_id

JsonObject = dict[str, Any]


def _json_value(value: Any) -> Any:
    if isinstance(value, GlobalPositionProjector):
        return value.id
    if isinstance(value, Mapping):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [_json_value(item) for item in value]
    return value


@dataclass(frozen=True)
class GlobalPositionProjector:
    """Strategy-level projector that maps per-instrument positions to equivalents."""

    name: str
    params: Mapping[str, Any] = field(default_factory=dict)

    @property
    def id(self) -> str:
        digest = hashlib.sha256(
            json.dumps(
                _json_value(self.params),
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()[:16]
        return f"{self.name}:{digest}"

    def to_json(self) -> JsonObject:
        return {"id": self.id, "type": self.name, **_json_value(self.params)}


@dataclass(frozen=True)
class LinearProjector(GlobalPositionProjector):
    """Linear projection of strategy positions using one weight per instrument."""

    def __init__(
        self,
        instruments: Sequence[str],
        weights: Sequence[int | float],
    ) -> None:
        if len(instruments) == 0:
            raise ValueError("instruments must be non-empty")
        if len(instruments) != len(weights):
            raise ValueError("instruments and weights must have the same length")
        if any(not instrument for instrument in instruments):
            raise ValueError("instruments must be non-empty strings")
        if any(not isfinite(float(weight)) or float(weight) == 0 for weight in weights):
            raise ValueError("weights must be finite and non-zero")
        super().__init__(
            name="LinearProjector",
            params={
                "instruments": [canonical_instrument_id(item) for item in instruments],
                "weights": list(weights),
            },
        )

    @property
    def instruments(self) -> list[str]:
        return list(self.params["instruments"])

    @property
    def weights(self) -> list[int | float]:
        return list(self.params["weights"])
