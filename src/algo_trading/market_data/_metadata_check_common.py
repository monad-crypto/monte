"""Read-only transport and validation helpers for the instrument metadata checker."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import json
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


class CheckError(ValueError):
    pass


@dataclass(frozen=True)
class Observation:
    multiplier: Decimal
    basis: str


def require(condition: bool, message: str) -> None:
    if not condition:
        raise CheckError(message)


def number(value: Any) -> Decimal:
    try:
        require(not isinstance(value, bool), 'boolean is not a quantity multiplier')
        result = Decimal(str(value))
        require(result.is_finite() and result > 0, f'invalid positive quantity: {value!r}')
        return result
    except (InvalidOperation, TypeError) as exc:
        raise CheckError(f'invalid quantity: {value!r}') from exc


def unique(rows: list[dict], key: str, value: Any) -> dict:
    require(isinstance(rows, list) and all(isinstance(row, dict) for row in rows),
            'API instrument list must be an array of objects')
    matches = [row for row in rows if row.get(key) == value]
    require(len(matches) == 1, f'expected one API instrument with {key}={value!r}; found {len(matches)}')
    return matches[0]


def equal(actual: Any, expected: Any, field: str) -> None:
    require(actual == expected, f'{field} changed: configured={expected!r}, API={actual!r}')


class Client:
    """One instance per venue; cache responses and failures to avoid repeated requests."""
    def __init__(self, timeout: float = 20):
        self.timeout = timeout
        self.cache: dict[tuple, Any] = {}

    def json(self, url: str, body: dict | None = None) -> Any:
        data = None if body is None else json.dumps(body, sort_keys=True).encode()
        key = (url, data)
        if key not in self.cache:
            try:
                request = Request(url, data=data, headers={
                    'User-Agent': 'algo-trading-instrument-metadata-check/1',
                    'Accept': 'application/json', 'Content-Type': 'application/json',
                })
                with urlopen(request, timeout=self.timeout) as response:
                    self.cache[key] = json.load(response, parse_float=Decimal)
            except HTTPError as exc:
                self.cache[key] = CheckError(f'API request failed: HTTP {exc.code}')
            except (URLError, TimeoutError, OSError, ValueError) as exc:
                # Do not include URLs: RPC endpoints can contain credentials.
                self.cache[key] = CheckError(f'API request failed: {type(exc).__name__}')
        result = self.cache[key]
        if isinstance(result, Exception):
            raise result
        return result
