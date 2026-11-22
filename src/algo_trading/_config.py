"""Small parsing helpers shared by config and manifest readers."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def optional_str(value: Any) -> str | None:
    """`str(value)`, keeping `None` as `None`."""
    if value is None:
        return None
    return str(value)


def read_json(path: Path) -> Any:
    """Parse the UTF-8 JSON file at `path`."""
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)
