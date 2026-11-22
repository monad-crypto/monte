"""SHA-256 digests shared by IDs, caches, and catalogs.

Changing either function changes every ID and cache key built on it.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any


def canonical_json_digest(value: Any, length: int | None = None) -> str:
    """Hex SHA-256 of `value` as compact, key-sorted JSON, cut to `length`."""
    digest = hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return digest if length is None else digest[:length]


def file_sha256(path: str | Path) -> str:
    """Hex SHA-256 of a file's bytes, read in 1 MiB chunks."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
