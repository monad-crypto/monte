"""Read the user metadata from an Avro object container file's header.

Recorders write facts about a segment there, such as `window_start_ns` and,
for venues that resolve their own markets, `market_definition`. Reading it
needs only the header, not the Avro library or the schema.
"""

from __future__ import annotations

from pathlib import Path
from typing import BinaryIO

MAGIC = b"Obj\x01"


def read_avro_metadata(path: Path) -> dict[str, bytes]:
    """The header metadata of the Avro file at `path`, `avro.*` keys included."""
    with path.open("rb") as handle:
        if handle.read(4) != MAGIC:
            raise ValueError(f"not an Avro object container file: {path}")
        return _read_metadata(handle)

def read_avro_metadata_stream(handle: BinaryIO) -> dict[str, bytes]:
    """Read an already-open container; caller owns its bounds and lifetime."""
    if handle.read(4) != MAGIC:
        raise ValueError("not an Avro object container file")
    return _read_metadata(handle)

def _read_metadata(handle: BinaryIO) -> dict[str, bytes]:
    metadata: dict[str, bytes] = {}
    while True:
        count = _read_long(handle)
        if count == 0:
            return metadata
        if count < 0:
            count = -count
            _read_long(handle)  # the block's byte size
        for _ in range(count):
            key = _read_bytes(handle).decode("utf-8")
            metadata[key] = _read_bytes(handle)

def _read_long(handle: BinaryIO) -> int:
    value = 0
    shift = 0
    while True:
        byte = handle.read(1)
        if not byte:
            raise ValueError("truncated Avro header")
        value |= (byte[0] & 0x7F) << shift
        if not byte[0] & 0x80:
            return (value >> 1) ^ -(value & 1)
        shift += 7


def _read_bytes(handle: BinaryIO) -> bytes:
    length = _read_long(handle)
    data = handle.read(length)
    if length < 0 or len(data) != length:
        raise ValueError("truncated Avro header")
    return data
