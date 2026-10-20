from __future__ import annotations

from pathlib import Path


def _asset_text(name: str) -> str:
    return (Path(__file__).with_name("assets") / name).read_text(encoding="utf-8")
