"""Small parsing helpers shared by config and manifest readers."""

from __future__ import annotations

from collections.abc import Mapping
import json
import math
from pathlib import Path
from typing import Any

FEED_SEEDING_MODES = ("default", "immediate", "wait_for_snapshot")
FEED_SETTINGS_KEYS = frozenset(
    {
        "max_book_depth_bps",
        "seeding_mode",
        "trades_lead_the_book",
        "caps_book_depth",
    }
)


def optional_str(value: Any) -> str | None:
    """`str(value)`, keeping `None` as `None`."""
    if value is None:
        return None
    return str(value)


def read_json(path: Path) -> Any:
    """Parse the UTF-8 JSON file at `path`."""
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def validate_feed_settings(
    feed_settings: Mapping[str, Mapping[str, Any]],
) -> None:
    """Validate `feed_settings` to match Rust `monte_config::FeedSettings`."""
    if not isinstance(feed_settings, Mapping):
        raise ValueError("feed_settings must be a mapping from instrument to settings")
    for instrument, settings in feed_settings.items():
        if not isinstance(instrument, str) or not instrument.strip():
            raise ValueError(
                f"feed_settings instrument key must be a non-empty string; got {instrument!r}"
            )
        owner = f"feed_settings.{instrument}"
        if not isinstance(settings, Mapping):
            raise ValueError(f"{owner} must be a mapping")
        unknown = sorted(key for key in settings if key not in FEED_SETTINGS_KEYS)
        if unknown:
            allowed = ", ".join(sorted(FEED_SETTINGS_KEYS))
            raise ValueError(
                f"{owner}: unknown field(s) {', '.join(unknown)}; expected one of {allowed}"
            )
        if "max_book_depth_bps" in settings and settings["max_book_depth_bps"] is not None:
            bps = settings["max_book_depth_bps"]
            if (
                isinstance(bps, bool)
                or not isinstance(bps, (int, float))
                or not math.isfinite(bps)
                or bps < 0
            ):
                raise ValueError(
                    f"{owner}.max_book_depth_bps: must be a non-negative finite number, "
                    "or 0 to keep every level"
                )
        if "seeding_mode" in settings and settings["seeding_mode"] is not None:
            mode = settings["seeding_mode"]
            if not isinstance(mode, str) or mode not in FEED_SEEDING_MODES:
                raise ValueError(
                    f"{owner}.seeding_mode: must be one of {', '.join(FEED_SEEDING_MODES)}; "
                    f"got {mode!r}"
                )
        for flag in ("trades_lead_the_book", "caps_book_depth"):
            if flag in settings and settings[flag] is not None:
                value = settings[flag]
                if not isinstance(value, bool):
                    raise ValueError(f"{owner}.{flag}: must be a boolean; got {value!r}")


def serialize_feed_settings(
    feed_settings: Mapping[str, Mapping[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Validate and serialize `feed_settings`, omitting explicit `None` fields."""
    validate_feed_settings(feed_settings)
    return {
        instrument: {key: value for key, value in settings.items() if value is not None}
        for instrument, settings in feed_settings.items()
    }
