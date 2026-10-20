from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def signal_sampling_timestamp(ts: Any) -> str:
    """Format a timestamp in the string form expected by the signal-sampling CLI."""
    try:
        import pandas as pd
    except ImportError:
        if isinstance(ts, str):
            parsed = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        elif isinstance(ts, datetime):
            parsed = ts
        else:
            raise
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        else:
            parsed = parsed.astimezone(timezone.utc)
        return parsed.isoformat().replace("+00:00", " GMT")

    timestamp = pd.Timestamp(ts)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    else:
        timestamp = timestamp.tz_convert("UTC")
    return timestamp.isoformat().replace("+00:00", " GMT")


def short_family_label(name: str, family_key: str, instrument: str) -> str:
    """Convert a family key into the short sampling column label used in notebooks."""
    suffix = family_key.removesuffix(f"_{instrument}")
    return f"{name}_{suffix}"


def read_labeled_sample_table(output_path: str | Path, column_labels: Mapping[str, str]):
    """Read a signal-sampling CSV, apply friendly labels, and coerce signal columns numeric."""
    import pandas as pd

    df = pd.read_csv(output_path).rename(columns=column_labels)
    df.insert(1, "datetime_utc", pd.to_datetime(df["timestamp"], unit="ns", utc=True))
    for col in column_labels.values():
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df
