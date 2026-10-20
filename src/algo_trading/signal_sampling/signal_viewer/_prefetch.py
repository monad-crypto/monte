from __future__ import annotations

from pathlib import Path

from algo_trading.signal_sampling.cloud_prefetch import (
    Runner,
    instruments_from_spec,
    object_store_from_env,
    prefetch_market_data,
    runner_with_env,
)

from ._types import JsonObject

def _prefetch_viewer_market_data(
    spec: JsonObject,
    *,
    start: int | str,
    end: int | str,
    env: dict[str, str],
    temp_root: Path,
    remote: str | None,
    catalog_root: str | Path | None,
    data_prefix: str | None,
    catalog_prefix: str | None,
    channel: str,
    refresh_manifest: bool,
    rclone_bin: str,
    rclone_config_path: str | Path | None,
    runner: Runner | None,
) -> None:
    market_data_root = env.get("MARKET_DATA_ROOT")
    if not market_data_root:
        raise ValueError(
            "source_from_cloud requires market_data_root or MARKET_DATA_ROOT"
        )
    catalog_root = Path(
        catalog_root
        or env.get("MARKET_DATA_CATALOG_ROOT")
        or Path(market_data_root).parent / "algo-mm-catalog"
    )
    store, fetch_env, _ = object_store_from_env(
        env=env,
        remote=remote,
        data_prefix=data_prefix,
        catalog_prefix=catalog_prefix,
        rclone_config_path=rclone_config_path,
        temp_root=temp_root,
    )
    prefetch_market_data(
        instruments=instruments_from_spec(spec),
        start=start,
        end=end,
        market_data_root=market_data_root,
        catalog_root=catalog_root,
        store=store,
        channel=channel,
        execute=True,
        refresh_manifest=refresh_manifest,
        rclone_bin=rclone_bin,
        runner=runner
        or runner_with_env(fetch_env, error_label="signal viewer cloud fetch"),
        segment_window_start=start,
        segment_window_end=end,
    )
