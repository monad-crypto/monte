from __future__ import annotations

from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest

from algo_trading.signal_sampling.signal_viewer_sim import (
    DEFAULT_CACHE_ROOT,
    build_simulation_viewer_request,
    focus_simulation_viewer_request,
    main,
    request_summary,
    simulation_action_rows,
    simulation_fill_rows,
    simulation_trace_cache_path,
)


class SignalViewerSimTests(unittest.TestCase):
    REPO_ROOT = Path(__file__).resolve().parents[1]
    SIM_RUN = REPO_ROOT / "tests/fixtures/simulations/kuru_monusdc_20260628"

    def test_build_request_infers_simulation_viewer_inputs(self) -> None:
        request = build_simulation_viewer_request(
            "kuru_monusdc_20260628",
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        self.assertEqual(request.run_dir, self.SIM_RUN)
        self.assertEqual(request.start, 1_782_658_800_000_000_000)
        self.assertEqual(request.end, 1_782_660_599_000_000_000)
        self.assertEqual(request.signal.id, "LinearCombination:1d31ebfac90b6b4e")
        self.assertEqual(request.traded_instrument, "KURU1.MONUSDC")
        self.assertEqual(
            request.viewer_instruments,
            (
                "KURU1.MONUSDC",
                "BINANCE.MONUSDTP",
                "BYBIT.MONUSDT",
                "BYBIT.MONUSDTP",
                "COINBASE.MONUSD",
            ),
        )
        self.assertEqual(
            request.actions_csv,
            self.SIM_RUN / "actions.csv",
        )
        self.assertEqual(
            request.market_data_root,
            self.REPO_ROOT / "tests/fixtures/market_data",
        )
        self.assertIsNone(request.binary_path)

    def test_request_accepts_instrument_override_and_printable_summary(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            viewer_instruments=["KURU1.MONUSDC", "COINBASE.MONUSD"],
            start="2026-06-28T15:00:30Z",
            end="2026-06-28T15:01:00Z",
            prefer_prebuilt_binary=False,
        )

        self.assertEqual(request.viewer_instruments, ("KURU1.MONUSDC", "COINBASE.MONUSD"))
        self.assertEqual(request.start, "2026-06-28T15:00:30Z")
        self.assertEqual(request.end, "2026-06-28T15:01:00Z")
        summary = request_summary(request)
        self.assertEqual(summary["signal_id"], "LinearCombination:1d31ebfac90b6b4e")
        self.assertEqual(
            summary["viewer_instruments"],
            ["KURU1.MONUSDC", "COINBASE.MONUSD"],
        )

    def test_cache_path_changes_with_viewer_inputs(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )
        smaller = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            viewer_instruments=["KURU1.MONUSDC"],
            prefer_prebuilt_binary=False,
        )

        cache_path = simulation_trace_cache_path(request, cache_root=DEFAULT_CACHE_ROOT)
        smaller_path = simulation_trace_cache_path(smaller, cache_root=DEFAULT_CACHE_ROOT)

        self.assertEqual(cache_path.parent, self.REPO_ROOT / DEFAULT_CACHE_ROOT)
        self.assertNotEqual(cache_path, smaller_path)
        self.assertTrue(cache_path.name.startswith("kuru_monusdc_20260628-"))
        self.assertTrue(cache_path.name.endswith(".trace.json"))

    def test_print_config_payload_is_json_serializable(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        json.dumps(request_summary(request), sort_keys=True)

    def test_build_request_prefers_release_signal_sampling_over_debug(self) -> None:
        with TemporaryDirectory() as root:
            repo_root = Path(root)
            release = repo_root / "target/release/signal_sampling"
            debug = repo_root / "target/debug/signal_sampling"
            release.parent.mkdir(parents=True)
            debug.parent.mkdir(parents=True)
            release.write_text("#!/bin/sh\n", encoding="utf-8")
            debug.write_text("#!/bin/sh\n", encoding="utf-8")

            request = build_simulation_viewer_request(
                self.SIM_RUN,
                repo_root=repo_root,
            )

        self.assertEqual(request.binary_path, release)

    def test_simulation_action_rows_list_actions_in_window(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        rows = simulation_action_rows(request, limit=2)

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["timestamp_ns"], 1_782_658_819_704_024_910)
        self.assertEqual(rows[0]["timestamp_iso"], "2026-06-28T15:00:19.704024910Z")
        self.assertEqual(rows[0]["internal_order_id"], "1")
        self.assertEqual(rows[0]["action_type"], "submit")
        self.assertEqual(rows[0]["trigger_type"], "market_data")
        self.assertEqual(rows[0]["side"], "buy")
        self.assertEqual(rows[1]["internal_order_id"], "2")
        self.assertEqual(rows[1]["side"], "sell")

    def test_simulation_fill_rows_skip_non_fill_responses(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        rows = simulation_fill_rows(request, limit=2)

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["timestamp_ns"], 1_782_658_895_000_000_000)
        self.assertEqual(rows[0]["timestamp_iso"], "2026-06-28T15:01:35.000000000Z")
        self.assertEqual(rows[0]["response_type"], "fill")
        self.assertEqual(rows[0]["internal_order_id"], "33")
        self.assertEqual(rows[0]["fill_id"], "sim-fill-1")
        # A simulated fill has no transaction behind it.
        self.assertEqual(rows[0]["transaction_hash"], "")
        self.assertEqual(rows[1]["internal_order_id"], "45")

    def test_list_fills_cli_prints_json_and_exits_without_server(self) -> None:
        buffer = StringIO()

        with redirect_stdout(buffer):
            exit_code = main(
                [
                    str(self.SIM_RUN),
                    "--list-fills",
                    "--list-limit",
                    "1",
                    "--list-json",
                    "--no-prebuilt-binary",
                ]
            )

        self.assertEqual(exit_code, 0)
        payload = json.loads(buffer.getvalue())
        self.assertEqual(len(payload["fills"]), 1)
        self.assertEqual(payload["fills"][0]["internal_order_id"], "33")
        self.assertNotIn("actions", payload)

    def test_focus_window_around_action_uses_original_start_as_warmup(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        focused = focus_simulation_viewer_request(
            request,
            around_action="1",
            before="500ms",
            after="1s",
        )

        self.assertEqual(focused.start, 1_782_658_819_204_024_910)
        self.assertEqual(focused.end, 1_782_658_820_704_024_910)
        self.assertEqual(focused.init, request.start)

    def test_focus_window_around_fill_reads_responses_csv(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        focused = focus_simulation_viewer_request(
            request,
            around_fill="33",
            before="1s",
            after="250ms",
        )

        self.assertEqual(focused.start, 1_782_658_894_000_000_000)
        self.assertEqual(focused.end, 1_782_658_895_250_000_000)
        self.assertEqual(focused.init, request.start)

    def _copied_run(self, root: Path, csvs: tuple[str, ...]) -> Path:
        """A copy of the fixture run, with every CSV on disk but a spec that
        names only ``csvs``, like a rerun into the directory of an earlier
        run that wrote more."""
        run = root / "run"
        shutil.copytree(self.SIM_RUN, run)
        spec_path = run / "simulation.json"
        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        spec["output"] = {f"{name}_csv": str(run / f"{name}.csv") for name in csvs}
        spec_path.write_text(json.dumps(spec), encoding="utf-8")
        return run

    def test_request_reads_only_the_csvs_the_run_names(self) -> None:
        with TemporaryDirectory() as root:
            run = self._copied_run(Path(root), ("actions", "fills"))
            request = build_simulation_viewer_request(
                run, repo_root=self.REPO_ROOT, prefer_prebuilt_binary=False
            )
            # The responses.csv beside the actions is not this run's.
            self.assertIsNone(request.responses_csv)
            self.assertEqual(request.fills_csv, run / "fills.csv")
            self.assertIsNone(request_summary(request)["responses_csv"])

        with TemporaryDirectory() as root:
            run = self._copied_run(Path(root), ("responses", "fills"))
            request = build_simulation_viewer_request(
                run, repo_root=self.REPO_ROOT, prefer_prebuilt_binary=False
            )
            # Without actions, responses still come from the file it names.
            self.assertIsNone(request.actions_csv)
            self.assertEqual(request.responses_csv, run / "responses.csv")
            self.assertEqual(request.fills_csv, run / "fills.csv")
            self.assertTrue(simulation_fill_rows(request))

    def test_focus_window_accepts_iso_timestamp(self) -> None:
        request = build_simulation_viewer_request(
            self.SIM_RUN,
            repo_root=self.REPO_ROOT,
            prefer_prebuilt_binary=False,
        )

        focused = focus_simulation_viewer_request(
            request,
            around="2026-06-28T15:00:30.123456789Z",
            before="100ms",
            after="100ms",
        )

        self.assertEqual(focused.start, 1_782_658_830_023_456_789)
        self.assertEqual(focused.end, 1_782_658_830_223_456_789)
        self.assertEqual(focused.init, request.start)


if __name__ == "__main__":
    unittest.main()
