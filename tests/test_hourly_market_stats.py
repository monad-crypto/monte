from __future__ import annotations

import contextlib
from datetime import date
import io
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from algo_trading.market_stats.hourly_market_stats import (
    MIDPOINT_EXPRESSION,
    SPREAD_EXPRESSION,
    MarketStatsColumns,
    aggregate_sampling_csv,
    arg_parser,
    compute_daily_hourly_market_stats,
    main,
    remote_hourly_market_stats_command,
    render_csv,
)


class HourlyMarketStatsTests(unittest.TestCase):
    def test_compute_daily_hourly_market_stats_runs_signal_sampling_and_aggregates_table(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake_signal_sampling = root / "fake_signal_sampling.py"
            sampled_spec = root / "sampled_spec.json"
            fake_signal_sampling.write_text(
                "\n".join(
                    [
                        "#!/usr/bin/env python3",
                        "import json",
                        "import pathlib",
                        "import sys",
                        "spec = json.loads(sys.stdin.read())",
                        f"pathlib.Path({str(sampled_spec)!r}).write_text(json.dumps(spec), encoding='utf-8')",
                        "out = pathlib.Path(spec['output_path'])",
                        "samplers = {s['type']: s['id'] for s in spec['samplers']}",
                        "sampling = spec['output_signals']",
                        "mid, bbo, s100, s1000, s10000, s25000, s50000, s100000, packets, updates = sampling[3:13]",
                        "header = f\"timestamp,{samplers['BookSampler']},{samplers['TradeSampler']},{samplers['ClockSampler']},trade_side,trade_quantity,trade_price,{mid},{bbo},{s100},{s1000},{s10000},{s25000},{s50000},{s100000},{packets},{updates}\"",
                        "out.write_text('\\n'.join([",
                        "  header,",
                        "  '1782000001000000000,1,0,1,0,0,0,2.0,0.001,0.002,0.003,0.004,0.0045,0.0048,0.005,1,1',",
                        "  '1782000061000000000,1,1,1,1,2,3,2.1,0.003,0.004,0.005,0.006,0.0065,0.0068,0.007,2,3',",
                        "  '1782000061000000000,1,1,0,-1,1.5,4,,,,,,,,,5,8',",
                        "  '1782003601000000000,1,0,1,0,0,0,5.0,0.020,0.030,0.040,0.050,0.055,0.058,0.060,7,10',",
                        "]) + '\\n', encoding='utf-8')",
                    ]
                ),
                encoding="utf-8",
            )
            fake_signal_sampling.chmod(0o755)

            result = compute_daily_hourly_market_stats(
                day=date(2026, 6, 21),
                instruments=["KURU1.MONUSDC"],
                market_data_root=root / "market_data",
                catalog_root=root / "catalog",
                signal_sampling_binary_path=fake_signal_sampling,
            )

            spec = json.loads(sampled_spec.read_text(encoding="utf-8"))
            # Every trade must be sampled, including trades sharing a packet.
            trade_sampler = next(
                s for s in spec["samplers"] if s["type"] == "TradeSampler"
            )
            self.assertTrue(trade_sampler["intra_packet"])
            self.assertEqual(spec["start_ts"], 1782000000000000000)
            self.assertEqual(spec["end_ts"], 1782086400000000000)
            self.assertEqual(
                [sampler["type"] for sampler in spec["samplers"]],
                ["BookSampler", "TradeSampler", "ClockSampler"],
            )
            self.assertIn("MarketDataCounter", [signal["type"] for signal in spec["signals"]])
            counters = [
                signal for signal in spec["signals"] if signal["type"] == "MarketDataCounter"
            ]
            self.assertEqual([signal["mode"] for signal in counters], ["packets", "updates"])
            price_for_notional = [
                signal for signal in spec["signals"] if signal["type"] == "PriceForNotional"
            ]
            self.assertEqual(
                [signal["metric"] for signal in price_for_notional],
                ["bid"] * 6 + ["ask"] * 6,
            )
            self.assertEqual(
                [signal["target_notional"] for signal in price_for_notional],
                [100, 1000, 10000, 25000, 50000, 100000] * 2,
            )
            self.assertTrue(
                all(signal["invalid_if_out_of_size"] for signal in price_for_notional)
            )
            expressions = [
                signal for signal in spec["signals"] if signal["type"] == "Expression"
            ]
            self.assertEqual(
                [signal["expression"] for signal in expressions],
                [
                    MIDPOINT_EXPRESSION,
                    SPREAD_EXPRESSION,
                    SPREAD_EXPRESSION,
                    SPREAD_EXPRESSION,
                    SPREAD_EXPRESSION,
                    SPREAD_EXPRESSION,
                    SPREAD_EXPRESSION,
                    SPREAD_EXPRESSION,
                ],
            )

            self.assertEqual(len(result.rows), 24)
            first = result.rows[0]
            self.assertEqual(first.instrument, "KURU1.MONUSDC")
            self.assertEqual(first.date, date(2026, 6, 21))
            self.assertEqual(first.hour, 0)
            self.assertEqual(first.trade_count, 2)
            self.assertEqual(first.base_volume, 3.5)
            self.assertEqual(first.notional, 12.0)
            self.assertEqual(first.buy_notional, 6.0)
            self.assertEqual(first.sell_notional, 6.0)
            self.assertAlmostEqual(first.avg_bbo_spread_bps or 0.0, 20.0)
            self.assertAlmostEqual(first.spread_bps_100 or 0.0, 30.0)
            self.assertAlmostEqual(first.spread_bps_1000 or 0.0, 40.0)
            self.assertAlmostEqual(first.spread_bps_10000 or 0.0, 50.0)
            self.assertAlmostEqual(first.spread_bps_25000 or 0.0, 55.0)
            self.assertAlmostEqual(first.spread_bps_50000 or 0.0, 58.0)
            self.assertAlmostEqual(first.spread_bps_100000 or 0.0, 60.0)
            self.assertEqual(first.start_price, 2.0)
            self.assertEqual(first.min_trade_price, 3.0)
            self.assertEqual(first.max_trade_price, 4.0)
            self.assertEqual(first.packet_count, 5)
            self.assertEqual(first.update_count, 8)

            second = result.rows[1]
            self.assertEqual(second.trade_count, 0)
            self.assertAlmostEqual(second.avg_bbo_spread_bps or 0.0, 200.0)
            self.assertAlmostEqual(second.spread_bps_100 or 0.0, 300.0)
            self.assertAlmostEqual(second.spread_bps_1000 or 0.0, 400.0)
            self.assertAlmostEqual(second.spread_bps_10000 or 0.0, 500.0)
            self.assertAlmostEqual(second.spread_bps_100000 or 0.0, 600.0)
            self.assertEqual(second.start_price, 5.0)
            self.assertEqual(second.packet_count, 2)
            self.assertEqual(second.update_count, 2)

    def _write_signal_sampling_failing_for(self, root: Path, failing: str) -> Path:
        """A fake signal_sampling that rejects `failing` and writes one hour otherwise."""
        fake = root / "fake_signal_sampling.py"
        fake.write_text(
            "\n".join(
                [
                    "#!/usr/bin/env python3",
                    "import json, pathlib, sys",
                    "spec = json.loads(sys.stdin.read())",
                    f"if spec['feeds'][0]['instrument'] == {failing!r}:",
                    "    print('Error: failed to open replay-view/x/1783185300000000000.avro', file=sys.stderr)",
                    "    print('Caused by: Failed to read header', file=sys.stderr)",
                    "    sys.exit(1)",
                    "out = pathlib.Path(spec['output_path'])",
                    "samplers = {s['type']: s['id'] for s in spec['samplers']}",
                    "sampling = spec['output_signals']",
                    "packets, updates = sampling[11:13]",
                    "header = f\"timestamp,{samplers['TradeSampler']},trade_side,trade_quantity,trade_price,{packets},{updates}\"",
                    "out.write_text(header + '\\n1782000061000000000,1,1,2,3,1,1\\n', encoding='utf-8')",
                ]
            ),
            encoding="utf-8",
        )
        fake.chmod(0o755)
        return fake

    def test_keep_going_skips_a_failed_instrument_and_keeps_the_rest(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake = self._write_signal_sampling_failing_for(root, "BYBIT.BTCUSDT")

            result = compute_daily_hourly_market_stats(
                day=date(2026, 6, 21),
                instruments=["BYBIT.BTCUSDT", "KURU1.MONUSDC"],
                market_data_root=root / "market_data",
                catalog_root=root / "catalog",
                signal_sampling_binary_path=fake,
                keep_going=True,
            )

            self.assertEqual({row.instrument for row in result.rows}, {"KURU1.MONUSDC"})
            self.assertEqual(len(result.rows), 24)
            self.assertEqual(result.rows[0].trade_count, 1)
            self.assertEqual([f.instrument for f in result.failures], ["BYBIT.BTCUSDT"])
            # The stderr naming the rejected file is what makes a failure fixable.
            self.assertIn("1783185300000000000.avro", result.failures[0].error)
            self.assertIn("Failed to read header", result.failures[0].error)

    def test_each_sample_table_is_deleted_before_the_next_instrument_runs(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            seen = root / "seen.jsonl"
            fake = root / "fake_signal_sampling.py"
            fake.write_text(
                "\n".join(
                    [
                        "#!/usr/bin/env python3",
                        "import json, os, pathlib, sys",
                        "spec = json.loads(sys.stdin.read())",
                        "out = pathlib.Path(spec['output_path'])",
                        f"with open({str(seen)!r}, 'a', encoding='utf-8') as log:",
                        "    log.write(json.dumps(sorted(os.listdir(out.parent))) + '\\n')",
                        "if spec['feeds'][0]['instrument'] == 'BYBIT.BTCUSDT':",
                        "    out.write_text('partial', encoding='utf-8')",
                        "    sys.exit(1)",
                        "samplers = {s['type']: s['id'] for s in spec['samplers']}",
                        "packets, updates = spec['output_signals'][11:13]",
                        "header = f\"timestamp,{samplers['TradeSampler']},trade_side,trade_quantity,trade_price,{packets},{updates}\"",
                        "out.write_text(header + '\\n1782000061000000000,1,1,2,3,1,1\\n', encoding='utf-8')",
                    ]
                ),
                encoding="utf-8",
            )
            fake.chmod(0o755)

            result = compute_daily_hourly_market_stats(
                day=date(2026, 6, 21),
                instruments=["BINANCE.BTCUSDT", "BYBIT.BTCUSDT", "KURU1.MONUSDC"],
                market_data_root=root / "market_data",
                catalog_root=root / "catalog",
                signal_sampling_binary_path=fake,
                keep_going=True,
            )

            self.assertEqual(
                {row.instrument for row in result.rows}, {"BINANCE.BTCUSDT", "KURU1.MONUSDC"}
            )
            # Neither a finished table nor a failed run's partial one is left behind.
            listings = [json.loads(line) for line in seen.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(listings, [[], [], []])

    def test_without_keep_going_a_failed_instrument_aborts_the_day(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake = self._write_signal_sampling_failing_for(root, "BYBIT.BTCUSDT")

            with self.assertRaises(subprocess.CalledProcessError):
                compute_daily_hourly_market_stats(
                    day=date(2026, 6, 21),
                    instruments=["BYBIT.BTCUSDT", "KURU1.MONUSDC"],
                    market_data_root=root / "market_data",
                    catalog_root=root / "catalog",
                    signal_sampling_binary_path=fake,
                )

    def test_main_writes_computed_rows_and_exits_nonzero_on_a_skip(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake = self._write_signal_sampling_failing_for(root, "BYBIT.BTCUSDT")
            output = root / "stats.csv"
            stderr = io.StringIO()

            with contextlib.redirect_stderr(stderr):
                rc = main(
                    [
                        "--date",
                        "2026-06-21",
                        "--instrument",
                        "BYBIT.BTCUSDT",
                        "--instrument",
                        "KURU1.MONUSDC",
                        "--market-data-root",
                        str(root / "market_data"),
                        "--catalog-root",
                        str(root / "catalog"),
                        "--signal-sampling-binary",
                        str(fake),
                        "--format",
                        "csv",
                        "--keep-going",
                        "--output",
                        str(output),
                    ]
                )

            self.assertEqual(rc, 1)
            lines = output.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 25)
            self.assertTrue(all(line.startswith("KURU1.MONUSDC,") for line in lines[1:]))
            self.assertIn("skipped BYBIT.BTCUSDT", stderr.getvalue())
            self.assertIn("Failed to read header", stderr.getvalue())

    def test_main_reports_signal_sampling_stderr_when_it_aborts(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake = self._write_signal_sampling_failing_for(root, "BYBIT.BTCUSDT")
            stderr = io.StringIO()

            with contextlib.redirect_stderr(stderr):
                rc = main(
                    [
                        "--date",
                        "2026-06-21",
                        "--instrument",
                        "BYBIT.BTCUSDT",
                        "--market-data-root",
                        str(root / "market_data"),
                        "--catalog-root",
                        str(root / "catalog"),
                        "--signal-sampling-binary",
                        str(fake),
                        "--output",
                        str(root / "stats.json"),
                    ]
                )

            self.assertEqual(rc, 1)
            self.assertFalse((root / "stats.json").exists())
            self.assertIn("Failed to read header", stderr.getvalue())

    def test_aggregate_sampling_csv_handles_empty_hours_and_invalid_samples(self) -> None:
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "samples.csv"
            columns = MarketStatsColumns(
                trade_sampler="TradeSampler:any",
                clock_sampler="ClockSampler:any",
                bbo_midpoint="Expression:mid",
                bbo_spread="Expression:bbo",
                notional_spreads={
                    100: "Expression:s100",
                    1000: "Expression:s1000",
                    10000: "Expression:s10000",
                    25000: "Expression:s25000",
                    50000: "Expression:s50000",
                    100000: "Expression:s100000",
                },
                packet_counter="MarketDataCounter:packets",
                update_counter="MarketDataCounter:updates",
            )
            path.write_text(
                "\n".join(
                    [
                        "timestamp,TradeSampler:any,ClockSampler:any,trade_side,trade_quantity,trade_price,Expression:mid,Expression:bbo,Expression:s100,Expression:s1000,Expression:s10000,Expression:s25000,Expression:s50000,Expression:s100000,MarketDataCounter:packets,MarketDataCounter:updates",
                        # A trade sampler can fire with an empty trade impulse.
                        "1782000001000000000,1,1,-1,0,0,0.020,,0.004,0.005,0.006,0.0065,0.0068,0.007,1,2",
                        "1782003601000000000,0,1,0,0,0,0.030,0.010,,,,,,,3,4",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            rows = aggregate_sampling_csv(
                path,
                instrument="KURU1.MONUSDC",
                day=date(2026, 6, 21),
                start_ns=1782000000000000000,
                columns=columns,
            )

            self.assertEqual(rows[0].trade_count, 0)
            self.assertIsNone(rows[0].min_trade_price)
            self.assertIsNone(rows[0].max_trade_price)
            self.assertIsNone(rows[0].avg_bbo_spread_bps)
            self.assertEqual(rows[0].spread_bps_100, 40.0)
            self.assertEqual(rows[0].spread_bps_1000, 50.0)
            self.assertEqual(rows[0].spread_bps_10000, 60.0)
            self.assertEqual(rows[0].spread_bps_100000, 70.0)
            self.assertEqual(rows[0].start_price, 0.02)
            self.assertEqual(rows[0].packet_count, 1)
            self.assertEqual(rows[0].update_count, 2)
            self.assertEqual(rows[1].avg_bbo_spread_bps, 100.0)
            self.assertIsNone(rows[1].spread_bps_100)
            self.assertIsNone(rows[1].spread_bps_1000)
            self.assertIsNone(rows[1].spread_bps_10000)
            self.assertIsNone(rows[1].spread_bps_25000)
            self.assertIsNone(rows[1].spread_bps_50000)
            self.assertIsNone(rows[1].spread_bps_100000)
            self.assertEqual(rows[1].start_price, 0.03)
            self.assertEqual(rows[1].packet_count, 2)
            self.assertEqual(rows[1].update_count, 2)

    def test_rendering_uses_requested_columns_and_rounding(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake_signal_sampling = root / "fake_signal_sampling.py"
            fake_signal_sampling.write_text(
                "\n".join(
                    [
                        "#!/usr/bin/env python3",
                        "import json",
                        "import pathlib",
                        "import sys",
                        "spec = json.loads(sys.stdin.read())",
                        "out = pathlib.Path(spec['output_path'])",
                        "samplers = {s['type']: s['id'] for s in spec['samplers']}",
                        "sampling = spec['output_signals']",
                        "header = f\"timestamp,{samplers['BookSampler']},{samplers['TradeSampler']},{samplers['ClockSampler']},trade_side,trade_quantity,trade_price,{sampling[3]},{sampling[4]},{sampling[5]},{sampling[6]},{sampling[7]},{sampling[8]},{sampling[9]},{sampling[10]},{sampling[11]},{sampling[12]}\"",
                        "out.write_text('\\n'.join([",
                        "  header,",
                        "  '1782000001000000000,1,1,1,1,2.4,3.51,0.020,0.001234567,0.002345678,0.003456789,0.004567891,0.004987654,0.005432198,0.005678912,1,2',",
                        "]) + '\\n', encoding='utf-8')",
                    ]
                ),
                encoding="utf-8",
            )
            fake_signal_sampling.chmod(0o755)

            result = compute_daily_hourly_market_stats(
                day=date(2026, 6, 21),
                instruments=["COINBASE.MONUSD"],
                market_data_root=root / "market_data",
                signal_sampling_binary_path=fake_signal_sampling,
            )

            text = render_csv(
                result,
                volume_decimals=0,
                spread_decimals=4,
                bps_decimals=2,
                price_decimals=3,
            )
            self.assertTrue(
                text.startswith(
                    "instrument,date,hour,trade_count,base_volume,notional,buy_notional,sell_notional,avg_bbo_spread_bps,spread_bps_100,spread_bps_1000,spread_bps_10000,spread_bps_25000,spread_bps_50000,spread_bps_100000,start_price,min_trade_price,max_trade_price,packet_count,update_count\n"
                )
            )
            self.assertIn(
                "COINBASE.MONUSD,2026-06-21,0,1,2,8,8,0,12.35,23.46,34.57,45.68,49.88,54.32,56.79,0.020,3.510,3.510,1,2",
                text,
            )

    def test_remote_command_runs_hourly_market_stats_on_ssh_host(self) -> None:
        args = arg_parser().parse_args(
            [
                "--remote-host",
                "hetzner",
                "--date",
                "2026-06-21",
                "--instrument",
                "KURU1.MONUSDC",
                "--format",
                "csv",
            ]
        )

        command = remote_hourly_market_stats_command(args, date(2026, 6, 21))

        self.assertEqual(command[:2], ["ssh", "hetzner"])
        remote = command[-1]
        self.assertIn("cd /srv/algo-mm", remote)
        self.assertIn("PYTHONPATH=src python3 scripts/market_data/hourly_market_stats.py", remote)
        self.assertIn("--market-data-root /data/market_data", remote)
        self.assertIn("--catalog-root /data/algo-mm-catalog", remote)
        self.assertIn("--signal-sampling-binary target/release/signal_sampling", remote)
        self.assertIn("--instrument KURU1.MONUSDC", remote)
        self.assertIn("--format csv", remote)
        self.assertNotIn("--keep-going", remote)

    def test_remote_command_forwards_keep_going(self) -> None:
        args = arg_parser().parse_args(
            ["--remote-host", "hetzner", "--date", "2026-06-21", "--keep-going"]
        )

        command = remote_hourly_market_stats_command(args, date(2026, 6, 21))

        self.assertIn("--keep-going", command[-1])


if __name__ == "__main__":
    unittest.main()
