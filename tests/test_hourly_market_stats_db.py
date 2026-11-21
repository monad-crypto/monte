from __future__ import annotations

from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from algo_trading.market_stats.hourly_market_stats_db import (
    EXPECTED_COLUMNS,
    build_upsert_script,
    libpq_env_from_database_url,
    quote_table_name,
    upsert_hourly_market_stats_csv,
    validate_csv_header,
)


class HourlyMarketStatsDbTests(unittest.TestCase):
    def test_build_upsert_script_creates_table_copies_csv_and_upserts(self) -> None:
        sql = build_upsert_script(
            csv_path="/tmp/hourly-market-stats-2026-06-21.csv",
            table_name="analytics.hourly_market_stats",
        )

        self.assertIn('CREATE TABLE IF NOT EXISTS "analytics"."hourly_market_stats"', sql)
        self.assertIn("PRIMARY KEY (instrument, date, hour)", sql)
        self.assertIn("\\copy hourly_market_stats_stage", sql)
        self.assertIn("FROM '/tmp/hourly-market-stats-2026-06-21.csv'", sql)
        self.assertIn('INSERT INTO "analytics"."hourly_market_stats"', sql)
        self.assertIn("ON CONFLICT (instrument, date, hour) DO UPDATE SET", sql)
        self.assertIn("updated_at = now()", sql)
        self.assertNotIn("DROP TABLE", sql)
        for size in (25000, 50000):
            self.assertIn(f'ALTER TABLE "analytics"."hourly_market_stats" ADD COLUMN IF NOT EXISTS spread_bps_{size} DOUBLE PRECISION', sql)
            self.assertIn(f"spread_bps_{size} = EXCLUDED.spread_bps_{size}", sql)

        replace_sql = build_upsert_script(
            csv_path="/tmp/hourly-market-stats-2026-06-21.csv",
            table_name="analytics.hourly_market_stats",
            replace_table=True,
        )
        self.assertIn('DROP TABLE IF EXISTS "analytics"."hourly_market_stats"', replace_sql)

    def test_quote_table_name_rejects_unsafe_identifiers(self) -> None:
        self.assertEqual(quote_table_name("hourly_market_stats"), '"hourly_market_stats"')
        self.assertEqual(
            quote_table_name("analytics.hourly_market_stats"),
            '"analytics"."hourly_market_stats"',
        )
        with self.assertRaisesRegex(ValueError, "invalid SQL identifier"):
            quote_table_name("analytics.hourly-market-stats")
        with self.assertRaisesRegex(ValueError, "TABLE or SCHEMA.TABLE"):
            quote_table_name("too.many.parts")

    def test_validate_csv_header_requires_expected_stats_columns(self) -> None:
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "stats.csv"
            path.write_text(",".join(EXPECTED_COLUMNS) + "\n", encoding="utf-8")

            validate_csv_header(path)

            path.write_text("instrument,date,hour\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "header mismatch"):
                validate_csv_header(path)

    def test_upsert_invokes_psql_without_database_url_in_argv(self) -> None:
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "stats.csv"
            path.write_text(
                ",".join(EXPECTED_COLUMNS)
                + "\n"
                + "KURU1.MONUSDC,2026-06-21,0,1,2,3,3,0,10,20,30,40,45,48,50,0.021,0.02,0.03,4,5\n",
                encoding="utf-8",
            )
            calls: list[tuple[list[str], dict[str, str]]] = []

            def fake_runner(
                argv: list[str],
                *,
                env: dict[str, str],
            ) -> subprocess.CompletedProcess[str]:
                calls.append((argv, env))
                script = Path(argv[-1]).read_text(encoding="utf-8")
                self.assertIn("KURU1.MONUSDC", path.read_text(encoding="utf-8"))
                self.assertIn("\\copy hourly_market_stats_stage", script)
                return subprocess.CompletedProcess(argv, 0, "", "")

            result = upsert_hourly_market_stats_csv(
                csv_path=path,
                database_url=(
                    "postgresql://user:p%40ss@example.neon.tech:5432/db"
                    "?sslmode=require&connect_timeout=10"
                ),
                table_name="hourly_market_stats",
                psql_bin="psql-test",
                runner=fake_runner,
            )

            self.assertEqual(result.returncode, 0)
            argv, env = calls[0]
            self.assertEqual(argv[:3], ["psql-test", "-v", "ON_ERROR_STOP=1"])
            self.assertNotIn("p%40ss", " ".join(argv))
            self.assertEqual(env["PGHOST"], "example.neon.tech")
            self.assertEqual(env["PGPORT"], "5432")
            self.assertEqual(env["PGUSER"], "user")
            self.assertEqual(env["PGPASSWORD"], "p@ss")
            self.assertEqual(env["PGDATABASE"], "db")
            self.assertEqual(env["PGSSLMODE"], "require")
            self.assertEqual(env["PGCONNECT_TIMEOUT"], "10")

    def test_libpq_env_falls_back_to_database_name(self) -> None:
        self.assertEqual(
            libpq_env_from_database_url("hourly_market_stats"),
            {"PGDATABASE": "hourly_market_stats"},
        )


if __name__ == "__main__":
    unittest.main()
