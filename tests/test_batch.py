"""Tests for batch."""

import os
import unittest
from datetime import date
from unittest.mock import patch

from code_etl.shared.spark.base_job import BaseJob, JobContext
from code_etl.shared.spark.overwrite import scope_predicate
from code_etl.shared.utils.dates import date_params, recalc_days
from code_etl.shared.utils.sql_renderer import render_sql
from code_etl.shared.utils.yaml_loader import load_job_specs, topo_sort


class Contracts(unittest.TestCase):
    def test_all_batch_configs_render(self):
        with patch.dict(os.environ, {"PII_HASH_SALT": "test-only-salt"}):
            for spec in topo_sort(load_job_specs("bronze,silver,gold")):
                for key in ["sql"]:
                    if key in spec.raw:
                        job = BaseJob(spec, JobContext(None, date(2026, 11, 30), False, "test"))
                        sql = job.render(spec.raw[key])
                        self.assertNotIn("test-only-salt", sql)
                        self.assertNotIn("${env:", sql)

    def test_partition_boundary(self):
        day = date(2026, 12, 1)
        scope = scope_predicate("periods", day, recalc_days("periods", day, {"lookback_days": 1}))
        self.assertIn("DATE '2026-11-30'", scope)
        self.assertIn("DATE '2026-11-01'", scope)
        self.assertIn("DATE '2026-12-01'", scope)
        self.assertNotIn("DATE '2026-10-01'", scope)

    def test_late_day_extends_only_the_affected_days_and_following_periods(self):
        day, late = date(2026, 12, 9), date(2026, 11, 25)
        normal = [date(2026, 12, 8), day]
        self.assertEqual(recalc_days("daily", day, {"lookback_days": 1}), normal)
        self.assertEqual(recalc_days("daily", day, {"lookback_days": 1}, [late]), [late, *normal])
        self.assertEqual(
            recalc_days("periods", day, {"lookback_days": 1}, [late]),
            [late, date(2026, 11, 26), date(2026, 12, 1), date(2026, 12, 2), *normal],
        )
        self.assertEqual(recalc_days("previous_day", day, date_params(day)), [date(2026, 12, 8)])
        # A following period that has not started yet is never written.
        self.assertNotIn(date(2027, 1, 1), recalc_days("periods", day, {}, [date(2026, 12, 6)]))

    def test_bounded_window_refuses_large_or_reversed_ranges(self):
        from code_etl.ops.batch_window import bounded_days

        with self.assertRaises(ValueError):
            bounded_days(date(2026, 11, 1), date(2026, 11, 30))
        with self.assertRaises(ValueError):
            bounded_days(date(2026, 11, 30), date(2026, 11, 29))
        self.assertEqual(len(bounded_days(date(2026, 11, 29), date(2026, 11, 30))), 2)

    def test_decimal_comparison_preserves_keys(self):
        from decimal import Decimal

        from code_etl.ops.validate_batch import norm

        self.assertEqual(norm(Decimal("0")), norm("0.00"))
        self.assertEqual(norm(Decimal("1000.00")), norm("1000.00"))
        self.assertEqual(norm("0001"), "0001")

    def test_landing_retry_does_not_require_sftp(self):
        import importlib.util
        from pathlib import Path
        from unittest.mock import Mock

        path = Path(__file__).resolve().parents[1] / "airflow/plugins/sftp_fetch.py"
        spec = importlib.util.spec_from_file_location("fixture_sftp_fetch", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with (
            patch.dict(os.environ, {"MINIO_LANDING_BUCKET": "landing"}),
            patch.object(module, "_s3", return_value=Mock()),
            patch.object(module, "_exists", return_value=True),
            patch("paramiko.Transport", side_effect=AssertionError("SFTP should not be contacted")),
        ):
            self.assertEqual(len(module.fetch_to_landing("2026-11-30")), 2)

    def test_missing_salt_refused(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(RuntimeError):
                render_sql("{{ owner_key(owner_phone) }}")


class GrainCounts(unittest.TestCase):
    """The key check covers whole tables, so what it holds in memory must not grow with every loaded day."""

    def setUp(self):
        import sqlite3
        import zlib

        from code_etl.ops import validate_batch

        self.module = validate_batch
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.create_function("to_utf8", 1, lambda text: None if text is None else text.encode())
        self.db.create_function("crc32", 1, lambda raw: None if raw is None else zlib.crc32(raw))
        self.db.create_function("mod", 2, lambda value, by: None if value is None else value % by)
        self.db.execute("CREATE TABLE t(txn_id, cob_dt)")
        self.queries = []

    def query(self, sql):
        self.queries.append(sql)
        return self.db.execute(sql).fetchall()

    def grain(self, rows, limit):
        self.db.executemany("INSERT INTO t VALUES (?,?)", rows)
        with patch.object(self.module, "KEYS_PER_QUERY", limit):
            return self.module.grain_counts(self, "t", ["txn_id", "cob_dt"])

    def test_split_counts_equal_one_whole_count(self):
        rows = [(f"T{i}", f"2026-01-{i % 28 + 1:02d}") for i in range(1000)]
        rows += [rows[5], rows[5], rows[900], (None, "2026-01-01"), (None, "2026-01-01"), ("T1", None)]
        self.assertEqual(self.grain(rows, 100), (1006, 1002, 3))

    def test_no_query_holds_more_keys_than_the_limit_allows(self):
        rows = [(f"T{i}", "2026-01-01") for i in range(5000)]
        self.assertEqual(self.grain(rows, 500), (5000, 5000, 0))
        # Keys are unique here, so each distinct count is the number of keys that query held.
        largest = max(self.db.execute(sql).fetchone()[0] for sql in self.queries if "DISTINCT" in sql)
        # Hash buckets are not perfectly even.
        self.assertLess(largest, 500 * 1.3)

    def test_small_and_empty_tables_need_one_distinct_query(self):
        self.assertEqual(self.grain([], 500), (0, 0, 0))
        self.queries.clear()
        self.assertEqual(self.grain([("T1", "2026-01-01"), ("T1", "2026-01-01")], 500), (2, 1, 0))
        self.assertEqual(sum("DISTINCT" in sql for sql in self.queries), 1)


if __name__ == "__main__":
    unittest.main()
