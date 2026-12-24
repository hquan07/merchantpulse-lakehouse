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


if __name__ == "__main__":
    unittest.main()
