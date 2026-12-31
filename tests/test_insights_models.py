"""Run with the isolated ML Python environment."""

import importlib.util
import unittest
from datetime import date, timedelta
from unittest.mock import patch

if importlib.util.find_spec("numpy") is None:
    raise unittest.SkipTest("Run model tests with the isolated ML environment")
import numpy as np

from tools.insights import forecast
from tools.insights.autoencoder import fit
from tools.insights.forecast import errors, evaluate_series, predict


class ForecastTests(unittest.TestCase):
    def test_cluster_profile_excludes_missing_without_removing_real_zero(self):
        from tools.insights.models import raw_profile

        self.assertEqual(raw_profile([0, None, 4]), dict(median=2, q1=1, q3=3, support=2))
        self.assertEqual(raw_profile([None]), dict(median=None, q1=None, q3=None, support=0))

    def test_seasonal_naive_uses_only_past(self):
        values = np.arange(28, dtype=float)
        np.testing.assert_array_equal(predict(values, "seasonal_naive"), values[-7:])
        self.assertIsNone(errors(np.zeros(7), np.ones(7))["wape"])

    def test_trains_on_the_days_of_the_run_only(self):
        manifest = dict(
            source_snapshots={"gold.rpt_store_daily": [dict(snapshot_id="7")]},
            data_start="2026-10-01",
            data_end="2026-11-30",
        )
        with patch.object(forecast, "stream_query", return_value=[]) as query:
            forecast.run(manifest)
        self.assertIn("txn_date BETWEEN DATE '2026-10-01' AND DATE '2026-11-30'", query.call_args.args[0])

    def test_exact_weekly_series(self):
        values = np.tile([10, 20, 30, 40, 50, 60, 70], 9)[:61]
        dates = [str(date(2026, 10, 1) + timedelta(days=i)) for i in range(61)]
        result = evaluate_series(values, dates)
        self.assertEqual(result["holdout"]["seasonal_naive"]["mae"], 0)
        self.assertEqual(len(result["forecast"]), 7)
        self.assertEqual(result["selected"], "seasonal_naive")

    def test_autoencoder_restores_best_validation_epoch(self):
        rng = np.random.default_rng(42)
        train = rng.normal(size=(200, 6))
        validation = rng.normal(size=(50, 6))
        model, report = fit(train, validation, max_epochs=10, patience=3)
        error = np.mean((model.predict(validation) - validation) ** 2)
        self.assertAlmostEqual(error, report["best_validation_loss"])
        self.assertFalse(report["holdout_used_for_training"])


if __name__ == "__main__":
    unittest.main()
