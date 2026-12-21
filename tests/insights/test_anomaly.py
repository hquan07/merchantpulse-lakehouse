import unittest

from tools.insights.anomaly import signals


class AnomalyTests(unittest.TestCase):
    def row(self):
        return dict(
            merchant_id="M1",
            mcc_code="1",
            data_date="2026-11-30",
            eligibility="eligible",
            reference_support=4,
            revenue="1000000",
            revenue_baseline=10000000,
            revenue_mad=100000,
            txn_count=50,
            txn_count_baseline=52,
            txn_count_mad=5,
            failed_txn_count=2,
            failed_rate=2 / 52,
            failed_rate_baseline=0.03,
            failed_rate_mad=0.01,
            refund_amount_rate=0,
            refund_amount_rate_baseline=0,
            refund_amount_rate_mad=0,
            days_since_last_success=1,
            active_days_30d_prior=28,
        )

    def test_explained_revenue_drop(self):
        result = signals(self.row())
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["reason"], "REVENUE_DROP")
        self.assertEqual(result[0]["severity"], "high")
        self.assertEqual(result[0]["transaction_support"], 52)

    def test_missing_and_low_volume_suppressed(self):
        for status in ("missing", "low_volume", "insufficient_history"):
            row = self.row()
            row["eligibility"] = status
            self.assertEqual(signals(row), [])

    def test_mad_zero_fallback(self):
        row = self.row()
        row["revenue_mad"] = 0
        result = signals(row)
        self.assertEqual(result[0]["method"], "absolute_deviation_fallback")
        self.assertIsNone(result[0]["robust_z"])

    def test_small_rate_support(self):
        row = self.row()
        row.update(revenue="10000000", txn_count=1, failed_txn_count=2, failed_rate=2 / 3)
        self.assertNotIn("FAILED_RATE_SPIKE", [r["reason"] for r in signals(row)])


if __name__ == "__main__":
    unittest.main()
