import unittest
from datetime import date, timedelta

from tools.insights.features import build_features


def fixture(days=36):
    return [
        dict(
            merchant_id="M1",
            data_date=str(date(2026, 10, 1) + timedelta(days=i)),
            mcc_code="1",
            status="ACTIVE",
            onboard_date="2024-01-01",
            revenue="100.00",
            refund_amount="200.00",
            txn_count=10,
            failed_txn_count=2,
            refund_count=1,
            pos_txn_count=7,
            qr_txn_count=3,
        )
        for i in range(days)
    ]


class FeatureTests(unittest.TestCase):
    def test_causal_reference(self):
        rows = fixture()
        complete = {r["data_date"] for r in rows}
        first = list(build_features(rows, complete))
        rows[-1]["revenue"] = "999999.00"
        second = list(build_features(rows, complete))
        self.assertEqual(first[:-1], second[:-1])
        self.assertEqual(second[-1]["revenue_baseline"], 100)
        self.assertEqual(second[-1]["reference_support"], 4)
        self.assertEqual(second[-1]["revenue_30d_prior"], "3000.00")
        self.assertEqual(second[-1]["eligibility"], "eligible")

    def test_missing_is_not_zero(self):
        rows = fixture()
        rows[15]["revenue"] = None
        complete = {r["data_date"] for r in rows} - {rows[15]["data_date"]}
        output = list(build_features(rows, complete))
        self.assertIsNone(output[15]["revenue"])
        self.assertEqual(output[15]["eligibility"], "missing")
        self.assertEqual(output[28]["eligibility"], "insufficient_history")
        rows[15]["txn_count"] = None
        output = list(build_features(rows, {r["data_date"] for r in rows}))
        self.assertEqual(output[15]["txn_count"], 0)

    def test_rates_and_zero_denominators(self):
        rows = fixture(2)
        for name in ("txn_count", "failed_txn_count", "pos_txn_count", "qr_txn_count"):
            rows[1][name] = 0
        rows[1]["revenue"] = "0"
        output = list(build_features(rows, {r["data_date"] for r in rows}))
        self.assertAlmostEqual(output[0]["failed_rate"], 2 / 12)
        self.assertEqual(output[0]["refund_amount_rate"], 2)
        self.assertIsNone(output[1]["failed_rate"])
        self.assertIsNone(output[1]["refund_amount_rate"])
        self.assertEqual(output[1]["days_since_last_success"], 1)

    def test_inactive_merchant_excluded(self):
        rows = fixture()
        rows[-1]["status"] = "CLOSED"
        output = list(build_features(rows, {r["data_date"] for r in rows}))
        self.assertEqual(output[-1]["eligibility"], "inactive")

    def test_duplicate_rejected(self):
        rows = fixture(1) * 2
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            list(build_features(rows, {rows[0]["data_date"]}))


if __name__ == "__main__":
    unittest.main()
