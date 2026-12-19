"""Exact minute aggregation, boundaries and late/refund/delete handling."""

import json
import unittest
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from code_etl.streaming.realtime import projection_rows


class RealtimeSeries(unittest.TestCase):
    def setUp(self):
        self.end = datetime(2026, 12, 16, 3, 0, 30, tzinfo=UTC)

    def event(self, seconds, amount="1.25", status="SUCCESS", **extra):
        return dict(
            op="c",
            txn_type="PAYMENT",
            status=status,
            amount=Decimal(amount),
            event_time=self.end + timedelta(seconds=seconds),
            **extra,
        )

    def rows(self, events):
        return projection_rows(events, self.end, self.end - timedelta(hours=1), self.end)

    def test_complete_zero_buckets_and_empty_summary(self):
        for row in self.rows([]):
            points = json.loads(row["series_json"])
            self.assertEqual(len(points), row["window_minutes"])
            self.assertEqual(row["transaction_count"], 0)
            self.assertTrue(all(p["amount_total"] == "0.00" for p in points))

    def test_inclusive_start_exclusive_end_and_exact_large_money(self):
        events = [
            self.event(-300, "9007199254740993.25"),
            self.event(-1, "2.25", "FAILED"),
            self.event(0),
            self.event(-301),
        ]
        row = self.rows(events)[0]
        points = json.loads(row["series_json"])
        self.assertEqual(row["transaction_count"], 2)
        self.assertEqual(row["amount_total"], Decimal("9007199254740995.50"))
        self.assertEqual(points[0]["amount_total"], "9007199254740993.25")
        self.assertEqual(points[-1]["failed_count"], 1)
        self.assertEqual(sum(Decimal(p["amount_total"]) for p in points), row["amount_total"])

    def test_refund_delete_late_and_rebuild_are_consistent(self):
        refund = self.event(-2)
        refund["txn_type"] = "REFUND"
        deleted = self.event(-3)
        deleted["op"] = "d"
        events = [self.event(-600), self.event(-1), refund, deleted]
        rows = self.rows(events)
        self.assertEqual([r["transaction_count"] for r in rows], [1, 2, 2])
        self.assertEqual(rows, self.rows(events))
        events[1]["amount"] = Decimal("9.25")
        events[1]["op"] = "u"
        self.assertEqual(self.rows(events)[0]["amount_total"], Decimal("9.25"))

    def test_driver_memory_bound(self):
        with self.assertRaises(ValueError):
            self.rows([self.event(-1)] * 501)


if __name__ == "__main__":
    unittest.main()
