"""Revenue semantics and scoped merchant/store reports from projected CDC aggregates."""

import json
import unittest
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch

from code_etl.streaming.analytics import analytics_json
from code_etl.streaming.realtime import projection_rows
from dashboard.analytics import report
from dashboard.app import app


class CdcBusinessAnalytics(unittest.TestCase):
    def setUp(self):
        self.end = datetime.now(UTC) - timedelta(seconds=1)

        def event(merchant, store, amount, status="SUCCESS", kind="PAYMENT", channel="QR", op="c", seconds=-1):
            return dict(
                merchant_id=merchant,
                store_id=store,
                amount=Decimal(amount),
                status=status,
                txn_type=kind,
                channel=channel,
                op=op,
                event_time=self.end + timedelta(seconds=seconds),
            )

        self.events = [
            event("A", "S1", "10.25"),
            event("A", "S1", "3.25", "FAILED"),
            event("B", "S2", "4.25", channel="POS"),
            event("A", "S1", "2.25", kind="REFUND"),
            event("A", "S1", "99.00", op="d"),
            event("A", "S1", "50.00", seconds=-3600),
        ]
        self.row = projection_rows(self.events, self.end, self.end - timedelta(hours=1), self.end)[0]
        self.row["analytics_json"] = analytics_json(self.events, 5, self.end)
        self.raw = dict(
            success_count=self.row["success_count"],
            failed_count=self.row["failed_count"],
            amount_total=self.row["amount_total"],
        )

    def get(self, filters=None):
        return report(self.row["analytics_json"], 5, self.end, self.raw, filters or {})

    def test_success_payment_revenue_failed_amount_excluded_and_refund_subtracted(self):
        data = self.get()
        summary = data["summary"]
        self.assertEqual(summary["revenue"], "14.50")
        self.assertEqual(summary["net_revenue"], "12.25")
        self.assertEqual(summary["payment_amount"], "17.75")
        self.assertEqual(summary["txn_count"], 2)
        self.assertEqual(summary["failed_txn_count"], 1)
        self.assertEqual(summary["pos_txn_count"], 1)
        self.assertEqual(summary["qr_txn_count"], 1)
        self.assertEqual(summary["avg_ticket"], "7.25")
        self.assertEqual(sum(Decimal(p["revenue"]) for p in data["chart"]), Decimal("14.50"))

    def test_merchant_and_store_filters_share_same_scoped_summary_series_and_rows(self):
        data = self.get({"merchant_id": "A"})
        self.assertEqual(data["summary"]["revenue"], "10.25")
        self.assertEqual(data["summary"]["net_revenue"], "8.00")
        self.assertEqual(data["summary"]["merchants"], 1)
        self.assertEqual([r["merchant_id"] for r in data["merchants"]], ["A"])
        self.assertEqual(sum(p["txn_count"] for p in data["chart"]), 1)
        self.assertEqual(self.get({"store_id": "S2"})["summary"]["revenue"], "4.25")
        self.assertEqual(len(data["metadata"]), 2)

    def test_unknown_merchant_is_verified_empty_with_null_ratios(self):
        data = self.get({"merchant_id": "MISSING"})
        self.assertEqual(data["summary"]["revenue"], "0.00")
        self.assertIsNone(data["summary"]["success_rate"])
        self.assertIsNone(data["summary"]["avg_ticket"])
        self.assertEqual(data["merchants"], [])

    def test_corrupted_group_control_cannot_be_used(self):
        raw = json.loads(self.row["analytics_json"])
        raw["buckets"][0]["revenue"] = "0.00"
        with self.assertRaises(ValueError):
            report(json.dumps(raw), 5, self.end, self.raw, {})

    def test_exact_large_money_survives_grouping(self):
        self.events[0]["amount"] = Decimal("9007199254740993.25")
        raw = projection_rows(self.events, self.end, self.end - timedelta(hours=1), self.end)[0]
        body = report(
            analytics_json(self.events, 5, self.end),
            5,
            self.end,
            dict(
                success_count=raw["success_count"], failed_count=raw["failed_count"], amount_total=raw["amount_total"]
            ),
            {},
        )
        self.assertEqual(body["summary"]["revenue"], "9007199254740997.50")

    def test_endpoint_is_one_bounded_projection_query_and_rejects_sql_filters(self):
        client = app.test_client()
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180"}),
            patch("dashboard.app.trino.query", return_value=[self.row]) as query,
        ):
            response = client.get("/api/dashboard/realtime/analytics?window_minutes=5&merchant_id=A")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["summary"]["revenue"], "10.25")
        self.assertEqual(query.call_count, 1)
        self.assertIn("analytics_json", query.call_args.args[0])
        self.assertNotIn("silver", query.call_args.args[0])
        for suffix in ["window_minutes=90", "merchant_id=x%27OR1=1", "merchant_id=A&merchant_id=B", "sql=SELECT"]:
            self.assertEqual(client.get("/api/dashboard/realtime/analytics?" + suffix).status_code, 400)

    def test_missing_analytics_never_turns_into_zero_revenue(self):
        self.row["analytics_json"] = None
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180"}),
            patch("dashboard.app.trino.query", return_value=[self.row]),
        ):
            body = app.test_client().get("/api/dashboard/realtime/analytics?window_minutes=5").get_json()
        self.assertEqual(body["status"], "unavailable")
        self.assertIsNone(body["summary"])
