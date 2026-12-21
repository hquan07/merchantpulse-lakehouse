import json
import unittest
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch

from code_etl.streaming.realtime import projection_rows
from dashboard.app import app
from dashboard.realtime import validated_series


class RealtimeChartContract(unittest.TestCase):
    def setUp(self):
        self.end = datetime.now(UTC) - timedelta(seconds=1)
        self.row = projection_rows(
            [
                dict(
                    op="c",
                    txn_type="PAYMENT",
                    status="SUCCESS",
                    amount=Decimal("9007199254740993.25"),
                    event_time=self.end - timedelta(seconds=1),
                )
            ],
            self.end,
            self.end - timedelta(hours=1),
            self.end,
        )[1]
        self.summary = {
            key: self.row[key] for key in ("transaction_count", "success_count", "failed_count", "amount_total")
        }

    def test_exact_series_and_summary_share_a_single_query(self):
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180"}),
            patch("dashboard.app.trino.query", return_value=[self.row]) as query,
        ):
            data = app.test_client().get("/api/dashboard/realtime?window_minutes=15").get_json()
        self.assertEqual(query.call_count, 1)
        self.assertIn("series_json", query.call_args.args[0])
        self.assertEqual(data["series_status"], "available")
        self.assertEqual(len(data["series"]), 15)
        self.assertEqual(data["series"][-1]["amount_total"], "9007199254740993.25")
        self.assertEqual(data["data"]["amount_total"], "9007199254740993.25")

    def test_mismatched_amount_gap_duplicate_and_count_fail_closed(self):
        original = json.loads(self.row["series_json"])
        for mode in ("amount", "gap", "duplicate", "count"):
            points = json.loads(json.dumps(original))
            if mode == "amount":
                points[-1]["amount_total"] = "0.01"
            if mode == "gap":
                points.pop()
            if mode == "duplicate":
                points[1] = points[0]
            if mode == "count":
                points[-1]["transaction_count"] = 1.5
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                validated_series(json.dumps(points), 15, self.end, self.summary)

    def test_missing_or_invalid_series_preserves_valid_summary_without_fake_points(self):
        self.row["series_json"] = "[]"
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180"}),
            patch("dashboard.app.trino.query", return_value=[self.row]),
        ):
            data = app.test_client().get("/api/dashboard/realtime").get_json()
        self.assertEqual(data["status"], "fresh")
        self.assertEqual(data["series_status"], "unavailable")
        self.assertIsNone(data["series"])
        self.assertEqual(data["data"]["transaction_count"], 1)
