"""Contract tests for input boundaries, weighted KPIs and coverage/cache behavior."""

import io
import json
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from dashboard import queries
from dashboard.app import _cache, app
from dashboard.trino import QueryError, Trino


class DashboardContract(unittest.TestCase):
    def setUp(self):
        strict = patch("dashboard.app.FRESHNESS_CACHE_SECONDS", 0)
        strict.start()
        self.addCleanup(strict.stop)
        _cache.clear()
        self.client = app.test_client()

    def test_rejects_unsupported_filters_and_sql_injection(self):
        for path in (
            "/api/dashboard/merchant?province_code=01",
            "/api/dashboard/pos?merchant_id=x%27%20OR%201=1",
            "/api/dashboard/region?geo_level=ALL",
            "/api/dashboard/sales?period_type=Y",
            "/api/dashboard/pos?page=-1",
            "/api/dashboard/overview?start=2026-11-30&end=2026-11-01",
            "/api/dashboard/overview?search=" + "x" * 65,
            "/api/dashboard/overview?search=%01",
            "/api/dashboard/overview?search=unsafe%3BSELECT",
        ):
            self.assertEqual(self.client.get(path).status_code, 400, path)
        self.assertEqual(self.client.post("/api/dashboard/overview", json={"sql": "DROP TABLE x"}).status_code, 405)
        self.assertEqual(
            self.client.post("/api/dashboard/overview", json={"sql": "DROP TABLE x"}).mimetype, "application/json"
        )

    def test_all_numeric_sort_columns_and_directions_are_allowlisted(self):
        for tab, columns in queries.SORT_COLUMNS.items():
            for column in columns:
                for direction in ("asc", "desc"):
                    with self.subTest(tab=tab, column=column, direction=direction):
                        p = queries.parse(tab, {"sort": f"{column}_{direction}", "page": "2"})
                        parts = queries.build(tab, p)
                        order = parts["rows"].split("ORDER BY", 1)[-1]
                        self.assertIn(f'"{column}"', order)
                        self.assertIn(direction.upper() + " NULLS LAST", order)
                        self.assertIn("OFFSET 25 ROWS", order)
                        if column in ("prev_rank", "rank_change", "growth_pct", "growth_rank"):
                            self.assertIn("current_complete AND previous_complete", order)
                        base = queries.build(tab, queries.parse(tab, {}))
                        self.assertEqual(parts["summary"], base["summary"])
                        self.assertEqual(parts["count"], base["count"])
        for tab in queries.TABS:
            for sort in ("revenue_asc;DROP TABLE x", "owner_phone_asc", "random_desc", "revenue_desc NULLS FIRST"):
                self.assertEqual(self.client.get(f"/api/dashboard/{tab}", query_string={"sort":sort}).status_code, 400)
        # Legacy links and the absolute-difference POS shortcut keep their meaning.
        self.assertEqual(queries.ordering("pos", queries.parse("pos", {"sort":"difference"})), "abs(diff_amount) DESC")

    def test_name_search_is_bounded_literal_and_view_scoped(self):
        for tab in queries.TABS:
            parsed = queries.parse(tab, {"search": "  Nhà hàng O'Reilly  "})
            sql = queries.build(tab, parsed)["rows"]
            self.assertIn("strpos(lower(coalesce(", sql)
            self.assertIn("lower('Nhà hàng O''Reilly')", sql)
            self.assertIn("lakehouse.serving.", sql)
            self.assertNotIn("%", sql)

    def test_exception_drilldown_applies_to_every_pos_query(self):
        parsed = queries.parse("pos", {"recon_status": "EXCEPTIONS", "merchant_id": "M001"})
        for part, sql in queries.build("pos", parsed).items():
            self.assertIn("recon_status<>'MATCHED'", sql, part)
            self.assertNotIn("recon_status='EXCEPTIONS'", sql, part)
            self.assertIn("merchant_id='M001'", sql, part)

    def test_coverage_suppresses_comparison(self):
        def query(sql):
            if sql == queries.FRESHNESS:
                return [{"table_name": "x", "gold_updated_at": "2026-12-12"}]
            if "current_complete" in sql:
                return [{"current_complete": True, "previous_complete": False}]
            if "prev_rank" in sql:
                return [{"growth_pct": 1.0, "rank_change": 2, "prev_rank": 3, "rank": 1}]
            return [{"total": 1}]

        with patch("dashboard.app.trino.query", side_effect=query):
            result = self.client.get("/api/dashboard/merchant").get_json()
        self.assertFalse(result["comparison_complete"])
        self.assertIsNone(result["rows"][0]["growth_pct"])
        self.assertIsNone(result["rows"][0]["rank_change"])
        self.assertEqual(result["rows"][0]["rank"], 1)

    def test_cache_invalidates_on_gold_commit_and_rejects_mid_query_refresh(self):
        calls = []
        token = ["A"]

        def query(sql):
            calls.append(sql)
            return [{"table_name": "x", "gold_updated_at": token[0]}] if sql == queries.FRESHNESS else []

        with patch("dashboard.app.trino.query", side_effect=query):
            self.client.get("/api/metadata")
            n = len(calls)
            self.client.get("/api/metadata")
            self.assertEqual(len(calls), n + 2)
            token[0] = "B"
            self.client.get("/api/metadata")
            self.assertGreater(len(calls), n + 2)
        _cache.clear()
        count = [0]

        def changing(sql):
            if sql == queries.FRESHNESS:
                count[0] += 1
                return [{"gold_updated_at": str(count[0])}]
            return []

        with patch("dashboard.app.trino.query", side_effect=changing):
            self.assertEqual(self.client.get("/api/metadata").status_code, 503)

    def test_multiline_select_and_write_guard(self):
        page = b'{"columns":[{"name":"value"}],"data":[[1]]}'
        with patch("dashboard.trino.urlopen", return_value=io.BytesIO(page)):
            self.assertEqual(Trino().query("SELECT\n 1 AS value"), [{"value": 1}])
        with self.assertRaises(ValueError):
            Trino().query("DELETE FROM lakehouse.gold.rpt_store_daily")

    def test_query_error_and_browser_boundary(self):
        with patch("dashboard.app.trino.query", side_effect=QueryError("TRINO_DOWN")):
            result = self.client.get("/api/dashboard/overview")
        self.assertEqual(result.status_code, 503)
        self.assertIn("connect-src 'self'", result.headers["Content-Security-Policy"])
        self.assertEqual(result.headers["Cache-Control"], "no-store")

    def test_realtime_endpoint_is_bounded_read_only_and_preserves_decimal(self):
        now = datetime.now(timezone.utc)
        projection = [{
            "transaction_count": 7,
            "amount_total": Decimal("9007199254740993.25"),
            "success_count": 5,
            "failed_count": 2,
            "latest_event_at": now.isoformat(),
            "source_watermark_at": now.isoformat(),
            "projection_updated_at": now.isoformat(),
            "cutover_at": (now - timedelta(minutes=4)).isoformat(),
        }]
        with patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "60"}), \
                patch("dashboard.app.trino.query", return_value=projection) as query:
            result = self.client.get("/api/dashboard/realtime?window_minutes=15")
        self.assertEqual(result.status_code, 200)
        body = result.get_json()
        self.assertEqual(body["status"], "fresh")
        self.assertEqual(body["data"]["amount_total"], "9007199254740993.25")
        self.assertEqual(body["data"]["transaction_count"], 7)
        self.assertEqual(body["scope"], "Chỉ giao dịch sau CDC cutover")
        sql = query.call_args.args[0]
        self.assertIn("FROM lakehouse.serving.v_realtime_payment_dashboard", sql)
        self.assertNotIn("lakehouse.silver", sql.lower())
        self.assertEqual(query.call_args.kwargs, {"timeout_seconds": 5, "max_rows": 2})

    def test_batch_freshness_counts_gaps_and_uses_snapshot_times(self):
        gold = [{"table_name": "rpt_store_daily", "gold_updated_at": "2026-12-12T03:57:38+07:00"}]
        for coverage, expected in (
            (dict(first_day="2026-11-01", last_day="2026-11-30", expected_days=30, reported_days=30,
                  complete_days=30), "complete"),
            (dict(first_day="2026-11-01", last_day="2026-11-30", expected_days=30, reported_days=29,
                  complete_days=28), "partial"),
            (dict(first_day=None, last_day=None, expected_days=None, reported_days=0, complete_days=0),
             "unavailable"),
        ):
            with self.subTest(expected=expected), patch("dashboard.app.trino.query", side_effect=[gold, [coverage], gold]):
                response = self.client.get("/api/freshness/batch")
            self.assertEqual(response.status_code, 200)
            body = response.get_json()
            self.assertEqual(body["status"], expected)
            self.assertEqual(body["coverage"], coverage)
            self.assertEqual(body["freshness"], gold)
            self.assertTrue(body["checked_at"].endswith("+07:00"))

    def test_batch_freshness_rejects_snapshot_change(self):
        before = [{"table_name": "rpt_store_daily", "gold_updated_at": "before"}]
        after = [{"table_name": "rpt_store_daily", "gold_updated_at": "after"}]
        coverage = {"expected_days": 1, "complete_days": 1, "reported_days": 1}
        with patch("dashboard.app.trino.query", side_effect=[before, [coverage], after]):
            self.assertEqual(self.client.get("/api/freshness/batch").status_code, 503)

    def test_trino_errors_preserve_safe_diagnostic_context(self):
        query_id = "20261220_031655_00000_7nxwy"
        first_page = io.BytesIO(
            json.dumps({"id": query_id, "nextUri": "http://trino:8080/v1/statement/next"}).encode()
        )
        with patch("dashboard.trino.urlopen", side_effect=[first_page, TimeoutError("socket details")]):
            with self.assertRaises(QueryError) as result:
                Trino().query("SELECT 1")
        self.assertEqual(result.exception.code, "TIMEOUT")
        self.assertEqual(result.exception.query_id, query_id)
        self.assertNotIn("socket details", str(result.exception))
        with patch("dashboard.trino.urlopen", side_effect=URLError("private transport details")):
            with self.assertRaises(QueryError) as result:
                Trino().query("SELECT 1")
        self.assertEqual(result.exception.code, "CONNECTION_ERROR")
        with patch("dashboard.trino.urlopen", side_effect=HTTPError("", 503, "not ready", {}, None)):
            with self.assertRaises(QueryError) as result:
                Trino().query("SELECT 1")
        self.assertEqual(result.exception.code, "HTTP_503")
        failed_page = io.BytesIO(json.dumps({"id": query_id, "error": {"errorName": "PERMISSION_DENIED"}}).encode())
        with patch("dashboard.trino.urlopen", return_value=failed_page):
            with self.assertRaises(QueryError) as result:
                Trino().query("SELECT 1")
        self.assertEqual(str(result.exception), "PERMISSION_DENIED")
        self.assertEqual(result.exception.query_id, query_id)

    def test_realtime_error_logs_context_without_raw_error_or_sql(self):
        error = QueryError("private message", code="TIMEOUT", query_id="20261220_031655_00000_7nxwy")
        with (
            patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "60"}),
            patch("dashboard.app.trino.query", side_effect=error),
            self.assertLogs(level="WARNING") as logs,
        ):
            response = self.client.get("/api/dashboard/realtime?window_minutes=15").get_json()
        self.assertEqual(response["status"], "unavailable")
        self.assertIsNone(response["data"])
        self.assertIn("code=TIMEOUT query_id=20261220_031655_00000_7nxwy window_minutes=15", logs.output[0])
        self.assertNotIn("private message", logs.output[0])

    def test_realtime_endpoint_distinguishes_stale_and_unavailable_from_empty(self):
        now = datetime.now(timezone.utc)
        stale_row = [{
            "transaction_count": 0,
            "amount_total": Decimal("0.00"),
            "success_count": 0,
            "failed_count": 0,
            "latest_event_at": None,
            "source_watermark_at": (now - timedelta(minutes=5)).isoformat(),
            "projection_updated_at": (now - timedelta(minutes=5)).isoformat(),
            "cutover_at": (now - timedelta(hours=1)).isoformat(),
        }]
        with patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "60"}), \
                patch("dashboard.app.trino.query", return_value=stale_row):
            stale = self.client.get("/api/dashboard/realtime").get_json()
        self.assertEqual(stale["status"], "stale")
        self.assertEqual(stale["data"]["transaction_count"], 0)
        with patch("dashboard.app.trino.query", return_value=[]):
            missing = self.client.get("/api/dashboard/realtime").get_json()
        self.assertEqual(missing["status"], "unavailable")
        self.assertIsNone(missing["data"])
        with patch("dashboard.app.trino.query", side_effect=QueryError("missing projection")):
            down = self.client.get("/api/dashboard/realtime").get_json()
        self.assertEqual(down["status"], "unavailable")
        self.assertIsNone(down["data"])

    def test_realtime_rejects_unbounded_or_unsupported_window(self):
        for query in ("window_minutes=4", "window_minutes=120", "window_minutes=5&window_minutes=60", "sql=SELECT"):
            with self.subTest(query=query):
                self.assertEqual(self.client.get(f"/api/dashboard/realtime?{query}").status_code, 400)

    def test_separate_cdc_client_does_not_receive_batch_queries(self):
        with patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "180",
                                      "DASHBOARD_REALTIME_SOURCE_LABEL": "Demo CDC cô lập"}), \
                patch("dashboard.app.realtime_trino") as cdc, \
                patch("dashboard.app.trino.query", return_value=[]) as batch:
            cdc.query.return_value = []
            self.assertEqual(self.client.get("/api/metadata").status_code, 200)
            cdc.query.assert_not_called()
            batch_calls = batch.call_count
            body = self.client.get("/api/dashboard/realtime").get_json()
            self.assertEqual(batch.call_count, batch_calls)
            cdc.query.assert_called_once()
            self.assertIn("lakehouse.serving.v_realtime_payment_dashboard", cdc.query.call_args.args[0])
            self.assertIn("Demo CDC cô lập", body["scope"])
            self.assertEqual(body["status"], "unavailable")

    def test_realtime_without_config_does_not_query_any_runtime(self):
        with patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": ""}), \
                patch("dashboard.app.trino.query") as query:
            body = self.client.get("/api/dashboard/realtime").get_json()
        query.assert_not_called()
        self.assertEqual(body["status"], "unavailable")
        self.assertIsNone(body["data"])

    def test_realtime_fresh_commit_does_not_hide_stale_source_watermark(self):
        now = datetime.now(timezone.utc)
        row = dict(transaction_count=0, amount_total="0.00", success_count=0, failed_count=0,
                   latest_event_at=None, source_watermark_at=(now - timedelta(hours=1)).isoformat(),
                   projection_updated_at=(now - timedelta(seconds=1)).isoformat(),
                   cutover_at=(now - timedelta(days=1)).isoformat())
        with patch.dict("os.environ", {"DASHBOARD_REALTIME_STALE_AFTER_SECONDS": "60"}), \
                patch("dashboard.app.trino.query", return_value=[row]):
            body = self.client.get("/api/dashboard/realtime").get_json()
        self.assertEqual(body["status"], "stale")
        self.assertGreaterEqual(body["lag_seconds"], 3600)

    def test_unexpected_error_returns_generic_json_without_exception_details(self):
        with patch("dashboard.app.queries.parse", side_effect=RuntimeError("secret database detail")):
            result = self.client.get("/api/dashboard/overview")
        self.assertEqual(result.status_code, 500)
        self.assertEqual(result.mimetype, "application/json")
        self.assertEqual(result.get_json(), {"error": "Lỗi nội bộ dashboard. Vui lòng thử tải lại."})
        self.assertNotIn("secret", result.get_data(as_text=True))


if __name__ == "__main__":
    unittest.main()
