"""Contract tests for input boundaries, weighted KPIs and coverage/cache behavior."""

import io
import unittest
from unittest.mock import patch

from dashboard import queries
from dashboard.app import _cache, app
from dashboard.trino import QueryError, Trino


class DashboardContract(unittest.TestCase):
    def setUp(self):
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

    def test_unexpected_error_returns_generic_json_without_exception_details(self):
        with patch("dashboard.app.queries.parse", side_effect=RuntimeError("secret database detail")):
            result = self.client.get("/api/dashboard/overview")
        self.assertEqual(result.status_code, 500)
        self.assertEqual(result.mimetype, "application/json")
        self.assertEqual(result.get_json(), {"error": "Lỗi nội bộ dashboard. Vui lòng thử tải lại."})
        self.assertNotIn("secret", result.get_data(as_text=True))


if __name__ == "__main__":
    unittest.main()
