import unittest
from unittest.mock import patch

from dashboard import queries
from dashboard.app import app


class ExportContract(unittest.TestCase):
    def test_all_pages_keep_filter_and_exact_decimal_and_escape_formula(self):
        calls = []

        def query(sql):
            calls.append(sql)
            if "current_complete" in sql:
                return [{"current_complete": True, "previous_complete": True}]
            if "OFFSET 0 ROWS" in sql:
                return [{"merchant_id": "M000001", "merchant_name": "=bad", "revenue": "123456789012345.67"}] * 500
            return [{"merchant_id": "M000001", "merchant_name": "Safe", "revenue": "0.01"}]

        with (
            patch("dashboard.app.read_freshness", return_value=[{"token": "same"}]),
            patch("dashboard.app.trino.query", side_effect=query),
        ):
            response = app.test_client().get("/api/dashboard/merchant/export?merchant_id=M000001")
        self.assertEqual(response.status_code, 200)
        body = response.get_data(as_text=True)
        self.assertIn("123456789012345.67", body)
        self.assertIn("'=bad", body)
        self.assertEqual(len(body.splitlines()), 502)
        self.assertTrue(all("merchant_id='M000001'" in sql for sql in calls if "OFFSET" in sql))

        self.assertTrue(any("OFFSET 500 ROWS FETCH NEXT 500 ROWS ONLY" in sql for sql in calls))

    def test_exact_export_limit_and_overflow(self):
        for extra, expected in (([], 200), ([{"id": 1}], 400)):
            with (
                patch("dashboard.app.EXPORT_MAX_ROWS", 500),
                patch("dashboard.app.read_freshness", return_value=[]),
                patch("dashboard.app.trino.query", side_effect=[[{"id": 0}] * 500, extra]),
            ):
                response = app.test_client().get("/api/dashboard/overview/export")
                self.assertEqual(response.status_code, expected)

    def test_source_change_refuses_file(self):
        with (
            patch("dashboard.app.read_freshness", side_effect=[[{"token": "a"}], [{"token": "b"}]]),
            patch("dashboard.app.trino.query", return_value=[]),
        ):
            response = app.test_client().get("/api/dashboard/merchant/export")
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("attachment", response.headers.get("Content-Disposition", ""))

    def test_export_filters_are_allowlisted(self):
        with patch("dashboard.app.trino.query") as query:
            response = app.test_client().get("/api/dashboard/merchant/export?sql=DROP")
        self.assertEqual(response.status_code, 400)
        query.assert_not_called()

    def test_leader_query_is_not_tied_to_pagination(self):
        first = queries.build("merchant", queries.parse("merchant", {"page": "1"}))
        second = queries.build("merchant", queries.parse("merchant", {"page": "2"}))
        self.assertEqual(first["chart"], second["chart"])
        self.assertNotEqual(first["rows"], second["rows"])
