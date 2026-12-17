import json
import unittest

from flask import Flask

from dashboard.insights import register
from dashboard.trino import QueryError


class Client:
    def __init__(self):
        self.sql = []

    def query(self, sql, **kwargs):
        self.sql.append(sql)
        if "v_insights_runs" in sql:
            return [
                dict(
                    run_id="abc",
                    manifest=json.dumps(
                        dict(
                            data_date="2026-11-30",
                            model_version="v1",
                            published_at="2026-12-17",
                            evaluation_mode="reconstructed_history",
                            source_snapshots={"gold.rpt_store_daily": [dict(committed_at="expected")]},
                            evaluation={"segmentation": {}},
                        )
                    ),
                )
            ]
        if "v_gold_freshness" in sql:
            return [dict(table_name="rpt_store_daily", updated_at="expected")]
        if "count(" in sql:
            return [dict(n=1)]
        return [dict(payload=json.dumps(dict(merchant_id="M1")))]


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()
        app = Flask(__name__)
        register(app, lambda: self.client)
        self.http = app.test_client()

    def test_published_only_and_run_pinned(self):
        result = self.http.get("/api/insights/alerts?run_id=abc").get_json()
        self.assertEqual(result["status"], "historical")
        self.assertEqual(result["rows"][0]["merchant_id"], "M1")
        self.assertTrue(any("run_id='abc'" in s for s in self.client.sql))
        self.assertTrue(all("lakehouse.serving." in s for s in self.client.sql))

    def test_filter_allowlist(self):
        for params in ("sql=x", "page=0", "merchant_id=%27", "start=bad", "severity=critical"):
            self.assertEqual(self.http.get("/api/insights/alerts?" + params).status_code, 400)
        self.assertEqual(self.client.sql, [])

    def test_unavailable(self):
        def fail(*args, **kwargs):
            raise QueryError("offline")

        self.client.query = fail
        result = self.http.get("/api/insights/alerts").get_json()
        self.assertEqual(result["status"], "unavailable")
        self.assertEqual(result["rows"], [])


if __name__ == "__main__":
    unittest.main()
