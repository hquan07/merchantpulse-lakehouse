import json
import unittest

from flask import Flask

from dashboard.insights import register
from dashboard.trino import QueryError


class Client:
    def __init__(self):
        self.sql = []
        self.evaluation = {"segmentation": {}}
        self.source_matches = True
        self.gold_updated_at = "expected"

    def query(self, sql, **kwargs):
        self.sql.append(sql)
        if "v_insights_runs" in sql:
            return [
                dict(
                    run_id="abc",
                    source_matches=self.source_matches,
                    manifest=json.dumps(
                        dict(
                            data_date="2026-11-30",
                            model_version="v1",
                            published_at="2026-12-17",
                            evaluation_mode="reconstructed_history",
                            source_snapshots={"gold.rpt_store_daily": [dict(committed_at="expected")]},
                            evaluation=self.evaluation,
                        )
                    ),
                )
            ]
        if "v_gold_freshness" in sql:
            return [dict(table_name="rpt_store_daily", updated_at=self.gold_updated_at)]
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

    def test_new_gold_snapshot_marks_published_alerts_stale(self):
        self.client.gold_updated_at = "newer"
        result = self.http.get("/api/insights/alerts?run_id=abc").get_json()
        self.assertEqual(result["status"], "stale")
        self.assertEqual(result["run_id"], "abc")

    def test_changed_input_marks_run_stale_even_with_same_gold_timestamp(self):
        self.client.source_matches = False
        result = self.http.get("/api/insights/metadata").get_json()
        self.assertEqual(result["status"], "stale")
        self.assertEqual(result["run_id"], "abc")

    def test_filter_allowlist(self):
        for params in ("sql=x", "page=0", "merchant_id=%27", "start=bad", "severity=critical"):
            self.assertEqual(self.http.get("/api/insights/alerts?" + params).status_code, 400)
        self.assertEqual(self.client.sql, [])

    def test_evaluation_is_published_run_scoped_without_local_artifacts(self):
        self.client.evaluation.update(
            scenario_holdout={"results": {"REVENUE_DROP": {"methods": {"autoencoder": {"precision_at_k": 0.25}}}}},
            deep_learning={"promoted": False, "validation_curve": [1.1, 0.2],
                           "second_seed": {"seed": 43, "validation_curve": [1.2, 0.3]}},
            artifact_sha256="internal", forecast={"unrelated": True},
        )
        result = self.http.get("/api/insights/evaluation?run_id=abc").get_json()
        self.assertEqual(result["run_id"], "abc")
        self.assertEqual(result["evaluation"]["deep_learning"]["second_seed"]["validation_curve"], [1.2, 0.3])
        self.assertEqual(result["evaluation"]["scenario_holdout"], self.client.evaluation["scenario_holdout"])
        self.assertNotIn("artifact_sha256", result["evaluation"])
        self.assertNotIn("forecast", result["evaluation"])
        self.assertFalse(any("v_insights_results" in sql for sql in self.client.sql))
        self.assertTrue(any("run_id='abc'" in sql for sql in self.client.sql))

    def test_old_run_without_evaluation_remains_available(self):
        result = self.http.get("/api/insights/evaluation?run_id=abc").get_json()
        self.assertEqual(result["evaluation"], {})
        self.assertEqual(result["status"], "historical")

    def test_unavailable(self):
        def fail(*args, **kwargs):
            raise QueryError("offline")

        self.client.query = fail
        result = self.http.get("/api/insights/alerts").get_json()
        self.assertEqual(result["status"], "unavailable")
        self.assertEqual(result["rows"], [])


if __name__ == "__main__":
    unittest.main()
