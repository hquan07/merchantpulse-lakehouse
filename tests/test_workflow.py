import json
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from dashboard.app import app
from dashboard.auth import local_client


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        env = patch.dict(os.environ, MP_CASE_DB=str(Path(root.name) / "demo.db"))
        env.start()
        self.addCleanup(env.stop)
        query = patch(
            "dashboard.app.trino.query",
            return_value=[
                dict(
                    payload=json.dumps(
                        dict(
                            merchant_id="M1",
                            incident_id="abc",
                            reason="POS_MISSING_IN_CORE",
                            severity="high",
                            data_date="2026-11-30",
                        )
                    )
                )
            ],
        )
        self.query = query.start()
        self.addCleanup(query.stop)
        self.http = local_client(app)
        self.case = dict(id="abc", version=0, request_id="r1", status="acknowledged", owner="Lan", run_id="runA")
        self.rule = dict(
            metric="revenue",
            unit="VND",
            threshold="20.01",
            merchant_id="M1",
            severity="high",
            start="2026-11-29",
            end="2026-11-30",
            version=0,
            request_id="rule1",
        )

    def post(self, **changes):
        return self.http.post("/api/workflow/cases", json={**self.case, **changes})

    def test_lost_reply_and_missing_source(self):
        first = self.post()
        self.assertEqual(first.status_code, 200)
        self.query.return_value = []
        self.assertEqual(first.json, self.post().json)
        self.assertEqual(self.post(note="changed").status_code, 409)
        self.assertEqual(self.post(id="gone", request_id="gone").status_code, 400)
        self.assertEqual(self.post(version=1, status="investigating", request_id="r2").status_code, 200)
        entries = local_client(app).get("/api/workflow/cases?id=abc").json["history"]
        self.assertEqual([r["version"] for r in entries], [2, 1])
        self.assertEqual(entries[0]["alert"]["source"], "POS")
        self.assertTrue(all(c.args[0].startswith("SELECT") for c in self.query.call_args_list))

    def test_concurrent_tabs(self):
        def save(token):
            return local_client(app).post("/api/workflow/cases", json=dict(self.case, request_id=token)).status_code

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(sorted(pool.map(save, ["a", "b"])), [200, 409])

    def test_close_and_reopen(self):
        self.assertEqual(self.post(status="resolved").status_code, 400)
        self.post()
        self.post(version=1, status="investigating", request_id="r2")
        for version, status in [(2, "resolved"), (3, "investigating")]:
            args = dict(version=version, status=status, request_id=str(version))
            self.assertEqual(self.post(**args).status_code, 400)
            self.assertEqual(self.post(**args, reason="kiểm tra").json["status"], status)
        self.assertEqual(len(self.http.get("/api/workflow/cases?id=abc").json["history"]), 4)

    def test_threshold_preview_and_revisions(self):
        self.query.return_value = [dict(d="2026-11-29", actual="20.00"), dict(d="2026-11-30", actual="20.01")]

        def send(path, **kwargs):
            return self.http.post("/api/workflow/" + path, json={**self.rule, **kwargs})

        for change in [
            dict(unit="count"),
            dict(threshold="-1"),
            dict(threshold="NaN"),
            dict(start="2026-12-01"),
            dict(metric="txn_count", unit="count"),
        ]:
            self.assertEqual(send("preview", **change).status_code, 400)
        preview = send("preview").json
        self.assertEqual(len(preview["hits"]), 1)
        self.assertFalse(self.http.get("/api/workflow/cases").json["rows"])
        self.assertEqual(send("rules", preview="wrong").status_code, 409)
        for _ in range(2):
            self.assertEqual(send("rules", preview=preview["preview"]).json["created"], 1)
        self.assertEqual(send("rules", preview=preview["preview"], version=1, request_id="v2").json["created"], 0)
        self.assertEqual(len(self.http.get("/api/workflow/rules").json["rows"]), 2)
        self.assertEqual(len(self.http.get("/api/workflow/cases").json["rows"]), 1)
