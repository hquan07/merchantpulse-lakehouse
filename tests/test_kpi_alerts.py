"""Published KPI rules are evaluated by the daily pipeline and show up in the dashboard."""

import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from code_etl.ops import kpi_alerts
from dashboard.app import app
from dashboard.auth import local_client


class FakeTrino:
    """Answers the two queries of the job: complete days, then totals of exactly those days."""

    def __init__(self, days, totals):
        self.days, self.totals = days, totals

    def query(self, sql):
        if "v_batch_coverage" in sql:
            return [[day] for day in self.days]
        asked = re.findall(r"DATE '([\d-]+)'", sql)
        return [[m, d, revenue, count] for (m, d), (revenue, count) in self.totals.items() if d in asked]


class KpiAlerts(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.artifacts = Path(root.name)
        environment = dict(
            MP_CASE_DB=str(self.artifacts / "workflow/cases.sqlite3"),
            MP_KPI_ALERTS=str(self.artifacts / "kpi_alerts"),
            MP_ALERT_WEBHOOK_URL="http://hook.invalid",
        )
        for target in (patch.dict(os.environ, environment), patch.object(kpi_alerts, "send_alert", return_value=True)):
            self.sent = target.start()
            self.addCleanup(target.stop)
        self.http = local_client(app)

    def publish(self, threshold="50", version=0, end="2026-12-08"):
        """Publish through the dashboard so both sides are tested against the same journal."""
        rule = dict(metric="revenue", unit="VND", threshold=threshold, merchant_id="M1", severity="high",
                    start="2026-12-08", end=end, version=version, request_id=f"r{version}")  # fmt: skip
        with patch("dashboard.app.trino.query", return_value=[dict(d="2026-12-08", actual="100.00")]):
            preview = self.http.post("/api/workflow/preview", json=rule).json["preview"]
            return self.http.post("/api/workflow/rules", json={**rule, "preview": preview}).json

    def evaluate(self, *days, revenue=None):
        totals = {("M1", day): (value, "3") for day, value in (revenue or {}).items()}
        return kpi_alerts.run("2026-12-11", FakeTrino(list(days), totals), self.artifacts)

    def cases(self):
        return self.http.get("/api/workflow/cases").json["rows"]

    def test_low_day_creates_one_case_and_one_message(self):
        self.publish()
        revenue = {"2026-12-09": "80.00", "2026-12-10": "49.99"}
        self.assertEqual(self.evaluate(*revenue, revenue=revenue), 1)
        self.assertEqual(self.evaluate(*revenue, revenue=revenue), 0)
        self.sent.assert_called_once()
        case = self.cases()[0]
        self.assertEqual((case["alert"]["data_date"], case["alert"]["actual"]), ("2026-12-10", "49.99"))
        self.assertEqual((case["status"], case["actor"]), ("new", "pipeline"))
        self.assertNotIn("49.99", str(self.sent.call_args))

    def test_day_without_any_sale_counts_as_zero(self):
        self.publish()
        self.assertEqual(self.evaluate("2026-12-10"), 1)
        self.assertEqual(self.cases()[0]["alert"]["actual"], "0")

    def test_quiet_when_nothing_is_low_or_no_rule_exists(self):
        self.assertEqual(self.evaluate("2026-12-10"), 0)
        self.publish()
        self.assertEqual(self.evaluate("2026-12-10", revenue={"2026-12-10": "50.00"}), 0)
        self.sent.assert_not_called()

    def test_days_already_reviewed_at_publication_are_not_repeated(self):
        self.publish(end="2026-12-10")
        self.assertEqual(self.evaluate("2026-12-09", "2026-12-10"), 0)

    def test_only_the_latest_version_counts_and_zero_turns_a_rule_off(self):
        self.publish()
        self.publish(threshold="0", version=1)
        self.assertEqual(self.evaluate("2026-12-10"), 0)

    def test_failed_delivery_is_retried_without_a_second_case(self):
        self.publish()
        self.sent.return_value = False
        with self.assertRaisesRegex(RuntimeError, "Chưa gửi được tin"):
            self.evaluate("2026-12-10")
        self.sent.return_value = True
        self.assertEqual(self.evaluate("2026-12-10"), 0)
        self.assertEqual(self.sent.call_count, 2)
        self.assertEqual(self.evaluate("2026-12-10"), 0)
        self.assertEqual(self.sent.call_count, 2)
        self.assertEqual(len(self.cases()), 1)

    def test_case_can_be_handled_and_keeps_its_history(self):
        self.publish()
        self.evaluate("2026-12-10")
        key = self.cases()[0]["id"]
        update = dict(id=key, version=1, request_id="u1", status="acknowledged", owner="Lan")
        self.assertEqual(self.http.post("/api/workflow/cases", json=update).status_code, 200)
        self.assertEqual([case["status"] for case in self.cases()], ["acknowledged"])

    def test_publishing_over_an_alerted_day_reuses_the_case(self):
        self.publish()
        self.evaluate("2026-12-08", "2026-12-10")
        rule = self.publish(threshold="200", version=1)
        self.assertEqual(rule["created"], 1)  # 08/12 itself; 10/12 keeps the case of the pipeline
        self.assertEqual(len(self.cases()), 2)

    def test_damaged_file_is_ignored(self):
        folder = self.artifacts / "kpi_alerts"
        folder.mkdir()
        (folder / ("kpi-" + "0" * 32 + ".json")).write_text(json.dumps({"alert": {"incident_id": "other"}}))
        (folder / ("kpi-" + "1" * 32 + ".json")).write_text("{")
        self.assertEqual(self.cases(), [])


if __name__ == "__main__":
    unittest.main()
