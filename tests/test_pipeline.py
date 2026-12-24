"""Daily orchestration: which day runs next, freshness limits, failure flags and alerts."""

import json
import os
import re
import unittest
from datetime import UTC, date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from unittest.mock import patch

from code_etl.ops import daily_plan, freshness
from code_etl.shared.ops import alerts, flags

ROOT = Path(__file__).resolve().parents[1]
D1, D2 = date(2026, 11, 30), date(2026, 12, 1)
GOLD_DONE = {f"t{i}": "S" for i in range(daily_plan.GOLD_TABLES)}


def at(day, status="S"):
    return dict.fromkeys(flags.SOURCES, (day, status))


class DayChoice(unittest.TestCase):
    def choose(self, states, pipeline, gold=None, allowed=date(2026, 12, 23)):
        return daily_plan.choose_day(states, pipeline, gold or {}, allowed)

    def test_next_day_only_after_the_current_day_is_complete(self):
        self.assertEqual(self.choose(at(D1), "S"), D2)
        for status in ("R", "F"):
            # Gold may be complete while the quality gate rejected the day.
            self.assertEqual(self.choose(at(D1), status, GOLD_DONE), D1)

    def test_cutoff_loaded_by_the_single_table_dags_counts_as_complete(self):
        self.assertEqual(self.choose(at(D1), None, GOLD_DONE), D2)
        self.assertEqual(self.choose(at(D1), None, {**GOLD_DONE, "t0": "R"}), D1)

    def test_interrupted_source_day_is_repeated(self):
        states = {**at(D2), "switch": (D1, "S")}
        self.assertEqual(self.choose(states, "S"), D2)
        self.assertEqual(self.choose({**at(D2), "mdm": (D2, "R")}, "S"), D2)

    def test_stops_when_caught_up_and_refuses_an_empty_source(self):
        self.assertIsNone(self.choose(at(D1), "S", allowed=D1))
        with self.assertRaises(RuntimeError):
            self.choose(dict.fromkeys(flags.SOURCES), None)

    def test_requested_day_cannot_skip_ahead(self):
        with (
            patch.object(flags, "latest_source_state", return_value=(D1, "S")),
            patch.object(flags, "latest_statuses", return_value={"daily_pipeline": "S"}),
        ):
            self.assertEqual(daily_plan.plan(date(2026, 12, 23), str(D2)), D2)
            self.assertEqual(daily_plan.plan(date(2026, 12, 23), str(D1)), D1)
            with self.assertRaises(ValueError):
                daily_plan.plan(date(2026, 12, 23), "2026-12-05")


class Freshness(unittest.TestCase):
    def query(self, newest):
        def run(sql):
            table = sql.rsplit(".", 1)[1]
            return [[newest.get(table, "2026-12-01")]]

        return run

    def test_reports_only_tables_behind_the_expected_day(self):
        self.assertEqual(freshness.stale_tables(self.query({"rpt_pos_recon_daily": "2026-11-30"}), D2), {})
        stale = freshness.stale_tables(self.query({"mart_merchant_360": "2026-11-30", "rpt_store_daily": None}), D2)
        self.assertEqual(set(stale), {"mart_merchant_360", "rpt_store_daily"})

    def test_yesterday_uses_the_business_time_zone(self):
        self.assertEqual(freshness.yesterday(datetime(2026, 12, 1, 18, 0, tzinfo=UTC)), date(2026, 12, 1))
        self.assertEqual(freshness.yesterday(datetime(2026, 12, 1, 16, 0, tzinfo=UTC)), date(2026, 11, 30))

    def test_every_gold_table_is_covered(self):
        tables = {path.stem for path in (ROOT / "ddl/lakehouse/gold").glob("*.sql")}
        self.assertEqual(set(freshness.expected_days(D2)), tables)
        self.assertEqual(daily_plan.GOLD_TABLES, len(tables))


class Alerts(unittest.TestCase):
    def test_webhook_receives_operational_fields(self):
        received = []

        class Receiver(BaseHTTPRequestHandler):
            def do_POST(self):
                received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *_):
                pass

        server = HTTPServer(("127.0.0.1", 0), Receiver)
        Thread(target=server.handle_request, daemon=True).start()
        self.addCleanup(server.server_close)
        with patch.dict(os.environ, {"MP_ALERT_WEBHOOK_URL": f"http://127.0.0.1:{server.server_port}/x"}):
            self.assertTrue(alerts.send_alert("Task lỗi", dag="d", task="t", error=None))
        self.assertEqual(received, [{"text": "[MerchantPulse] Task lỗi\ndag: d\ntask: t"}])

    def test_delivery_problem_neither_raises_nor_logs_the_secret_url(self):
        url = "http://127.0.0.1:1/secret-token"
        with patch.dict(os.environ, {"MP_ALERT_WEBHOOK_URL": url}), self.assertLogs(alerts.log, "INFO") as logs:
            self.assertFalse(alerts.send_alert("x"))
        self.assertNotIn("secret-token", "\n".join(logs.output))

    def test_failed_status_is_accepted_by_code_and_schema(self):
        ddl = (ROOT / "ddl/ops/10_ops.sql").read_text()
        checks = re.findall(r"CHECK \(status IN \(([^)]*)\)\)", ddl)
        self.assertEqual(len(checks), 2)
        for allowed in checks:
            self.assertEqual({value.strip(" '") for value in allowed.split(",")}, set(flags.STATUSES))


try:
    from airflow.models import DagBag
except ImportError:  # the repository's own airflow/ directory is importable, but has no models
    if os.environ.get("MP_REQUIRE_AIRFLOW") == "1":
        raise
    DagBag = None


@unittest.skipUnless(DagBag, "Airflow is only in the Airflow image and its CI job")
class DagStructure(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import sys

        sys.path.insert(0, str(ROOT / "airflow/plugins"))
        cls.bag = DagBag(str(ROOT / "airflow/dags"), include_examples=False)
        cls.daily = cls.bag.dags["daily_pipeline_dag"]

    def test_all_dags_import(self):
        self.assertEqual(self.bag.import_errors, {})
        self.assertEqual(len(self.bag.dags), 34)

    def test_every_task_retries_and_alerts(self):
        for dag in self.bag.dags.values():
            for task in dag.tasks:
                with self.subTest(dag=dag.dag_id, task=task.task_id):
                    self.assertTrue(task.on_failure_callback)
                    # The manual one-off history load runs for hours per task; its operator decides about a rerun.
                    if dag.dag_id != "history_load_dag":
                        self.assertIn(task.retries, (1, 2))

    def test_daily_pipeline_contains_every_table_in_dependency_order(self):
        from code_etl.shared.utils.yaml_loader import load_job_specs

        specs = load_job_specs("bronze,silver,gold")
        for spec in specs:
            start = self.daily.get_task(f"{spec.table_id}.start_flag")
            for source in spec.source_tables:
                self.assertIn(f"{source}.end_flag", start.upstream_task_ids)
        before_quality = {task.task_id for task in self.daily.get_task("quality").get_flat_relatives(upstream=True)}
        self.assertLessEqual({f"{spec.table_id}.end_flag" for spec in specs}, before_quality)
        self.assertEqual(self.daily.max_active_runs, 1)
        self.assertLess(self.daily.dagrun_timeout, timedelta(days=1))

    def test_one_day_is_used_by_every_task(self):
        for task in self.daily.tasks:
            values = list(getattr(task, "application_args", None) or [])
            values += (getattr(task, "op_kwargs", None) or {}).values()
            self.assertNotIn("data_interval_start", " ".join(map(str, values)), task.task_id)

    def test_flag_sensor_passes_on_success_and_stops_on_failure(self):
        sensor = self.bag.dags["silver_dim_store_dag"].get_task("check_source.wait_bronze_core_store")
        self.assertTrue(sensor.success("S"))
        self.assertFalse(sensor.success("R") or sensor.failure("R"))
        self.assertTrue(sensor.failure("F"))


if __name__ == "__main__":
    unittest.main()
