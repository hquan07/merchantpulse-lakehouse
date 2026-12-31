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
GOLD_DONE = dict.fromkeys(daily_plan.GOLD_TABLES, "S")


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
        self.assertEqual(self.choose(at(D1), None, {**GOLD_DONE, "rpt_store_daily": "R"}), D1)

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
        self.assertEqual(set(daily_plan.GOLD_TABLES), tables)

    def test_a_new_gold_table_needs_only_its_yaml(self):
        """Freshness, the daily plan and monitoring must never need a second list."""
        import shutil
        import tempfile

        from code_etl.shared.utils import job_files, yaml_loader

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            shutil.copytree(ROOT / "code_etl/gold", root / "gold")
            text = (root / "gold/report/rpt_store_daily.yml").read_text()
            (root / "gold/report/rpt_new.yml").write_text(text.replace("rpt_store_daily", "rpt_new"))
            with patch.object(job_files, "CODE_ROOT", root), patch.object(yaml_loader, "CODE_ROOT", root):
                self.assertIn("rpt_new", job_files.gold_tables())
                self.assertEqual(freshness.expected_days(D2)["rpt_new"], ("max(txn_date)", D2))
                (root / "gold/report/rpt_new.yml").rename(root / "gold/report/other.yml")
                with self.assertRaisesRegex(yaml_loader.ConfigError, "tên file phải là tên bảng"):
                    freshness.expected_days(D2)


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
        flag_table = (ROOT / "ddl/ops/10_ops.sql").read_text().split("CREATE TABLE IF NOT EXISTS ops.gold_sync")[0]
        checks = re.findall(r"CHECK \(status IN \(([^)]*)\)\)", flag_table)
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
        cls.bag = DagBag(str(ROOT / "airflow/dags"))
        cls.daily = cls.bag.dags["daily_pipeline_dag"]

    def test_all_dags_import(self):
        self.assertEqual(self.bag.import_errors, {})
        self.assertEqual(len(self.bag.dags), 35)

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

        specs = {spec.config: spec for spec in load_job_specs("bronze,silver,gold")}
        groups = {}
        for task in self.daily.tasks:
            if task.task_id.startswith("spark_"):
                args = task.application_args
                self.assertEqual(args[args.index("--write_flags") + 1], "daily_pipeline_dag")
                groups[task.task_id] = args[args.index("--configs") + 1].split(",")
        self.assertEqual(set(groups), {"spark_bronze", "spark_silver", "spark_gold", "spark_switch"})
        self.assertEqual(sorted(sum(groups.values(), [])), sorted(specs))  # every table exactly once
        owner = {specs[config].table_id: name for name, configs in groups.items() for config in configs}
        for name, configs in groups.items():
            upstream = {task.task_id for task in self.daily.get_task(name).get_flat_relatives(upstream=True)}
            self.assertIn("source", upstream)
            for config in configs:
                for table in specs[config].source_tables:
                    self.assertIn(owner[table], {name, *upstream}, f"{config} reads {table}")
        before_quality = {task.task_id for task in self.daily.get_task("quality").get_flat_relatives(upstream=True)}
        self.assertLessEqual(set(groups), before_quality)
        self.assertEqual(self.daily.max_active_runs, 1)
        self.assertLess(self.daily.dagrun_timeout, timedelta(days=1))

    def test_kpi_alerts_follow_the_quality_gate_and_never_hold_the_day_back(self):
        task = self.daily.get_task("kpi_alerts")
        self.assertEqual(task.upstream_task_ids, {"quality"})
        self.assertFalse(task.downstream_task_ids)

    def test_missing_switch_file_does_not_block_revenue(self):
        behind_fetch = {task.task_id for task in self.daily.get_task("fetch_switch_files").get_flat_relatives()}
        self.assertIn("spark_switch", behind_fetch)
        self.assertFalse({"spark_bronze", "spark_silver", "spark_gold"} & behind_fetch)

    def test_insights_still_hears_about_every_input_table(self):
        published = {asset.uri for task in self.daily.tasks for asset in task.outlets}
        self.assertEqual(published, {f"merchantpulse://gold/{table}" for table in
                                     ("rpt_store_daily", "rpt_pos_recon_daily", "mart_merchant_360")})
        # One signal after every table is written and checked: Insights stops when an input changes under it.
        self.assertEqual([t.task_id for t in self.daily.tasks if t.outlets], ["gold_settled"])
        self.assertIn("freshness", self.daily.get_task("gold_settled").upstream_task_ids)

    def test_insights_waits_until_the_pipeline_has_caught_up(self):
        from unittest.mock import patch

        from airflow.sdk.exceptions import AirflowSkipException

        settled = self.daily.get_task("gold_settled").python_callable
        with patch("code_etl.ops.freshness.yesterday", return_value=date(2026, 12, 2)):
            settled("2026-12-02")
            with self.assertRaises(AirflowSkipException):
                settled("2026-12-01")

    def test_group_failure_flags_only_unfinished_tables(self):
        from unittest.mock import MagicMock, patch

        (callback,) = self.daily.get_task("spark_gold").on_failure_callback
        context = {"ti": MagicMock(dag_id="daily_pipeline_dag", run_id="r"), "task": MagicMock()}
        context["task"].render_template.return_value = "2026-12-01"
        with (
            patch("code_etl.shared.ops.alerts.send_alert") as alert,
            patch("code_etl.shared.ops.flags.latest_statuses", return_value={"rpt_store_daily": "S"}),
            patch("code_etl.shared.ops.flags.write_flag") as flag,
        ):
            callback(context)
        alert.assert_called_once()
        flagged = {call.args[2] for call in flag.call_args_list}
        self.assertNotIn("rpt_store_daily", flagged)
        self.assertIn("rpt_store_period", flagged)
        self.assertEqual({call.args[4] for call in flag.call_args_list}, {"F"})

    def test_scheduled_run_covers_the_day_before(self):
        """Airflow 3 schedules cron DAGs without a data interval by default, which would shift the data day by one."""
        for dag in self.bag.dags.values():
            if dag.dag_id == "merchant_insights_dag" or not dag.schedule:
                continue
            with self.subTest(dag=dag.dag_id):
                self.assertEqual(type(dag.timetable).__name__, "CronDataIntervalTimetable")
                self.assertEqual(dag.timetable.timezone.name, "Asia/Ho_Chi_Minh")

    def test_data_day_of_scheduled_manual_and_requested_runs(self):
        from types import SimpleNamespace

        import jinja2
        import pendulum
        from airflow.sdk.execution_time import macros

        from common import COB_DT, COB_DT_COMPACT

        def day(conf=None, template=COB_DT, **context):
            # 18:30 UTC is already the next day in Vietnam
            run = SimpleNamespace(conf=conf, run_after=datetime(2026, 12, 5, 18, 30, tzinfo=UTC))
            env = jinja2.Environment(undefined=jinja2.StrictUndefined)
            return env.from_string(template).render(dag_run=run, macros=macros, **context)

        scheduled = {"data_interval_start": pendulum.datetime(2026, 12, 4, 1, tz="Asia/Ho_Chi_Minh").in_timezone("UTC")}
        self.assertEqual(day(**scheduled), "2026-12-04")
        self.assertEqual(day(template=COB_DT_COMPACT, **scheduled), "20261204")
        self.assertEqual(day({"cob_dt": "2026-11-30", "logical_date": "2026-11-29"}, **scheduled), "2026-11-30")
        self.assertEqual(day({"logical_date": "2026-11-29"}, **scheduled), "2026-11-29")
        # A manual run has no data interval in Airflow 3; as before, it takes the day it was started.
        self.assertEqual(day(), "2026-12-06")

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
