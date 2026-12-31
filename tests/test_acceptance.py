"""Tests for acceptance."""

import json
import runpy
import sqlite3
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import Mock, patch

from tools.acceptance.check_cdc_publications import check
from tools.acceptance.check_scheduler import DAG, DATASETS, STAGES, publication, scheduler
from tools.insights import airflow_launcher
from tools.insights.airflow_launcher import session_target


class CdcTests(unittest.TestCase):
    def setUp(self):
        cutover = "2026-12-19T17:00:00+00:00"
        first = dict(
            session_token="test",
            checkpoint=dict(query_id="query", end_offset=4),
            cutover_at=cutover,
            kafka_end=4,
            lag=0,
            passed=True,
            observed_at="2026-12-19T17:01:00+00:00",
        )
        self.idle = dict(first, observed_at="2026-12-19T17:02:00+00:00")
        metrics = dict(transaction_count=1, amount_total="50.00", success_count=1, failed_count=0)
        self.acceptance = dict(
            progress=first,
            generator_retry=dict(retry=True, inserted=0),
            invalid_and_pause_refused=True,
            projection_retry_idempotent=True,
            projection_source_parity=[dict(window_minutes=w, **metrics) for w in (5, 15, 60)],
        )
        self.trace = dict(
            passed=True,
            raw_sha256_equal=True,
            checkpoint=first["checkpoint"],
            kafka_end=4,
            silver=[
                dict(txn_id="P10_LATE", txn_type="PAYMENT", event_time="2026-12-18 17:00:10"),
                dict(txn_id="P10_REFUND", txn_type="REFUND"),
                dict(
                    txn_id="valid", txn_type="PAYMENT", event_time="2026-12-19 17:00:30", amount="50", status="SUCCESS"
                ),
            ],
            bronze=[dict(op=op, txn_id="deleted", offset=i) for i, op in enumerate(("c", "u", "d", "tombstone"))],
        )
        self.browsers = [
            dict(
                passed=True,
                errors=[],
                snapshot=dict(
                    status="fresh",
                    window_minutes=15,
                    data=metrics,
                    cutover_at=cutover,
                    source_watermark_at=p["observed_at"],
                ),
            )
            for p in (first, self.idle)
        ]

    def audit(self):
        return check(self.acceptance, self.trace, self.idle, *self.browsers)

    def test_idle(self):
        self.assertEqual(self.audit()["kafka_end"], 4)

    def test_missing_tombstone(self):
        self.trace["bronze"].pop()
        self.assertRaises(ValueError, self.audit)

    def test_late_event_inside_window(self):
        self.trace["silver"][0]["event_time"] = "2026-12-19 17:00:12"
        self.assertRaisesRegex(ValueError, "Late payment", self.audit)

    def test_deleted_row_in_silver(self):
        self.trace["silver"].append(dict(txn_id="deleted"))
        self.assertRaisesRegex(ValueError, "delete", self.audit)

    def test_duplicate_raw_offset(self):
        self.trace["bronze"][1]["offset"] = 0
        self.assertRaisesRegex(ValueError, "Bronze offset", self.audit)

    def test_mixed_sessions(self):
        self.idle["session_token"] = "other"
        self.assertRaises(ValueError, self.audit)

    def test_unchanged_watermark(self):
        self.idle["observed_at"] = self.acceptance["progress"]["observed_at"]
        self.assertRaisesRegex(ValueError, "advance", self.audit)

    def test_stale_browser(self):
        self.browsers[1]["snapshot"]["status"] = "stale"
        self.assertRaises(ValueError, self.audit)

    def test_different_browser_amount(self):
        snapshot = self.browsers[1]["snapshot"]
        snapshot["data"] = dict(snapshot["data"], amount_total="49.00")
        self.assertRaises(ValueError, self.audit)


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        db = self.db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
          CREATE TABLE dag_run(id,run_id,run_type,state,dag_id);
          CREATE TABLE dagrun_asset_event(dag_run_id,event_id);
          CREATE TABLE asset_event(id,asset_id);
          CREATE TABLE asset(id,uri);
          CREATE TABLE task_instance(dag_id,run_id,task_id,state,working_set);
        """)
        db.executemany("INSERT INTO asset VALUES (?,?)", enumerate(sorted(DATASETS)))
        for n in (1, 2):
            db.execute("INSERT INTO dag_run VALUES (?,?, 'asset_triggered','success',?)", (n, str(n), DAG))
            for i in range(3):
                db.execute("INSERT INTO asset_event VALUES (?,?)", (3 * n + i, i))
                db.execute("INSERT INTO dagrun_asset_event VALUES (?,?)", (n, 3 * n + i))
            db.executemany("INSERT INTO task_instance VALUES (?,?,?,'success',1)", [(DAG, str(n), s) for s in STAGES])

    def test_two_complete_runs(self):
        self.assertEqual(scheduler(self.db), ["1", "2"])

    def test_a_retried_stage_counts_once(self):
        # Airflow 3 keeps every earlier attempt as its own row.
        self.db.execute("INSERT INTO task_instance VALUES (?,'1','train','failed',NULL)", (DAG,))
        self.assertEqual(scheduler(self.db), ["1", "2"])

    def test_reused_event(self):
        self.db.execute("UPDATE dagrun_asset_event SET event_id=3 WHERE event_id=6")
        self.assertRaises(ValueError, scheduler, self.db)

    def test_wrong_dataset(self):
        self.db.execute("UPDATE asset SET uri='unknown' WHERE id=1")
        self.assertRaises(ValueError, scheduler, self.db)

    def test_manual_run(self):
        self.db.execute("UPDATE dag_run SET run_type='manual' WHERE id=1")
        self.assertRaises(ValueError, scheduler, self.db)

    def test_missing_verify(self):
        self.db.execute("DELETE FROM task_instance WHERE task_id='verify'")
        self.assertRaises(ValueError, scheduler, self.db)

    def test_publication_counts(self):
        manifest = dict(run_id="a" * 24, row_count=23)
        for activations, rows in [(1, 23), (2, 23), (1, 22)]:
            client = Mock()
            client.query.side_effect = [
                [dict(run_id=manifest["run_id"], source_matches=True)],
                [dict(n=1)],
                [dict(n=activations)],
                [dict(n=rows)],
            ]
            if (activations, rows) == (1, 23):
                self.assertEqual(publication(client, manifest)["results"], 23)
            else:
                self.assertRaises(ValueError, publication, client, manifest)


class ProjectionModeTests(unittest.TestCase):
    def invoke(self, projection_only, windows=(5, 15, 60)):
        demo = Mock(out=Path("evidence"))
        item = dict(transaction_count=1, amount_total="1.00", success_count=1, failed_count=0)
        demo.pg.side_effect = lambda sql: json.dumps(item) if "row_to_json" in sql else "5"

        def generate(_, run_id, count):
            if count != 5 or run_id != "p10_first":
                raise RuntimeError("refused")
            return dict(retry=True, inserted=0, ids=["P10_1", "P10_2"])

        args = ["p10_acceptance", "--session", "test.json"]
        if projection_only:
            args.append("--projection-only")
        with (
            patch.object(sys, "argv", args),
            patch("tools.cdc.realtime.verified", return_value=demo),
            patch("tools.cdc.realtime.generate", side_effect=generate),
            patch("tools.cdc.realtime.publish", return_value=dict(observed_at="2026-12-19T17:00:00Z")),
            patch("dashboard.trino.Trino.query", return_value=[dict(window_minutes=w, **item) for w in windows]),
            patch("tools.cdc.sandbox.save") as save,
            redirect_stdout(StringIO()),
        ):
            runpy.run_module("tools.cdc.accept_realtime", run_name="__main__")
        return demo, save.call_args.args

    def test_projection_only(self):
        demo, (path, evidence) = self.invoke(True)
        self.assertEqual(path.name, "p10-projection-acceptance.json")
        demo.restart.assert_not_called()
        demo.replay.assert_not_called()
        self.assertNotIn("consumer_restart_and_replay", evidence)

    def test_existing_mode_unchanged(self):
        demo, (path, evidence) = self.invoke(False)
        self.assertEqual(path.name, "p10-acceptance.json")
        demo.restart.assert_called_once_with("consumer")
        demo.replay.assert_called_once_with()
        self.assertTrue(evidence["consumer_restart_and_replay"])

    def test_empty_projection_never_passes(self):
        self.assertRaisesRegex(ValueError, "projection windows", self.invoke, True, ())


class IsolatedInsights(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / "evidence").mkdir()
        self.seal = self.root / "evidence/sealed_november.json"
        self.seal.write_text('{"passed":true}')
        self.session = self.root / "session.json"
        self.session.write_text(
            json.dumps(
                dict(project="mp_f3_demo", ports=dict(TRINO_PORT=41085, MINIO_API_PORT=42000, ICEBERG_REST_PORT=41181))
            )
        )

    @staticmethod
    def inspect(args, **_):
        service = args[-1].removeprefix("mp_f3_demo-").removesuffix("-1")
        port, host = {"trino": (8080, 41085), "minio": (9000, 42000), "iceberg-rest": (8181, 41181)}[service]
        return json.dumps(
            [
                {
                    "State": {"Running": True},
                    "Config": {
                        "Labels": {"com.docker.compose.service": service, "com.docker.compose.project": "mp_f3_demo"}
                    },
                    "NetworkSettings": {"Ports": {f"{port}/tcp": [{"HostIp": "127.0.0.1", "HostPort": str(host)}]}},
                }
            ]
        )

    def test_project_and_endpoint_pairing(self):
        with patch("subprocess.check_output", side_effect=self.inspect):
            project, values = session_target(self.root)
            self.assertEqual(project, "mp_f3_demo")
            self.assertEqual(values["DASHBOARD_TRINO_URL"], "http://127.0.0.1:41085")
            self.assertEqual(len(values), 1)
            self.session.write_text(self.session.read_text().replace("41085", "8085"))
            with self.assertRaises(ValueError):
                session_target(self.root)

    def test_unsealed_history_and_baseline_rejected(self):
        self.seal.write_text('{"passed":false}')
        with self.assertRaises(ValueError):
            session_target(self.root)
        self.session.write_text('{"project":"merchantpulse_lakehouse"}')
        with self.assertRaises(ValueError):
            session_target(self.root)


class InsightsLauncher(unittest.TestCase):
    """The launcher follows the stack it is pointed at: image, storage account and network all come from there."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / "tools/insights").mkdir(parents=True)
        (self.root / "tools/insights/requirements.lock").write_text("numpy==1\n")
        self.stopped, self.commands = set(), []
        self.account = ["AWS_ACCESS_KEY_ID=etl", "AWS_SECRET_ACCESS_KEY=never-print-me", "AWS_REGION=us-east-1"]
        for target in (
            patch.object(airflow_launcher, "ROOT", self.root),
            patch.object(airflow_launcher, "LOCAL", self.root / ".insights-local"),
            patch.dict("os.environ"),
            patch("subprocess.check_output", side_effect=self.docker),
            patch("subprocess.run", side_effect=lambda args, **kw: self.commands.append((args, kw))),
        ):
            target.start()
            self.addCleanup(target.stop)
        for name in ("INSIGHTS_P6_SESSION", "INSIGHTS_AIRFLOW_IMAGE"):
            airflow_launcher.os.environ.pop(name, None)

    def docker(self, args, **_):
        if args[1] == "run":
            return "root:x:0:0:root:/root:/bin/bash\n"
        if args[-1] in self.stopped:
            raise airflow_launcher.subprocess.CalledProcessError(1, args)
        return json.dumps([{"State": {"Running": "airflow" not in args[-1]},
                            "Config": {"Image": "stack-airflow:3", "Env": ["PATH=/bin", *self.account]}}])

    def test_uses_the_image_account_and_network_of_the_stack(self):
        airflow_launcher.main([])
        (install, _), (launch, options) = self.commands
        self.assertIn("venv --clear", " ".join(install))
        for command in (install, launch):
            self.assertIn("stack-airflow:3", command)
            self.assertEqual(command[command.index("--network") + 1], "merchantpulse_lakehouse_merchant_net")
        self.assertEqual(options["env"]["AWS_SECRET_ACCESS_KEY"], "never-print-me")
        self.assertNotIn("never-print-me", " ".join(launch))
        self.assertIn("DASHBOARD_TRINO_URL=http://trino:8080", launch)

    def test_passes_the_requested_last_day(self):
        airflow_launcher.main(["--end", "2026-11-30"])
        self.assertIn("INSIGHTS_END=2026-11-30", self.commands[-1][0])

    def test_reuses_the_python_environment_until_the_lock_changes(self):
        installed = self.root / ".insights-local/airflow-venv/requirements.lock"
        installed.parent.mkdir(parents=True)
        installed.write_text("numpy==1\n")
        airflow_launcher.main([])
        self.assertEqual(len(self.commands), 1)
        installed.write_text("numpy==0\n")
        airflow_launcher.main([])
        self.assertEqual(len(self.commands), 3)

    def test_says_what_is_missing_before_starting_anything(self):
        self.account.pop(1)
        with self.assertRaisesRegex(RuntimeError, "storage account"):
            airflow_launcher.main([])
        for service, reason in (("airflow-scheduler", "batch group"), ("trino", "trino .* not running")):
            self.stopped = {f"merchantpulse_lakehouse-{service}-1"}
            with self.subTest(service), self.assertRaisesRegex(RuntimeError, reason):
                airflow_launcher.main([])
        self.assertEqual(self.commands, [])


if __name__ == "__main__":
    unittest.main()
