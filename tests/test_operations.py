"""Tests for operations."""

import hashlib
import importlib.util
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from decimal import Decimal
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import yaml

from code_etl.streaming.payment_txn import require_retained_offsets
from dashboard import metrics
from dashboard.app import app
from dashboard.auth import local_client
from dashboard.cache import ResultCache
from tools import backup, dashboard_runtime, start
from tools import local_ops as ops
from tools.cdc import recovery, sandbox
from tools.monitoring import probes
from tools.monitoring.collector import Collector, Probe, configured_probes, format_metrics


class LocalOperations(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        directory = patch.object(ops, "directory", return_value=self.root)
        directory.start()
        self.addCleanup(directory.stop)

    def test_stop_only_owned_in_reverse_order_and_repeat(self):
        docker = Mock(return_value="current")
        for key in ("a", "c"):
            ops.save(self.root / f"{key}.json", "current")
        for _ in range(2):
            ops.stop_services("abc", dict(a="a", b="b", c="c"), docker, lambda _: "running healthy")
        self.assertEqual([call.args[-1] for call in docker.call_args_list if call.args[0] == "stop"], ["c", "a"])

    def test_external_restart(self):
        ops.save(self.root / "abc.json", "old")
        docker = Mock(return_value="new")
        with self.assertRaises(RuntimeError):
            ops.stop_services(["trino"], {"trino": "abc"}, docker, lambda _: "running")
        self.assertEqual(docker.call_count, 1)

    def launch(self):
        """A real launcher process with one real child, recorded the way start.py records them; returns both pids."""
        code = (
            "import subprocess, sys, time; from pathlib import Path; from tools import local_ops as ops; "
            f"ops.directory = lambda: Path({str(self.root)!r}); "
            "child = subprocess.Popen(['sleep', '60'], start_new_session=True); "
            "ops.save_session(29090, 29092, [child]); print(child.pid, flush=True); time.sleep(60)"
        )
        launcher = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True)
        self.addCleanup(launcher.stdout.close)
        self.addCleanup(launcher.wait)
        self.addCleanup(launcher.kill)
        child = int(launcher.stdout.readline())
        self.addCleanup(lambda: ops.describe(child) and os.kill(child, signal.SIGKILL))
        return launcher, child

    def test_processes_left_by_a_killed_launcher_are_stopped(self):
        launcher, child = self.launch()
        launcher.kill()
        launcher.wait()
        self.assertIsNotNone(ops.describe(child))
        with redirect_stdout(StringIO()) as out:
            ops.stop_dashboard(29090, 29092, start.wait)
        self.assertIsNone(ops.describe(child))
        self.assertIn(str(child), out.getvalue())
        self.assertFalse(ops.record(29090, 29092).exists())

    def test_leftovers_of_a_running_launcher_are_kept(self):
        _, child = self.launch()
        ops.clear_leftovers(29090, 29092, start.wait)
        self.assertIsNotNone(ops.describe(child))
        self.assertTrue(ops.record(29090, 29092).exists())

    def test_reused_pid_is_never_signalled(self):
        """After a crash or reboot both recorded pids may belong to other programs."""
        other = dict(pid=os.getpid(), identity=[str(Path.cwd()), "0"])
        ops.save(ops.record(29090, 29092), dict(other, children=[other]))
        with patch.object(ops.signal, "pidfd_send_signal") as send, patch.object(ops.os, "killpg") as kill:
            ops.stop_dashboard(29090, 29092, Mock())
        send.assert_not_called()
        kill.assert_not_called()

    def test_unknown_program_is_never_signalled(self):
        ops.save(ops.record(29090, 29092), ops.describe(os.getpid()))
        with patch.object(ops.signal, "pidfd_send_signal") as send, self.assertRaises(RuntimeError):
            ops.stop_dashboard(29090, 29092, Mock())
        send.assert_not_called()

    def test_concurrent_operation_fails(self):
        with ops.lock("containers"), self.assertRaises(RuntimeError), ops.lock("containers"):
            self.fail("unexpected concurrent access")


class StartTests(unittest.TestCase):
    def test_plan(self):
        self.assertEqual(start.plan("dashboard"), [])
        all_services = start.plan("all")
        self.assertEqual(len(set(all_services)), len(all_services))
        self.assertLess(all_services.index("minio"), all_services.index("trino"))
        self.assertFalse(
            {"source-seed", "airflow-init", "payment-txn-stream", "kafka-cdc-init", "mc"} & set(all_services)
        )

    def test_batch_starts_every_long_running_batch_service(self):
        # The scheduler and the DAG processor were left out, so the nightly pipeline did not run after a reboot.
        compose = yaml.safe_load((Path(__file__).resolve().parents[1] / "docker/docker-compose.yml").read_text())
        lasting = {
            name
            for name, service in compose["services"].items()
            if "batch" in service.get("profiles", []) and "healthcheck" in service
        }
        planned = start.plan("batch")
        self.assertIn("airflow-scheduler", lasting)
        self.assertEqual(lasting - set(planned), set())
        # The scheduler sends task state to the web server, so that one comes first.
        self.assertLess(planned.index("airflow-webserver"), planned.index("airflow-scheduler"))

    def test_missing_container_prevents_partial_start(self):
        with patch.object(start, "docker") as docker, self.assertRaises(RuntimeError):
            start.resume(["postgres", "trino"], {"postgres": "one"})
        docker.assert_not_called()

    def test_never_restart_running_container(self):
        with patch.object(start, "state", return_value="running healthy"), patch.object(start, "docker") as docker:
            start.resume(["trino"], {"trino": "one"})
        docker.assert_not_called()

    def test_port_conflict_does_not_launch(self):
        with (
            patch.object(start.runtime, "configure"),
            patch.object(start, "listening", return_value=True),
            patch.object(start, "http", return_value=False),
            # Never ask a dashboard that happens to run on this machine.
            patch.object(start.runtime, "session_matches", return_value=False),
            patch.object(start.subprocess, "Popen") as spawn,
            self.assertRaisesRegex(RuntimeError, "chế độ đăng nhập"),
        ):
            start.dashboard(8090, 8092)
        spawn.assert_not_called()


class DashboardStartupTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        previous = Path.cwd()
        os.chdir(self.root)
        self.addCleanup(os.chdir, previous)
        env = patch.dict(os.environ, {}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        local = self.root / ".dashboard"
        local.mkdir()
        (local / "users.json").write_text(json.dumps({"lan": {"role": "operator", "password": "kept"}}))
        (local / "session.key").write_text("k" * 64)
        (self.root / "frontend/src").mkdir(parents=True)
        self.source = self.root / "frontend/src/page.tsx"
        self.source.write_text("current dashboard")

    def test_default_requires_login_and_reuses_sqlite_after_reboot(self):
        from dashboard import accounts

        database = self.root / ".dashboard/auth.sqlite3"
        with patch.dict(os.environ, MP_DASHBOARD_AUTH_DB=str(database)):
            accounts.migrate(self.root / ".dashboard/users.json")
        before = database.read_bytes()
        dashboard_runtime.configure(8092)
        self.assertEqual(os.environ["MP_DASHBOARD_LOGIN"], "1")
        self.assertEqual(os.environ["DASHBOARD_PRODUCTION"], "1")
        self.assertEqual(os.environ["MP_DASHBOARD_AUTH_DB"], str(database))
        self.assertEqual(os.environ["MP_DASHBOARD_ORIGIN"], "http://127.0.0.1:8092")
        self.assertEqual(database.read_bytes(), before)

    def test_explicit_demo_and_dev_are_preserved(self):
        with patch.dict(os.environ, MP_DASHBOARD_LOGIN="0", DASHBOARD_PRODUCTION="0"):
            dashboard_runtime.configure(29092)
            self.assertEqual(os.environ["MP_DASHBOARD_LOGIN"], "0")
            self.assertEqual(os.environ["DASHBOARD_PRODUCTION"], "0")

    def test_explicit_storage_is_not_replaced_by_default(self):
        custom = self.root / ".dashboard/other.json"
        custom.write_text((self.root / ".dashboard/users.json").read_text())
        with patch.dict(os.environ, MP_DASHBOARD_USERS=str(custom), MP_DASHBOARD_AUTH_DB=""):
            dashboard_runtime.configure(8092)
            self.assertEqual(os.environ["MP_DASHBOARD_USERS"], str(custom))
            self.assertEqual(os.environ["MP_DASHBOARD_AUTH_DB"], "")

    def test_missing_account_store_does_not_fall_back_to_demo(self):
        (self.root / ".dashboard/users.json").unlink()
        with self.assertRaisesRegex(RuntimeError, "Chưa có tài khoản"):
            dashboard_runtime.configure(8092)
        self.assertEqual(os.environ["MP_DASHBOARD_LOGIN"], "1")

    def test_invalid_configured_database_is_not_created_or_replaced(self):
        database = self.root / "missing.sqlite3"
        with patch.dict(os.environ, MP_DASHBOARD_AUTH_DB=str(database)):
            with self.assertRaisesRegex(RuntimeError, "kho tài khoản"):
                dashboard_runtime.configure(8092)
        self.assertFalse(database.exists())

    def test_build_identity_changes_with_source_and_api_but_not_generated_types(self):
        initial = dashboard_runtime.fingerprint("http://127.0.0.1:8090")
        (self.root / "frontend/next-env.d.ts").write_text("generated types")
        self.assertEqual(dashboard_runtime.fingerprint("http://127.0.0.1:8090"), initial)
        self.assertNotEqual(dashboard_runtime.fingerprint("http://127.0.0.1:28090"), initial)
        self.source.write_text("updated dashboard")
        self.assertNotEqual(dashboard_runtime.fingerprint("http://127.0.0.1:8090"), initial)

    def test_build_runs_once_until_source_or_proxy_changes(self):
        def build(*args, **kwargs):
            root = self.root / "frontend/.next-production"
            root.mkdir()
            (root / "BUILD_ID").write_text("ready")
            (root / "routes-manifest.json").write_text("{}")

        with patch.object(dashboard_runtime.subprocess, "run", side_effect=build) as run:
            for api in ("http://127.0.0.1:8090", "http://127.0.0.1:8090", "http://127.0.0.1:28090"):
                dashboard_runtime.prepare_build(api, dashboard_runtime.fingerprint(api))
            self.assertEqual(run.call_count, 2)
            self.assertEqual(run.call_args.kwargs["env"]["API_INTERNAL_URL"], "http://127.0.0.1:28090")
            self.assertEqual(run.call_args.kwargs["env"]["DASHBOARD_PRODUCTION"], "1")

    def test_failed_build_restores_previous_artifact(self):
        root = self.root / "frontend/.next-production"
        root.mkdir()
        (root / "BUILD_ID").write_text("previous")
        with patch.object(dashboard_runtime.subprocess, "run", side_effect=RuntimeError("build failed")):
            with self.assertRaisesRegex(RuntimeError, "build failed"):
                dashboard_runtime.prepare_build("http://127.0.0.1:8090", "new")
        self.assertEqual((root / "BUILD_ID").read_text(), "previous")

    def test_running_demo_or_wrong_store_is_not_accepted_as_authenticated(self):
        os.environ.update(MP_DASHBOARD_LOGIN="1", MP_DASHBOARD_AUTH_DB="existing.sqlite3")
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        with patch.object(dashboard_runtime, "urlopen", return_value=response):
            for data, expected in (
                ({"user": {"name": "demo", "demo": True}, "registration": False}, False),
                ({"user": None, "registration": False}, False),
                ({"user": None, "registration": True}, True),
            ):
                response.read.return_value = json.dumps(data)
                self.assertEqual(dashboard_runtime.session_matches("http://127.0.0.1:8090"), expected)

    def test_mismatched_running_api_is_rejected_before_build_or_launch(self):
        with (
            patch.object(start, "listening", return_value=True),
            patch.object(start.runtime, "session_matches", return_value=False),
            patch.object(start.runtime, "prepare_build") as build,
            patch.object(start.subprocess, "Popen") as spawn,
            self.assertRaisesRegex(RuntimeError, "chế độ đăng nhập"),
        ):
            start.dashboard(8090, 8092)
        build.assert_not_called()
        spawn.assert_not_called()

    def test_mismatched_running_frontend_is_not_rebuilt_under_an_active_server(self):
        with (
            patch.object(start, "listening", return_value=True),
            patch.object(start.runtime, "session_matches", return_value=True),
            patch.object(start.runtime, "web_matches", return_value=False),
            patch.object(start.runtime, "prepare_build") as build,
            patch.object(start.subprocess, "Popen") as spawn,
            self.assertRaisesRegex(RuntimeError, "khác mã nguồn/cấu hình"),
        ):
            start.dashboard(8090, 8092)
        build.assert_not_called()
        spawn.assert_not_called()


class ApiTelemetryTests(unittest.TestCase):
    def setUp(self):
        self.client = local_client(app)
        metrics._COUNTERS.clear()
        metrics._HISTOGRAMS.clear()

    def test_metrics_disabled(self):
        with patch.dict("os.environ", {"MP_MONITORING_ENABLED": "0"}):
            self.assertEqual(self.client.get("/metrics").status_code, 404)

    def test_bounded_labels_correlation_and_cache(self):
        with patch.dict("os.environ", {"MP_MONITORING_ENABLED": "1"}):
            result = self.client.get("/api/dashboard/overview?merchant_id=BAD%21")
            self.assertEqual(result.status_code, 400)
            self.assertEqual(len(result.headers["X-Request-ID"]), 32)
            cache = ResultCache(name="test")
            cache.get_or_load("merchant-private", 60, lambda: 1)
            cache.get_or_load("merchant-private", 60, lambda: 2)
            output = self.client.get("/metrics").get_data(as_text=True)
        self.assertIn('route="/api/dashboard/<tab>"', output)
        self.assertIn('status="4xx"', output)
        self.assertIn('result="hit"', output)
        self.assertIn('result="miss"', output)
        self.assertIn("mp_api_request_duration_seconds_bucket", output)
        self.assertNotIn("BAD", output)
        self.assertNotIn("merchant-private", output)
        self.assertNotIn(result.headers["X-Request-ID"], output)


class ProbeTests(unittest.TestCase):
    def test_failed_observation_drops_values(self):
        probe = Probe("src", True, lambda: [probes.emit("mp_sample", 2)])
        self.assertIn(b"mp_sample 2", format_metrics(probe.run()))
        probe.collect = lambda: (_ for _ in ()).throw(RuntimeError("private"))
        failed = format_metrics(probe.run())
        self.assertIn(b'mp_target_up{target="src"} 0', failed)
        self.assertNotIn(b"mp_sample", failed)
        disabled = format_metrics(Probe("src", False, probe.collect).run())
        self.assertIn(b'mp_target_configured{target="src"} 0', disabled)
        self.assertNotIn(b"mp_target_up", disabled)

    def test_failed_slow_probe_is_retried_at_the_next_scrape(self):
        # It used to stay failed for the whole interval, so one timeout raised SourceProbeFailed for five minutes.
        collect = Mock(side_effect=[RuntimeError("busy"), [probes.emit("mp_sample", 2)], AssertionError("not cached")])
        probe = Probe("src", True, collect, interval=300)
        self.assertIn(b'mp_target_up{target="src"} 0', format_metrics(probe.run()))
        self.assertIn(b"mp_sample 2", format_metrics(probe.run()))
        self.assertIn(b"mp_sample 2", format_metrics(probe.run()))

    def test_api_probes_wait_for_a_busy_dashboard_but_not_past_the_scrape(self):
        with patch.object(probes, "read_http", return_value=b"{}") as read:
            probes.read_json("http://api")
        scrape = Path(__file__).resolve().parents[1].joinpath("docker/monitoring/prometheus.yml").read_text()
        limit = int(re.search(r"scrape_timeout: (\d+)s", scrape)[1])
        self.assertGreaterEqual(read.call_args.kwargs.get("timeout", 3), 8)
        self.assertLess(read.call_args.kwargs.get("timeout", 3), limit)

    def test_every_dag_with_a_clock_is_monitored(self):
        # daily_pipeline_dag replaced the separate DAGs but was missing here, so its failures raised no alert.
        timed = {
            path.stem
            for path in (Path(__file__).resolve().parents[1] / "airflow/dags").rglob("*_dag.py")
            if re.search(r'^    schedule="', path.read_text(), re.MULTILINE)
        }
        self.assertIn("daily_pipeline_dag", timed)
        self.assertEqual(timed - set(probes.DAGS), set())

    def test_cdc_probe_can_be_turned_off(self):
        def configured(**extra):
            with patch.dict(os.environ, {"MONITOR_API_URL": "http://api", **extra}):
                return {probe.name: probe.configured for probe in configured_probes()}

        self.assertTrue(configured()["cdc"])
        batch_only = configured(MONITOR_CDC_ENABLED="0")
        self.assertFalse(batch_only["cdc"])
        self.assertTrue(batch_only["batch"])

    def test_earlier_attempts_are_not_counted_as_tasks(self):
        # Airflow 3 keeps every attempt as a row; counting them reported 21 failed tasks where there were 6.
        with patch.object(probes, "db_query", side_effect=[[], [(None,)], [(0, 0, 6, 17, None)]]) as query:
            probes.airflow("test")
        read = [call.args[1] for call in query.call_args_list if "FROM task_instance" in call.args[1]]
        self.assertEqual([("working_set" in sql) for sql in read], [True])

    def test_batch_schedule_and_coverage(self):
        payload = dict(
            status="partial",
            coverage=dict(expected_days=2, complete_days=1, last_day="2026-11-29"),
            freshness=[dict(table_name="rpt_store_daily", gold_updated_at="2026-12-12 03:57:38.281 Asia/Ho_Chi_Minh")],
        )
        with patch.object(probes, "read_json", return_value=payload):
            output = format_metrics(probes.batch("test", True, 6, now=datetime(2026, 12, 2, 7, tzinfo=probes.TZ)))
        self.assertIn(b"mp_batch_missing_days 1", output)
        self.assertIn(b"mp_batch_schedule_days_behind 2", output)

    def test_cdc_idle_is_verified_and_never_inferred_from_stale(self):
        now = datetime.now(probes.TZ)
        data = dict(
            status="fresh",
            generated_at=now.isoformat(),
            source_watermark_at=now.isoformat(),
            projection_updated_at=now.isoformat(),
            freshness_threshold_seconds=180,
            latest_event_at=(now - timedelta(minutes=5)).isoformat(),
        )
        with patch.object(probes, "read_json", return_value=data):
            self.assertIn(b"mp_cdc_source_idle 1", format_metrics(probes.cdc("test")))
        data["status"] = "stale"
        with patch.object(probes, "read_json", return_value=data):
            self.assertNotIn(b"mp_cdc_source_idle", format_metrics(probes.cdc("test")))

    def test_progress_requires_verified_proof(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "proof.json"
            data = dict(
                passed=True,
                kafka_end=15,
                checkpoint={"end_offset": 15},
                lag=0,
                observed_at="2026-12-20T03:20:00+00:00",
                session_token="private",
            )
            path.write_text(json.dumps(data))
            self.assertIn(b"mp_cdc_verified_offset_lag 0", format_metrics(probes.progress(path)))
            data["lag"] = 1
            path.write_text(json.dumps(data))
            self.assertRaises(ValueError, probes.progress, path)

    def test_alert_receiver_keeps_firing_and_resolved_without_arbitrary_payload(self):
        with tempfile.TemporaryDirectory() as td, patch.dict("os.environ", {"MONITOR_ALERT_PATH": td + "/alerts.json"}):
            collector = Collector()
            item = dict(status="firing", labels={"alertname": "Example", "severity": "warning", "private": "x"})
            collector.record_alerts({"alerts": [item]})
            collector.record_alerts({"alerts": [dict(item, status="resolved")]})
            data = json.loads(collector.alerts())
            self.assertEqual([e["status"] for e in data], ["firing", "resolved"])
            self.assertNotIn("private", collector.alerts().decode())
            collector.pool.shutdown()


class BatchTelemetryTests(unittest.TestCase):
    def test_job_events_preserve_success_and_failure_flags(self):
        from code_etl import run_job

        spec = SimpleNamespace(name="test", type="gold_sql", schema="gold", table="test")
        ctx = SimpleNamespace(run_id="run-test", cob_dt="2026-11-30")
        with (
            patch.object(run_job, "job_class") as job_class,
            patch.object(run_job.flags, "write_flag") as flag,
            patch.object(run_job, "event") as event,
        ):
            job = job_class.return_value.return_value
            job.run.return_value = 12
            run_job.run_one(spec, ctx, "daily")
            self.assertEqual([call.args[4] for call in flag.call_args_list], ["R", "S"])
            self.assertEqual({call.args[0] for call in flag.call_args_list}, {"daily"})
            self.assertEqual([call.args[2] for call in event.call_args_list], ["job_started", "job_succeeded"])
            self.assertEqual(event.call_args.kwargs["rows"], 12)
            self.assertEqual(event.call_args.kwargs["run_id"], "run-test")

            flag.reset_mock()
            event.reset_mock()
            job.run.side_effect = RuntimeError("failed fixture")
            with self.assertRaises(RuntimeError):
                run_job.run_one(spec, ctx, "daily")
            self.assertEqual([call.args[4] for call in flag.call_args_list], ["R"])
            self.assertEqual([call.args[2] for call in event.call_args_list], ["job_started", "job_failed"])
            self.assertEqual(event.call_args.kwargs["error_class"], "RuntimeError")

    def test_flag_name_is_optional_and_defaults_to_the_history_load(self):
        from code_etl.run_job import parse_args

        base = ["--configs", "gold", "--cob_dt", "2026-11-30"]
        self.assertIsNone(parse_args(base).write_flags)
        self.assertEqual(parse_args([*base, "--write_flags"]).write_flags, "history_load")
        self.assertEqual(parse_args([*base, "--write_flags", "daily_pipeline_dag"]).write_flags, "daily_pipeline_dag")


spec = importlib.util.spec_from_file_location(
    "isolated_stack", Path(__file__).resolve().parents[1] / "tools/acceptance/isolated_stack.py"
)

isolated_stack = importlib.util.module_from_spec(spec)

spec.loader.exec_module(isolated_stack)


class IsolationGuards(unittest.TestCase):
    def test_invalid_memory_rejected_before_creating_session(self):
        for mib in (0, 1799, 8193):
            with self.assertRaisesRegex(ValueError, "MiB"):
                isolated_stack.initialize("mp_f3_demo", 33000, trino_memory_mib=mib)

    def test_explicit_subnets(self):
        self.assertEqual(isolated_stack.network_config(None), {})
        pools = ["10.231.121.0/24", "10.231.122.0/24"]
        networks = isolated_stack.network_config(pools)["networks"]
        self.assertEqual(networks["merchant_net"]["ipam"]["config"][0]["subnet"], pools[0])
        for invalid in (pools[:1], pools[:1] * 2, [pools[0], "8.8.8.0/24"], [pools[0], "127.0.0.0/24"]):
            with self.assertRaises(ValueError):
                isolated_stack.network_config(invalid)

    def test_existing_project_assets_are_refused(self):
        for existing in range(3):
            with (
                self.subTest(asset=existing),
                patch.object(
                    isolated_stack, "command", side_effect=["" for _ in range(existing)] + ["existing-asset\n"]
                ) as command,
            ):
                with self.assertRaisesRegex(RuntimeError, "already has Docker assets"):
                    isolated_stack.require_empty_project("p6-fixture")
                self.assertEqual(command.call_count, existing + 1)

    def test_existing_session_never_overwrites_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            secret = root / "runtime.env"
            secret.write_text("keep-existing-credentials")
            with patch.object(isolated_stack, "ROOT", root), patch.object(isolated_stack, "command") as command:
                with self.assertRaisesRegex(RuntimeError, "not empty"):
                    isolated_stack.initialize("p6-fixture", 20000)
                command.assert_not_called()
            self.assertEqual(secret.read_text(), "keep-existing-credentials")

    def test_dirty_checkout_is_refused_before_docker_access(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(isolated_stack, "ROOT", Path(tmp)),
            patch.object(isolated_stack, "command", return_value=" M docs/local.md\n") as command,
        ):
            with self.assertRaisesRegex(RuntimeError, "clean committed checkout"):
                isolated_stack.initialize("p6-fixture", 20000)
            self.assertEqual(command.call_args.args[0], ["git", "status", "--porcelain"])
            self.assertEqual(command.call_count, 1)

    def test_session_inside_source_is_refused(self):
        inside = isolated_stack.CLONE / "docker/session"
        with patch.object(isolated_stack, "ROOT", inside), patch.object(isolated_stack, "command") as command:
            with self.assertRaisesRegex(ValueError, "outside source"):
                isolated_stack.initialize("p6-fixture", 20000)
            command.assert_not_called()

    def test_session_cannot_cross_checkout_or_commit(self):
        with patch.object(isolated_stack, "SESSION", {"clone": "/different/checkout", "candidate": "abc"}):
            with self.assertRaisesRegex(RuntimeError, "different checkout"):
                isolated_stack.require_session()
        session = {"clone": str(isolated_stack.CLONE), "candidate": "abc"}
        with (
            patch.object(isolated_stack, "SESSION", session),
            patch.object(isolated_stack, "command", return_value="def\n"),
        ):
            with self.assertRaisesRegex(RuntimeError, "commit changed"):
                isolated_stack.require_session()

    def test_every_sample_secret_is_replaced(self):
        template = (isolated_stack.CLONE / "docker/.env.example").read_text().splitlines()
        values = dict(isolated_stack.settings(isolated_stack.runtime_env(template, {}).splitlines()))
        placeholders = {key for key, value in isolated_stack.settings(template) if value.lower().startswith("replace")}
        self.assertEqual([key for key in placeholders if values[key].lower().startswith("replace")], [])
        self.assertGreaterEqual(len(values["AIRFLOW__API_AUTH__JWT_SECRET"]), 64)

    def test_generated_secrets_are_redacted(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = Path(tmp) / "runtime.env"
            env.write_text(
                "CORE_PASSWORD=private-password\nPII_HASH_SALT=private-salt\n"
                "AIRFLOW__CORE__FERNET_KEY=private-fernet\nAIRFLOW__API_AUTH__JWT_SECRET=private-jwt\n"
                "CORE_USER=fixture-user\n"
            )
            with patch.object(isolated_stack, "SESSION", {"env_file": str(env)}):
                self.assertEqual(
                    isolated_stack.sanitize("private-password/private-salt/private-fernet/private-jwt/fixture-user"),
                    "[REDACTED]/[REDACTED]/[REDACTED]/[REDACTED]/fixture-user",
                )


class P9Isolation(unittest.TestCase):
    def test_trace_preserves_decimal_money_and_ignores_display_scale(self):
        for literal in ("1.00", "1.10", "9999999999999999.99"):
            source = json.loads('{"amount":' + literal + "}", parse_float=Decimal)
            self.assertEqual(sandbox.canonical_row(source), sandbox.canonical_row({"amount": Decimal(literal)}))
            self.assertEqual(sandbox.canonical_row(source)["amount"], literal)

    def test_rejects_baseline_names_before_docker_access(self):
        with patch.object(sandbox, "run") as run:
            with self.assertRaises(ValueError):
                sandbox.initialize(Path("/tmp/p9/session.json"), "merchantpulse_lakehouse")
            run.assert_not_called()

    def test_preserves_existing_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "session.json"
            path.write_text("original")
            with patch.object(sandbox, "run") as run:
                with self.assertRaisesRegex(RuntimeError, "new/empty"):
                    sandbox.initialize(path, "merchantpulse_p9_demo_test")
                run.assert_not_called()
            self.assertEqual(path.read_text(), "original")

    def demo(self, tmp):
        demo = object.__new__(sandbox.Demo)
        demo.s = {"project": "merchantpulse_p9_demo_test", "token": "session-token"}
        demo.config = Path(tmp) / "compose.json"
        demo.config.write_text(json.dumps({"volumes": {"source": {"name": "merchantpulse_p9_demo_test_source"}}}))
        return demo

    def test_reset_requires_exact_project_acknowledgement(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(sandbox, "run") as run:
            with self.assertRaises(ValueError):
                self.demo(tmp).reset("merchantpulse_lakehouse")
            run.assert_not_called()

    def test_reset_rejects_foreign_volume_before_stop_or_delete(self):
        for labels in (
            {},
            {sandbox.LABEL: "another-session"},
            {sandbox.LABEL: "session-token", "com.docker.compose.project": "baseline"},
        ):
            with (
                tempfile.TemporaryDirectory() as tmp,
                patch.object(sandbox, "run", return_value=json.dumps([{"Labels": labels}])) as run,
                patch.object(sandbox.Demo, "stop") as stop,
            ):
                with self.assertRaisesRegex(RuntimeError, "unowned volume"):
                    self.demo(tmp).reset("merchantpulse_p9_demo_test")
                stop.assert_not_called()
                self.assertEqual(run.call_count, 1)
                self.assertEqual(run.call_args.args[0][:3], ["docker", "volume", "inspect"])

    def test_reset_rejects_volume_attached_to_another_project(self):
        own = {sandbox.LABEL: "session-token", "com.docker.compose.project": "merchantpulse_p9_demo_test"}
        foreign = {sandbox.LABEL: "session-token", "com.docker.compose.project": "baseline"}
        results = [
            json.dumps([{"Labels": own}]),
            "",
            "foreign-container",
            json.dumps([{"Config": {"Labels": foreign}}]),
        ]
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(sandbox, "run", side_effect=results) as run,
            patch.object(sandbox.Demo, "stop") as stop,
        ):
            with self.assertRaisesRegex(RuntimeError, "outside this session"):
                self.demo(tmp).reset("merchantpulse_p9_demo_test")
            stop.assert_not_called()
            self.assertFalse(any("rm" in call.args[0] for call in run.call_args_list))

    def test_changed_compose_is_rejected_before_any_docker_access(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(sandbox, "run") as run:
            path = Path(tmp) / "session.json"
            path.write_text(
                json.dumps(
                    {
                        "checkout": str(sandbox.ROOT),
                        "project": "merchantpulse_p9_demo_test",
                        "compose_sha256": "original-hash",
                    }
                )
            )
            (path.parent / "compose.json").write_text("changed")
            with self.assertRaisesRegex(RuntimeError, "Compose changed"):
                sandbox.Demo(path)
            run.assert_not_called()

    def test_probe_rejects_sql_injection(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(sandbox.Demo, "pg") as pg:
            with self.assertRaises(ValueError):
                self.demo(tmp).probe("P9_'); DELETE FROM core.payment_txn; --")
            pg.assert_not_called()

    def test_resume_refuses_missing_slot_or_connect_offsets_before_starting_worker(self):
        for slot in ("0", "1"):
            with (
                tempfile.TemporaryDirectory() as tmp,
                patch.object(sandbox, "capacity"),
                patch.object(sandbox.Demo, "dc") as dc,
                patch.object(sandbox.Demo, "pg", return_value=slot),
                patch.object(sandbox.Demo, "kafka", return_value="mp_connect_offsets:0:0"),
            ):
                demo = self.demo(tmp)
                demo.s["initialized"] = True
                with self.assertRaisesRegex(RuntimeError, "slot missing|offsets missing"):
                    demo.start()
                self.assertFalse(any("connect" in call.args for call in dc.call_args_list))


class RecoveryGuards(unittest.TestCase):
    def test_changed_runtime_contract_is_rejected_before_docker_mutation(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(recovery, "run") as run:
            folder = Path(tmp)
            manifest = self.fixture(folder)
            manifest["runtime_contract_sha256"] = {"contract": "different"}
            (folder / "manifest.json").write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "ETL/schema"):
                recovery.restore(folder, folder / "session.json", "merchantpulse_p9_demo_restore")
            run.assert_not_called()

    def test_saved_checkpoint_gap_fails_before_sink_writes(self):
        with tempfile.TemporaryDirectory() as tmp:
            checkpoint = Path(tmp)
            (checkpoint / "commits").mkdir()
            (checkpoint / "offsets").mkdir()
            (checkpoint / "commits/4").write_text("v1\n{}")
            (checkpoint / "offsets/4").write_text('v1\n{}\n{"cdc.core.payment_txn":{"0":12}}')
            self.assertEqual(require_retained_offsets(checkpoint, 12), 12)
            with self.assertRaisesRegex(ValueError, "retention gap"):
                require_retained_offsets(checkpoint, 13)

    def fixture(self, folder):
        data = b"archive fixture"
        records = {}
        for key in recovery.VOLUMES:
            (folder / (key + ".tar")).write_bytes(data)
            records[key] = {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
        configs = {}
        for name in ("cutover.json", "reconciliation.json", "consumer.json"):
            (folder / name).write_bytes(b"{}")
            configs[name] = hashlib.sha256(b"{}").hexdigest()
        manifest = {"version": 1, "archives": records, "configuration_sha256": configs}
        (folder / "manifest.json").write_text(json.dumps(manifest))
        return manifest

    def test_corruption_is_rejected_before_docker_mutation(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(recovery, "run") as run:
            folder = Path(tmp)
            self.fixture(folder)
            (folder / "source.tar").write_bytes(b"damaged")
            with self.assertRaisesRegex(ValueError, "Corrupt"):
                recovery.restore(folder, folder / "session.json", "merchantpulse_p9_demo_restore")
            run.assert_not_called()

    def test_incomplete_volume_set_is_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            manifest = self.fixture(folder)
            del manifest["archives"]["sink"]
            (folder / "manifest.json").write_text(json.dumps(manifest))
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                recovery.validate_backup(folder)

    def test_backup_requires_explicit_frozen_writers(self):
        with patch.object(recovery, "run") as run:
            with self.assertRaisesRegex(ValueError, "Freeze"):
                recovery.backup(Mock(), Path("/tmp/backup"), False)
            run.assert_not_called()

    def test_live_or_foreign_volume_cannot_be_archived(self):
        with tempfile.TemporaryDirectory() as tmp:
            demo = Mock()
            demo.s = {"project": "merchantpulse_p9_demo_test", "token": "own"}
            demo.config = Path(tmp) / "compose.json"
            demo.config.write_text(
                json.dumps({"volumes": {k: {"name": demo.s["project"] + "_" + k} for k in recovery.VOLUMES}})
            )
            own = {recovery.LABEL: "own", "com.docker.compose.project": demo.s["project"]}
            for results in ([json.dumps([{"Labels": {}}])], [json.dumps([{"Labels": own}]), "running-id"]):
                with patch.object(recovery, "run", side_effect=results):
                    with self.assertRaisesRegex(ValueError, "foreign|stopped"):
                        recovery.owned_volumes(demo)


class OffMachineBackup(unittest.TestCase):
    CATALOG = ["s3://lakehouse/silver/a/metadata/2.metadata.json", "s3://lakehouse/gold/b/metadata/1.metadata.json"]

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for target in (patch.object(backup, "ROOT", self.root), patch.object(ops, "directory", return_value=self.root)):
            target.start()
            self.addCleanup(target.stop)

    def settings(self, text, mode=0o600):
        path = self.root / ".env.backup"
        path.write_text(text)
        path.chmod(mode)
        return path

    def test_unsafe_settings_are_refused(self):
        good = "RESTIC_REPOSITORY=s3:https://backup.example/mp\nRESTIC_PASSWORD=" + "x" * 20
        self.assertEqual(backup.config(self.settings(good))["RESTIC_REPOSITORY"], "s3:https://backup.example/mp")
        for text, mode, reason in (
            (good, 0o644, "người khác đọc được"),
            ("RESTIC_PASSWORD=" + "x" * 20, 0o600, "RESTIC_REPOSITORY"),
            ("RESTIC_REPOSITORY=/mnt/backup\nRESTIC_PASSWORD=" + "x" * 20, 0o600, "chính máy này"),
            ("RESTIC_REPOSITORY=s3:https://a/b\nRESTIC_PASSWORD=short", 0o600, "16 ký tự"),
        ):
            with self.subTest(reason), self.assertRaisesRegex(backup.BackupError, reason):
                backup.config(self.settings(text, mode))

    def test_every_catalog_pointer_must_be_in_the_copy(self):
        listing = "\n".join(json.dumps({"path": "/backup/minio/" + name[5:] + "/xl.meta"}) for name in self.CATALOG)
        self.assertEqual(backup.missing_metadata(self.CATALOG, listing), [])
        self.assertEqual(backup.missing_metadata(self.CATALOG, listing.splitlines()[0]), self.CATALOG[1:])

    def parts(self, *, running=(), maintenance="0", listing=CATALOG):
        answers = {"state = 'running'": list(running), "count(*)": [maintenance], "to_regclass": [""],
                   "metadata_location": self.CATALOG}
        stack = Mock(spec=backup.Stack, project="demo")
        stack.volume.side_effect = lambda name: "demo_" + name
        stack.sql.side_effect = lambda _, query: next(rows for text, rows in answers.items() if text in query)
        restic = Mock(spec=backup.Restic)
        summary = dict(snapshot_id="abcdef0123", total_bytes_processed=2, data_added_packed=1, total_duration=1.0)
        paths = "\n".join(json.dumps({"path": "/backup/minio/" + name[5:] + "/xl.meta"}) for name in listing)
        restic.side_effect = lambda *args, **_: {"backup": json.dumps(summary), "ls": paths}.get(args[0], "")
        restic.latest.return_value = {"short_id": "abcdef01", "id": "abcdef0123"}
        return stack, restic

    def attempt(self, stack, restic):
        with patch.object(backup, "dump_all", return_value={}) as dumps, patch.object(backup, "run", return_value="r"):
            try:
                return backup.backup(stack, restic), dumps
            except backup.BackupError as error:
                return str(error), dumps

    def test_only_a_complete_copy_is_marked_usable(self):
        tagged = ("tag", "--add", backup.VERIFIED, "abcdef0123")
        for expected, parts in (
            (None, self.parts()),
            ("thiếu metadata", self.parts(listing=self.CATALOG[:1])),
            ("có thể đã xóa file", self.parts(maintenance="1")),
        ):
            with self.subTest(expected):
                result, _ = self.attempt(*parts)
                calls = [call.args for call in parts[1].call_args_list]
                self.assertEqual(tagged in calls, expected is None)
                self.assertTrue(result["snapshot"] if expected is None else expected in result)

    def test_running_dag_stops_the_backup_before_any_dump(self):
        stack, restic = self.parts(running=["daily_pipeline_dag"])
        result, dumps = self.attempt(stack, restic)
        self.assertIn("daily_pipeline_dag", result)
        dumps.assert_not_called()
        restic.assert_not_called()

    def test_plain_dumps_do_not_stay_on_disk(self):
        self.attempt(*self.parts(listing=[]))
        self.assertEqual(list(self.root.iterdir()), [])

    def test_restore_never_touches_a_stack_with_data(self):
        def docker(args, **_):
            return {"ps": "", "volume": "demo_minio-data\ndemo_postgres-data", "run": "lakehouse"}[args[1]]

        _, restic = self.parts()
        with patch.object(backup, "run", side_effect=docker) as run:
            with self.assertRaisesRegex(backup.BackupError, "đã có dữ liệu"):
                backup.restore(backup.Stack("demo"), restic, ["docker", "compose"])
        self.assertFalse([call for call in run.call_args_list if "compose" in call.args[0]])
        restic.assert_not_called()

    def test_store_is_created_only_when_it_is_really_missing(self):
        # What restic 0.20.0 prints; it retries a missing bucket for 15 minutes unless it is stopped.
        stopped = "signal terminated received, cleaning up\nFatal: unable to open config file: context canceled\ns3:x"
        retry = "Stat(<config/>) returned error, retrying after 48.1s: "
        for error, created in (
            ("Fatal: repository does not exist\nIs there a repository at the following location?\nsftp:x", True),
            (f"{retry}Stat: The specified bucket does not exist\n{stopped}", True),
            (f"{retry}dial tcp: connection refused\n{stopped}", False),
            ("Fatal: wrong password or no key found", False),
        ):
            calls = []

            def docker(args, error=error, calls=calls, **_):
                calls.append(args)
                return Mock(returncode=int("config" in args), stderr=error.encode(), stdout=b"")

            path = self.settings("RESTIC_REPOSITORY=s3:https://backup.example/mp\nRESTIC_PASSWORD=" + "x" * 20)
            with self.subTest(error), patch("subprocess.run", side_effect=docker), patch("builtins.print"):
                if created:
                    backup.Restic(path).ensure()
                else:
                    with self.assertRaisesRegex(backup.BackupError, "connection refused|wrong password"):
                        backup.Restic(path).ensure()
                self.assertEqual("init" in calls[-1], created)
                self.assertIn("timeout", calls[0])

    def test_restored_files_keep_the_access_their_readers_need(self):
        restic = Mock(spec=backup.Restic)
        restic.command.side_effect = lambda *args: ["printf", args[-1]]
        backup.restore_local(restic, "abc", {"cases.sqlite3": {}, "users.json": {}})
        modes = {name: (self.root / path).stat().st_mode & 0o777 for name, (path, _) in backup.LOCAL.items()}
        # Airflow runs as another user and reads the KPI thresholds; password hashes stay private.
        self.assertEqual(modes, {"cases.sqlite3": 0o644, "users.json": 0o600})
        self.assertEqual((self.root / "artifacts/workflow").stat().st_mode & 0o555, 0o555)
        self.assertEqual((self.root / ".dashboard").stat().st_mode & 0o777, 0o700)
        self.assertEqual((self.root / ".dashboard/users.json").read_text(), "/backup/dumps/users.json")

    def test_reads_whichever_catalog_is_in_use(self):
        # The upgrade steps ask for a backup before the catalog changes, with the new code already checked out.
        for old_list, table in (("iceberg_tables", "FROM iceberg_tables"), ("", "FROM tabular")):
            stack = Mock(spec=backup.Stack)
            stack.sql.side_effect = lambda _, query, old=old_list: [old] if "to_regclass" in query else [query]
            with self.subTest(table):
                self.assertIn(table, backup.catalog_pointers(stack)[0])

    def test_unverified_copy_is_never_restored(self):
        restic = Mock(return_value=json.dumps([dict(time="1", short_id="ab", id="abc", tags=[])]))
        with self.assertRaisesRegex(backup.BackupError, "chưa đạt kiểm tra"):
            backup.Restic.latest(restic, "abc")


if __name__ == "__main__":
    unittest.main()
