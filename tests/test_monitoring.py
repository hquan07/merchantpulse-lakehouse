import json
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from dashboard import metrics
from dashboard.app import app
from dashboard.cache import ResultCache
from tools.monitoring import probes
from tools.monitoring.collector import Collector, Probe, format_metrics


class ApiTelemetryTests(unittest.TestCase):
    def setUp(self):
        self.client = app.test_client()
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
            run_job.run_one(spec, ctx, True)
            self.assertEqual([call.args[4] for call in flag.call_args_list], ["R", "S"])
            self.assertEqual([call.args[2] for call in event.call_args_list], ["job_started", "job_succeeded"])
            self.assertEqual(event.call_args.kwargs["rows"], 12)
            self.assertEqual(event.call_args.kwargs["run_id"], "run-test")

            flag.reset_mock()
            event.reset_mock()
            job.run.side_effect = RuntimeError("failed fixture")
            with self.assertRaises(RuntimeError):
                run_job.run_one(spec, ctx, True)
            self.assertEqual([call.args[4] for call in flag.call_args_list], ["R"])
            self.assertEqual([call.args[2] for call in event.call_args_list], ["job_started", "job_failed"])
            self.assertEqual(event.call_args.kwargs["error_class"], "RuntimeError")
