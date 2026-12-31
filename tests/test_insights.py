"""Tests for insights."""

import hashlib
import json
import sys
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from flask import Flask

from dashboard.insights import register
from dashboard.trino import QueryError
from tools.insights import pipeline, publish
from tools.insights.anomaly import signals
from tools.insights.features import build_features
from tools.insights.incidents import group_incidents
from tools.insights.readiness import profile, queries, window


class AnomalyTests(unittest.TestCase):
    def row(self):
        return dict(
            merchant_id="M1",
            mcc_code="1",
            data_date="2026-11-30",
            eligibility="eligible",
            reference_support=4,
            revenue="1000000",
            revenue_baseline=10000000,
            revenue_mad=100000,
            txn_count=50,
            txn_count_baseline=52,
            txn_count_mad=5,
            failed_txn_count=2,
            failed_rate=2 / 52,
            failed_rate_baseline=0.03,
            failed_rate_mad=0.01,
            refund_amount_rate=0,
            refund_amount_rate_baseline=0,
            refund_amount_rate_mad=0,
            days_since_last_success=1,
            active_days_30d_prior=28,
        )

    def test_explained_revenue_drop(self):
        result = signals(self.row())
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["reason"], "REVENUE_DROP")
        self.assertEqual(result[0]["severity"], "high")
        self.assertEqual(result[0]["transaction_support"], 52)

    def test_missing_and_low_volume_suppressed(self):
        for status in ("missing", "low_volume", "insufficient_history"):
            row = self.row()
            row["eligibility"] = status
            self.assertEqual(signals(row), [])

    def test_mad_zero_fallback(self):
        row = self.row()
        row["revenue_mad"] = 0
        result = signals(row)
        self.assertEqual(result[0]["method"], "absolute_deviation_fallback")
        self.assertIsNone(result[0]["robust_z"])

    def test_small_rate_support(self):
        row = self.row()
        row.update(revenue="10000000", txn_count=1, failed_txn_count=2, failed_rate=2 / 3)
        self.assertNotIn("FAILED_RATE_SPIKE", [r["reason"] for r in signals(row)])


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
            deep_learning={
                "promoted": False,
                "validation_curve": [1.1, 0.2],
                "second_seed": {"seed": 43, "validation_curve": [1.2, 0.3]},
            },
            artifact_sha256="internal",
            forecast={"unrelated": True},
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


class IncidentTests(unittest.TestCase):
    def test_consecutive_days_group_and_gap_splits(self):
        def signal(day):
            return dict(merchant_id="M1", reason="REVENUE_DROP", data_date=day, severity="medium", score=4)

        rows = [signal("2026-11-01"), signal("2026-11-02"), signal("2026-11-04")]
        first = group_incidents(rows)
        self.assertEqual(len(first), 2)
        self.assertEqual(first[0]["duration_days"], 2)
        self.assertEqual(first[0]["first_date"], "2026-11-01")
        self.assertEqual(first, group_incidents(list(reversed(rows))))
        self.assertEqual(first[0]["incident_id"], group_incidents(rows + [signal("2026-11-05")])[0]["incident_id"])


def fixture(days=36):
    return [
        dict(
            merchant_id="M1",
            data_date=str(date(2026, 10, 1) + timedelta(days=i)),
            mcc_code="1",
            status="ACTIVE",
            onboard_date="2024-01-01",
            revenue="100.00",
            refund_amount="200.00",
            txn_count=10,
            failed_txn_count=2,
            refund_count=1,
            pos_txn_count=7,
            qr_txn_count=3,
        )
        for i in range(days)
    ]


class FeatureTests(unittest.TestCase):
    def test_causal_reference(self):
        rows = fixture()
        complete = {r["data_date"] for r in rows}
        first = list(build_features(rows, complete))
        rows[-1]["revenue"] = "999999.00"
        second = list(build_features(rows, complete))
        self.assertEqual(first[:-1], second[:-1])
        self.assertEqual(second[-1]["revenue_baseline"], 100)
        self.assertEqual(second[-1]["reference_support"], 4)
        self.assertEqual(second[-1]["revenue_30d_prior"], "3000.00")
        self.assertEqual(second[-1]["eligibility"], "eligible")

    def test_missing_is_not_zero(self):
        rows = fixture()
        rows[15]["revenue"] = None
        complete = {r["data_date"] for r in rows} - {rows[15]["data_date"]}
        output = list(build_features(rows, complete))
        self.assertIsNone(output[15]["revenue"])
        self.assertEqual(output[15]["eligibility"], "missing")
        self.assertEqual(output[28]["eligibility"], "insufficient_history")
        rows[15]["txn_count"] = None
        output = list(build_features(rows, {r["data_date"] for r in rows}))
        self.assertEqual(output[15]["txn_count"], 0)

    def test_rates_and_zero_denominators(self):
        rows = fixture(2)
        for name in ("txn_count", "failed_txn_count", "pos_txn_count", "qr_txn_count"):
            rows[1][name] = 0
        rows[1]["revenue"] = "0"
        output = list(build_features(rows, {r["data_date"] for r in rows}))
        self.assertAlmostEqual(output[0]["failed_rate"], 2 / 12)
        self.assertEqual(output[0]["refund_amount_rate"], 2)
        self.assertIsNone(output[1]["failed_rate"])
        self.assertIsNone(output[1]["refund_amount_rate"])
        self.assertEqual(output[1]["days_since_last_success"], 1)

    def test_inactive_merchant_excluded(self):
        rows = fixture()
        rows[-1]["status"] = "CLOSED"
        output = list(build_features(rows, {r["data_date"] for r in rows}))
        self.assertEqual(output[-1]["eligibility"], "inactive")

    def test_duplicate_rejected(self):
        rows = fixture(1) * 2
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            list(build_features(rows, {rows[0]["data_date"]}))


class PublicationTests(unittest.TestCase):
    def fixture(self, root):
        features = root / "features"
        models = root / "models"
        features.mkdir()
        models.mkdir()
        (features / "features.jsonl").write_text("")
        (features / "manifest.json").write_text(
            json.dumps(
                dict(
                    input_fingerprint="x",
                    source_snapshots={},
                    sha256=hashlib.sha256(b"").hexdigest(),
                    data_start="2026-10-01",
                    data_end="2026-11-30",
                )
            )
        )
        (models / "run.json").write_text(json.dumps(dict(status="EVALUATED", input_fingerprint="x")))
        return features, models

    def test_failed_quality_prevents_all_writes(self):
        with tempfile.TemporaryDirectory() as temporary:
            features, models = self.fixture(Path(temporary))
            with (
                patch.object(sys, "argv", ["publish", "--models", str(models), "--features", str(features)]),
                patch.dict("os.environ", INSIGHTS_LOCK_PATH=str(Path(temporary) / "test.lock")),
                patch.object(publish, "snapshots", return_value={}),
                patch.object(publish, "Trino") as client,
                patch.object(publish, "execute") as execute,
                patch.object(publish, "bulk_write") as bulk,
            ):
                client.return_value.query.return_value = []
                with self.assertRaisesRegex(ValueError, "SCHEMA"):
                    publish.main()
                execute.assert_not_called()
                bulk.assert_not_called()
                self.assertFalse((models / "published.json").exists())

    def test_failed_staging_is_not_published(self):
        with tempfile.TemporaryDirectory() as temporary:
            features, models = self.fixture(Path(temporary))
            calls = []

            class Client:
                def query(self, sql):
                    return []

            def execute(sql, url):
                calls.append(sql)
                if sql.startswith("INSERT INTO lakehouse.ml.insight_results"):
                    raise RuntimeError("injected write failure")

            record = dict(merchant_id="M1", data_date="2026-11-30", mcc_code="1")
            with (
                patch.object(sys, "argv", ["publish", "--models", str(models), "--features", str(features)]),
                patch.object(publish, "Trino", return_value=Client()),
                patch.object(publish, "snapshots", return_value={}),
                patch.object(publish, "require_quality", return_value="checked"),
                patch.object(publish, "records", return_value=iter([("alerts", record)])),
                patch.object(publish, "execute", execute),
                patch.object(publish, "bulk_write", side_effect=RuntimeError("injected write failure")),
            ):
                with self.assertRaisesRegex(RuntimeError, "injected"):
                    publish.main()
            self.assertFalse(any(sql.startswith("INSERT INTO lakehouse.ml.insight_runs") for sql in calls))
            self.assertFalse(any(sql.startswith("INSERT INTO lakehouse.ml.insight_activations") for sql in calls))
            self.assertFalse((models / "published.json").exists())

    def test_activation_retry_does_not_reinsert_results(self):
        with tempfile.TemporaryDirectory() as temporary:
            features, models = self.fixture(Path(temporary))
            calls = []

            class Client:
                def query(self, sql):
                    if "SELECT run_id,manifest" in sql:
                        return [dict(run_id="old", manifest=json.dumps(dict(row_count=1)))]
                    return [dict(n=0 if "insight_activations" in sql else 1)]

            with (
                patch.object(sys, "argv", ["publish", "--models", str(models), "--features", str(features)]),
                patch.object(publish, "Trino", return_value=Client()),
                patch.object(publish, "snapshots", return_value={}),
                patch.object(publish, "require_quality", return_value="checked"),
                patch.object(publish, "execute", side_effect=lambda sql, url: calls.append(sql)),
            ):
                publish.main()
            self.assertTrue(any(sql.startswith("INSERT INTO lakehouse.ml.insight_activations") for sql in calls))
            self.assertFalse(any(sql.startswith("INSERT INTO lakehouse.ml.insight_results") for sql in calls))
            self.assertTrue((models / "published.json").exists())


class ProfileClient:
    def __init__(self, mismatches=0, newest="2026-11-30"):
        self.mismatches, self.newest = mismatches, newest

    def query(self, sql):
        if "$snapshots" in sql:
            return [dict(snapshot_id="1", committed_at="2026-12-12")]
        if "mismatched_days" in sql:
            return [dict(mismatched_days=self.mismatches)]
        if "duplicate_keys" in sql:
            return [dict(duplicate_keys=0)]
        if " newest," in sql:
            return [dict(oldest="2026-11-30", newest=self.newest, complete="2026-11-30")]
        if "required_ingestion_days" in sql:
            return [dict(data_date="2026-11-30", is_complete=True)]
        if "store_rows" in sql:
            return [dict(data_date="2026-11-30")]
        return [{}]


class PipelineTests(unittest.TestCase):
    def verify(self, active):
        client = SimpleNamespace(query=lambda sql: [dict(run_id=active, source_matches=True)])
        with patch("dashboard.trino.Trino", return_value=client), patch("tools.insights.readiness.snapshots") as now:
            now.return_value = {}
            pipeline.run("verify", self.root)

    def test_only_a_verified_run_replaces_older_features(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        features, models = self.root / "features", self.root / "models/new"
        for folder in (features / "old", features / "new", models, self.root / "models/old"):
            folder.mkdir(parents=True)
        (self.root / "readiness.json").write_text('{"source_snapshots": {}}')
        (self.root / "paths.json").write_text(json.dumps(dict(features=str(features / "new"), models=str(models))))
        (models / "published.json").write_text('{"run_id": "a"}')
        with self.assertRaises(ValueError):
            self.verify("b")
        self.assertTrue((features / "old").exists())
        self.verify("a")
        self.assertEqual([p.name for p in features.iterdir()], ["new"])
        self.assertTrue((self.root / "models/old").exists())


class ReadinessTests(unittest.TestCase):
    def test_gate_fails_on_parity_mismatch(self):
        report = profile(ProfileClient(mismatches=1))
        self.assertFalse(report["ready"])
        self.assertFalse(report["gates"]["silver_gold_parity"])

    def test_matching_data_passes(self):
        self.assertTrue(profile(ProfileClient())["ready"])

    def test_every_daily_check_reads_the_same_window(self):
        # A year of data exceeds the extraction row budget; an unbounded check would also judge days outside the run.
        span = "BETWEEN DATE '2026-10-01' AND DATE '2026-11-30'"
        checks = queries("2026-10-01", "2026-11-30")
        for name in ("daily", "density", "coverage", "duplicates", "reconciliation"):
            with self.subTest(name):
                self.assertEqual(checks[name].count(span), 2 if name == "reconciliation" else 1)

    def test_window_ends_on_the_newest_complete_day(self):
        year = dict(oldest="2026-01-01", newest="2026-12-27", complete="2026-12-26")
        self.assertEqual([str(d) for d in window(year)], ["2026-10-27", "2026-12-26", "2026-12-27"])
        self.assertEqual([str(d) for d in window(year, "2026-11-30")][:2], ["2026-10-01", "2026-11-30"])
        self.assertEqual(str(window(dict(year, oldest="2026-12-20"))[0]), "2026-12-20")
        for bounds, end in ((year, "2026-12-28"), (year, "2025-12-31"), (dict(year, complete=None), None)):
            with self.subTest(end), self.assertRaises(ValueError):
                window(bounds, end)

    def test_only_the_newest_day_may_wait_for_late_payments(self):
        self.assertTrue(profile(ProfileClient(newest="2026-12-01"))["ready"])
        behind = ProfileClient(newest="2026-12-02")
        self.assertFalse(profile(behind)["gates"]["only_newest_day_pending"])
        self.assertTrue(profile(behind, "2026-11-30")["ready"])


if __name__ == "__main__":
    unittest.main()
