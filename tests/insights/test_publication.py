import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tools.insights import publish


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


if __name__ == "__main__":
    unittest.main()
