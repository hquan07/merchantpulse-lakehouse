"""Tests for quality."""

import json
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from tools.insights.readiness import TABLES
from tools.quality.gate import assess, require_quality
from tools.quality.rules import CONTRACT, SCHEMA, compatible, rules


class QualityTests(unittest.TestCase):
    def test_contract_evolution(self):
        new = deepcopy(CONTRACT)
        new["version"] = "1.1.0"
        new["columns"]["note"] = "varchar"
        self.assertFalse(compatible(new))
        new["nullable"].append("note")
        self.assertTrue(compatible(new))
        for key, value in [("amount_meaning", "net"), ("currency", "USD"), ("timezone", "UTC"), ("key", ["store_id"])]:
            self.assertFalse(compatible(dict(new, **{key: value})))
        new["columns"]["amount"] = "double"
        self.assertFalse(compatible(new))
        del new["columns"]["amount"]
        self.assertFalse(compatible(new))

    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.directory = Path(root.name)
        self.day = "2026-10-01"
        self.sources = {k: [dict(snapshot_id="7")] for k in TABLES}
        self.feature = dict(data_start=self.day, data_end=self.day, source_snapshots=self.sources)
        self.rows = [dict(column_name=k, data_type=v, is_nullable="YES") for k, v in CONTRACT["columns"].items()]
        self.data = {SCHEMA: self.rows}
        self.client = Mock()
        self.client.query.side_effect = lambda sql: self.data.get(sql, [])
        self.sql = rules(self.day, self.day)

    def test_levels_and_audit(self):
        with patch("tools.quality.gate.snapshots", return_value=self.sources):
            for name, allowed in [("POS_EXCEPTION", True), ("POS_INVALID", False), ("DUPLICATE", False)]:
                self.data[self.sql[name][2]] = [dict(day_key=self.day, n=1, raw="PII_SENTINEL")]
                report = assess(self.client, self.feature, "run", self.directory)
                self.assertEqual(report["allowed"], allowed)
                self.assertEqual(report["checks"][name]["counts"], {self.day: 1})
                self.assertEqual(report["lineage"]["eventType"], "COMPLETE" if allowed else "FAIL")
                self.assertEqual(report["quarantined_partitions"], [self.day] if name == "POS_INVALID" else [])
                self.assertNotIn("PII_SENTINEL", json.dumps(report))
                del self.data[self.sql[name][2]]
        self.assertEqual(len(list(self.directory.glob("*.json"))), 3)

    def test_snapshot_change_or_missing_column_blocks(self):
        with patch("tools.quality.gate.snapshots", return_value={}):
            with self.assertRaisesRegex(ValueError, "SNAPSHOT"):
                require_quality(self.client, self.feature, "run", self.directory)
        self.rows.pop()
        with patch("tools.quality.gate.snapshots", return_value=self.sources):
            with self.assertRaisesRegex(ValueError, "SCHEMA"):
                require_quality(self.client, self.feature, "run", self.directory)

    def test_newer_data_blocks_unless_the_last_day_was_requested(self):
        self.data[self.sql["FRESHNESS"][2]] = [dict(day_key=self.day, n=1)]
        for requested, level in ((None, "BLOCK"), (self.day, "WARN")):
            with self.subTest(level), patch("tools.quality.gate.snapshots", return_value=self.sources):
                report = assess(self.client, dict(self.feature, requested_end=requested), "run", self.directory)
                self.assertEqual(report["checks"]["FRESHNESS"], dict(level=level, counts={self.day: 1}))
                self.assertEqual(report["allowed"], level == "WARN")

    def test_failure_does_not_log_query_text_or_exception(self):
        self.client.query.side_effect = RuntimeError("PII_SENTINEL")
        with self.assertRaises(RuntimeError):
            assess(self.client, self.feature, "run", self.directory)
        (audit,) = self.directory.glob("*.json")
        self.assertNotIn("PII_SENTINEL", audit.read_text())
        self.assertFalse(json.loads(audit.read_text())["allowed"])

    def test_invalid_scope(self):
        for end in ("2026-09-30", "2027-12-31", "2026-11-01' OR true"):
            with self.assertRaises(ValueError):
                rules(self.day, end)


if __name__ == "__main__":
    unittest.main()
