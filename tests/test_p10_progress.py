"""Incremental observer must refuse skipped prefixes and changed checkpoints."""

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from code_etl.streaming.contract import digest
from tools.cdc.p10_progress import trace


class ProgressBounds(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.out = Path(self.temp.name)
        self.cutover = {"test": "sealed"}
        self.proof = dict(
            passed=True,
            lag=0,
            session_token="test",
            cutover_sha256=digest(self.cutover),
            kafka_end=10,
            checkpoint={"query_id": "original"},
        )
        (self.out / "cutover.json").write_text(json.dumps(self.cutover))
        self.d = SimpleNamespace(
            out=self.out, s={"token": "test"}, end=Mock(return_value=15), spark=Mock(), kafka=Mock(), pg=Mock()
        )

    def write_proof(self):
        (self.out / "progress-proof.json").write_text(json.dumps(self.proof))

    def test_oversized_delta_or_rewound_broker_never_launches_inspection(self):
        self.write_proof()
        for end in (9, 511):
            self.d.end.return_value = end
            with self.assertRaisesRegex(AssertionError, "Audit delta exceeds bound"):
                trace(self.d)
        self.d.spark.assert_not_called()
        self.d.kafka.assert_not_called()

    def test_wrong_session_or_cutover_cannot_reuse_a_progress_proof(self):
        for key in ("session_token", "cutover_sha256"):
            original = self.proof[key]
            self.proof[key] = "wrong"
            self.write_proof()
            with self.assertRaises(AssertionError):
                trace(self.d)
            self.proof[key] = original
        self.d.spark.assert_not_called()

    def test_changed_query_identity_or_uncommitted_end_never_reads_kafka(self):
        self.write_proof()
        for query, end, message in (("changed", 15, "identity"), ("original", 14, "committed")):
            (self.out / "periodic-audit.json").write_text(
                json.dumps({"checkpoint": {"query_id": query, "end_offset": end}})
            )
            with self.assertRaisesRegex(AssertionError, message):
                trace(self.d)
        self.d.kafka.assert_not_called()
