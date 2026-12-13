"""Recovery refuses incomplete/corrupt sets or live/foreign volumes before writes."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from code_etl.streaming.payment_txn import require_retained_offsets
from tools.cdc import recovery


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


if __name__ == "__main__":
    unittest.main()
