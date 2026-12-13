"""Destructive test reset must fail closed before touching any resource."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tools.cdc import p9_demo as p9


class P9Isolation(unittest.TestCase):
    def test_rejects_baseline_names_before_docker_access(self):
        with patch.object(p9, "run") as run:
            with self.assertRaises(ValueError):
                p9.initialize(Path("/tmp/p9/session.json"), "merchantpulse_lakehouse")
            run.assert_not_called()

    def test_preserves_existing_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "session.json"
            path.write_text("original")
            with patch.object(p9, "run") as run:
                with self.assertRaisesRegex(RuntimeError, "new/empty"):
                    p9.initialize(path, "merchantpulse_p9_demo_test")
                run.assert_not_called()
            self.assertEqual(path.read_text(), "original")

    def demo(self, tmp):
        demo = object.__new__(p9.Demo)
        demo.s = {"project": "merchantpulse_p9_demo_test", "token": "session-token"}
        demo.config = Path(tmp) / "compose.json"
        demo.config.write_text(json.dumps({"volumes": {"source": {"name": "merchantpulse_p9_demo_test_source"}}}))
        return demo

    def test_reset_requires_exact_project_acknowledgement(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(p9, "run") as run:
            with self.assertRaises(ValueError):
                self.demo(tmp).reset("merchantpulse_lakehouse")
            run.assert_not_called()

    def test_reset_rejects_foreign_volume_before_stop_or_delete(self):
        for labels in (
            {},
            {p9.LABEL: "another-session"},
            {p9.LABEL: "session-token", "com.docker.compose.project": "baseline"},
        ):
            with (
                tempfile.TemporaryDirectory() as tmp,
                patch.object(p9, "run", return_value=json.dumps([{"Labels": labels}])) as run,
                patch.object(p9.Demo, "stop") as stop,
            ):
                with self.assertRaisesRegex(RuntimeError, "unowned volume"):
                    self.demo(tmp).reset("merchantpulse_p9_demo_test")
                stop.assert_not_called()
                self.assertEqual(run.call_count, 1)
                self.assertEqual(run.call_args.args[0][:3], ["docker", "volume", "inspect"])


if __name__ == "__main__":
    unittest.main()
