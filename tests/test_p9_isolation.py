"""Destructive test reset must fail closed before touching any resource."""

import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from tools.cdc import p9_demo as p9


class P9Isolation(unittest.TestCase):
    def test_trace_preserves_decimal_money_and_ignores_display_scale(self):
        for literal in ("1.00", "1.10", "9999999999999999.99"):
            source = json.loads('{"amount":' + literal + "}", parse_float=Decimal)
            self.assertEqual(p9.canonical_row(source), p9.canonical_row({"amount": Decimal(literal)}))
            self.assertEqual(p9.canonical_row(source)["amount"], literal)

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

    def test_reset_rejects_volume_attached_to_another_project(self):
        own = {p9.LABEL: "session-token", "com.docker.compose.project": "merchantpulse_p9_demo_test"}
        foreign = {p9.LABEL: "session-token", "com.docker.compose.project": "baseline"}
        results = [
            json.dumps([{"Labels": own}]),
            "",
            "foreign-container",
            json.dumps([{"Config": {"Labels": foreign}}]),
        ]
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(p9, "run", side_effect=results) as run,
            patch.object(p9.Demo, "stop") as stop,
        ):
            with self.assertRaisesRegex(RuntimeError, "outside this session"):
                self.demo(tmp).reset("merchantpulse_p9_demo_test")
            stop.assert_not_called()
            self.assertFalse(any("rm" in call.args[0] for call in run.call_args_list))

    def test_changed_compose_is_rejected_before_any_docker_access(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(p9, "run") as run:
            path = Path(tmp) / "session.json"
            path.write_text(
                json.dumps(
                    {
                        "checkout": str(p9.ROOT),
                        "project": "merchantpulse_p9_demo_test",
                        "compose_sha256": "original-hash",
                    }
                )
            )
            (path.parent / "compose.json").write_text("changed")
            with self.assertRaisesRegex(RuntimeError, "Compose changed"):
                p9.Demo(path)
            run.assert_not_called()

    def test_probe_rejects_sql_injection(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(p9.Demo, "pg") as pg:
            with self.assertRaises(ValueError):
                self.demo(tmp).probe("P9_'); DELETE FROM core.payment_txn; --")
            pg.assert_not_called()

    def test_resume_refuses_missing_slot_or_connect_offsets_before_starting_worker(self):
        for slot in ("0", "1"):
            with (
                tempfile.TemporaryDirectory() as tmp,
                patch.object(p9, "capacity"),
                patch.object(p9.Demo, "dc") as dc,
                patch.object(p9.Demo, "pg", return_value=slot),
                patch.object(p9.Demo, "kafka", return_value="mp_connect_offsets:0:0"),
            ):
                demo = self.demo(tmp)
                demo.s["initialized"] = True
                with self.assertRaisesRegex(RuntimeError, "slot missing|offsets missing"):
                    demo.start()
                self.assertFalse(any("connect" in call.args for call in dc.call_args_list))


if __name__ == "__main__":
    unittest.main()
