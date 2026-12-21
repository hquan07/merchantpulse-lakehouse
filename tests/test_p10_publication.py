"""Single publisher and finite operator watch contracts."""

import fcntl
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from tools.cdc.p10_demo import live, publish


class PublicationLock(unittest.TestCase):
    def test_live_uses_stable_run_ids_and_stops_after_cycle_budget(self):
        with tempfile.TemporaryDirectory() as directory:
            demo = SimpleNamespace(out=Path(directory), pg=Mock())
            proof = {"observed_at": "2026-12-16T00:00:00+00:00", "kafka_end": 10, "lag": 0}
            with (
                patch("tools.cdc.p10_demo.generate", return_value={"inserted": 5}) as generate,
                patch("tools.cdc.p10_demo._publish", return_value=proof) as publish,
                patch("time.sleep") as sleep,
            ):
                live(demo, "stable-session", 2, 5, 30)
            self.assertEqual(
                [call.args[1] for call in generate.call_args_list], ["live_stable-session_0", "live_stable-session_1"]
            )
            self.assertEqual(publish.call_count, 2)
            sleep.assert_called_once_with(30)
            self.assertEqual(demo.pg.call_args.args[0], "UPDATE p10.session_guard SET paused=true")

    def test_live_failure_always_returns_generator_to_paused(self):
        with tempfile.TemporaryDirectory() as directory:
            demo = SimpleNamespace(out=Path(directory), pg=Mock())
            with (
                patch("tools.cdc.p10_demo.generate", side_effect=RuntimeError("source down")),
                patch("tools.cdc.p10_demo._publish") as publish,
            ):
                with self.assertRaises(RuntimeError):
                    live(demo, "fail-session", 2, 5, 30)
                publish.assert_not_called()
            self.assertEqual(demo.pg.call_args.args[0], "UPDATE p10.session_guard SET paused=true")

    def test_live_invalid_limits_do_not_touch_source(self):
        for session, cycles, count, interval in [("", 2, 5, 30), ("s", 11, 5, 30), ("s", 2, 21, 30), ("s", 2, 5, 0)]:
            with self.assertRaises(ValueError):
                live(None, session, cycles, count, interval)

    def test_concurrent_publisher_is_refused_before_source_pause(self):
        with tempfile.TemporaryDirectory() as directory:
            demo = SimpleNamespace(out=Path(directory))
            with (demo.out / "p10-publisher.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with patch("tools.cdc.p10_demo._publish") as writer:
                    with self.assertRaises(BlockingIOError):
                        publish(demo)
                    writer.assert_not_called()
            with patch("tools.cdc.p10_demo._publish", return_value="published"):
                self.assertEqual(publish(demo), "published")
