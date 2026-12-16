"""Periodic source control, load bounds and recovery without baseline access."""

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from tools.cdc.p10_service import atomic, control, cycle, lock, read, start, validate, worker


class PeriodicService(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.d = SimpleNamespace(out=Path(self.temp.name), pg=Mock(return_value="0"))
        self.state = dict(
            job="job1",
            count=5,
            interval=60,
            max_rows=10,
            max_minutes=60,
            next_cycle=0,
            end_at="2099-01-01T00:00:00+00:00",
        )
        self.proof = dict(observed_at="2026-12-16T00:00:00+00:00", kafka_end=5)
        atomic(self.d.out / "periodic-control.json", {"mode": "running"})
        atomic(self.d.out / "periodic-state.json", self.state)

    def test_limits_reject_unbounded_jobs(self):
        validate("job1", 5, 60, 150, 60)
        for args in [
            ("", 5, 60, 150, 60),
            ("job1", 11, 60, 150, 60),
            ("job1", 5, 59, 150, 60),
            ("job1", 5, 60, 201, 60),
            ("job1", 5, 60, 150, 91),
            ("job1", True, 60, 150, 60),
        ]:
            with self.assertRaises(ValueError):
                validate(*args)

    def test_pause_changes_control_and_source_gate(self):
        with patch("tools.cdc.p10_service.status", return_value={"desired": "paused"}):
            control(self.d, "paused")
        self.assertEqual(read(self.d.out / "periodic-control.json")["mode"], "paused")
        self.d.pg.assert_called_once_with("UPDATE p10.session_guard SET paused=true")

    def continuous(self):
        self.state.update(continuous=True, hourly_limit=300, max_rows=None, max_minutes=None, end_at=None)
        atomic(self.d.out / "periodic-state.json", self.state)

    def test_continuous_mode_requires_explicit_bounded_hourly_policy(self):
        validate("continuous", 5, 60, None, None, True, 300)
        for hourly in (None, True, 301, 4):
            with self.assertRaises(ValueError):
                validate("continuous", 5, 60, None, None, True, hourly)
        with self.assertRaises(ValueError):
            validate("continuous", 5, 60, 150, 60, True, 300)

    def test_missing_pid_file_cannot_start_a_second_lock_owner(self):
        with lock(self.d.out / "periodic-worker.lock"), patch("tools.cdc.p10_service.alive", return_value=False):
            with self.assertRaisesRegex(ValueError, "still owns"):
                start(self.d, "job1", 5, 60, None, None, True, 300)

    def test_restart_can_preserve_paused_mode_before_child_starts(self):
        self.continuous()
        self.d.path = self.d.out / "session.json"
        with (
            patch("tools.cdc.p10_service.alive", return_value=False),
            patch("tools.cdc.p10_service.configure_policy"),
            patch("tools.cdc.p10_service.subprocess.Popen", return_value=SimpleNamespace(pid=123)),
        ):
            start(self.d, "job1", 5, 60, None, None, True, 300, initial_mode="paused")
        self.assertEqual(read(self.d.out / "periodic-control.json")["mode"], "paused")

    def test_hourly_cap_pauses_inserts_then_automatically_recovers(self):
        self.continuous()
        with (
            patch("tools.cdc.p10_service.healthy"),
            patch("tools.cdc.p10_service.usage", return_value=1000),
            patch("tools.cdc.p10_service.hourly_usage", side_effect=[300, 295]),
            patch("tools.cdc.p10_service.generate", return_value={"inserted": 5}) as gen,
            patch("tools.cdc.p10_service._publish", return_value=self.proof),
        ):
            cycle(self.d, self.state)
            gen.assert_not_called()
            self.assertEqual(self.state["auto_pause_reason"], "hourly_rate_limit")
            self.d.pg.side_effect = lambda query: "t" if "max(created_at)" in query else "0"
            cycle(self.d, self.state)
            gen.assert_called_once()
            self.assertIsNone(self.state["auto_pause_reason"])

    def test_continuous_worker_has_no_expiry_and_remains_stoppable(self):
        self.continuous()
        with patch("tools.cdc.p10_service.cycle", return_value=False) as step:
            worker(self.d)
        step.assert_called_once()
        self.assertEqual(read(self.d.out / "periodic-state.json")["phase"], "stopped")

    def test_continuous_resume_does_not_require_a_new_job_when_hourly_cap_is_reached(self):
        self.continuous()
        with (
            patch("tools.cdc.p10_service.alive", return_value=True),
            patch("tools.cdc.p10_service.status", return_value={}),
        ):
            control(self.d, "running")
        self.assertEqual(read(self.d.out / "periodic-control.json")["mode"], "running")

    def test_paused_cycle_publishes_freshness_without_generating(self):
        atomic(self.d.out / "periodic-control.json", {"mode": "paused"})
        with (
            patch("tools.cdc.p10_service.healthy"),
            patch("tools.cdc.p10_service.usage", return_value=0),
            patch("tools.cdc.p10_service.generate") as gen,
            patch("tools.cdc.p10_service._publish", return_value=self.proof) as publish,
        ):
            cycle(self.d, self.state)
        gen.assert_not_called()
        publish.assert_called_once()
        self.assertEqual(self.state["next_cycle"], 0)
        self.assertEqual(self.state["last_inserted"], 0)

    def test_cap_blocks_new_rows_but_allows_publication(self):
        with (
            patch("tools.cdc.p10_service.healthy"),
            patch("tools.cdc.p10_service.usage", return_value=10),
            patch("tools.cdc.p10_service.generate") as gen,
            patch("tools.cdc.p10_service._publish", return_value=self.proof),
        ):
            cycle(self.d, self.state)
        gen.assert_not_called()
        self.assertEqual(self.state["auto_pause_reason"], "job_row_limit")

    def test_publication_failure_reuses_pending_run_at_row_limit(self):
        self.state["max_rows"] = 5
        with (
            patch("tools.cdc.p10_service.healthy"),
            patch("tools.cdc.p10_service.usage", return_value=0),
            patch("tools.cdc.p10_service.generate", return_value={"inserted": 5}) as gen,
            patch("tools.cdc.p10_service._publish", side_effect=RuntimeError("after source commit")),
        ):
            with self.assertRaises(RuntimeError):
                cycle(self.d, self.state)
            first_id = gen.call_args.args[1]
        self.assertEqual(self.state["next_cycle"], 0)
        self.d.pg.return_value = "1"  # marker exists even though row budget is now reached
        with (
            patch("tools.cdc.p10_service.healthy"),
            patch("tools.cdc.p10_service.usage", return_value=5),
            patch("tools.cdc.p10_service.generate", return_value={"inserted": 0}) as gen,
            patch("tools.cdc.p10_service._publish", return_value=self.proof),
        ):
            cycle(self.d, self.state)
            self.assertEqual(first_id, gen.call_args.args[1])
        self.assertEqual(self.state["next_cycle"], 1)
        self.assertEqual(self.state["job_rows"], 5)

    def test_stop_does_not_publish_or_generate(self):
        atomic(self.d.out / "periodic-control.json", {"mode": "stopped"})
        with (
            patch("tools.cdc.p10_service.healthy"),
            patch("tools.cdc.p10_service.generate") as gen,
            patch("tools.cdc.p10_service._publish") as publish,
        ):
            self.assertFalse(cycle(self.d, self.state))
            gen.assert_not_called()
            publish.assert_not_called()

    def test_resume_can_recover_a_pending_source_commit_at_budget_limit(self):
        self.state["max_rows"] = 5
        atomic(self.d.out / "periodic-state.json", self.state)
        self.d.pg.return_value = "1"
        with (
            patch("tools.cdc.p10_service.alive", return_value=True),
            patch("tools.cdc.p10_service.usage", return_value=5),
            patch("tools.cdc.p10_service.status", return_value={}),
        ):
            control(self.d, "running")
        self.assertEqual(read(self.d.out / "periodic-control.json")["mode"], "running")

    def test_three_errors_stop_worker_and_pause_source(self):
        tick = iter(range(0, 10000, 100))
        with (
            patch("tools.cdc.p10_service.cycle", side_effect=RuntimeError("unavailable")) as step,
            patch("tools.cdc.p10_service.time.monotonic", side_effect=lambda: next(tick)),
        ):
            worker(self.d)
        self.assertEqual(step.call_count, 3)
        self.assertEqual(read(self.d.out / "periodic-state.json")["phase"], "faulted")
        self.assertEqual(self.d.pg.call_args.args[0], "UPDATE p10.session_guard SET paused=true")

    def test_runtime_deadline_never_renews_itself(self):
        self.state["end_at"] = "2000-01-01T00:00:00+00:00"
        atomic(self.d.out / "periodic-state.json", self.state)
        with patch("tools.cdc.p10_service.cycle") as step:
            worker(self.d)
        step.assert_not_called()
        state = read(self.d.out / "periodic-state.json")
        self.assertEqual(state["phase"], "runtime_limit")
        self.assertEqual(state["end_at"], self.state["end_at"])
