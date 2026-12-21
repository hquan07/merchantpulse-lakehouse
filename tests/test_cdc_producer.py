"""Producer state is independent of API freshness; exposes no runtime identifiers."""

import unittest
from unittest.mock import patch

from dashboard.producer import producer_status


class ProducerStatus(unittest.TestCase):
    def test_unconfigured_source_has_no_assumed_running_status(self):
        with patch.dict("os.environ", {}, clear=True):
            self.assertIsNone(producer_status())

    def status(self, phase="waiting", mode="running", alive=True, **extra):
        state = dict(phase=phase, count=5, interval=60, hourly_limit=300, continuous=True, **extra)
        with (
            patch.dict("os.environ", {"DASHBOARD_CDC_STATE_FILE": "/isolated/periodic-state.json"}),
            patch("dashboard.producer.load", side_effect=[state, {"mode": mode}, {"pid": 123}]),
            patch(
                "pathlib.Path.read_text",
                return_value="python\0-m\0tools.cdc.p10_service\0run\0--session\0/isolated/session.json\0"
                if alive
                else "other",
            ),
        ):
            return producer_status()

    def test_expired_or_dead_worker_is_stopped_even_if_control_says_running(self):
        for result in (self.status(phase="runtime_limit"), self.status(alive=False)):
            self.assertEqual(result["status"], "stopped")
            self.assertNotIn("pid", result)
            self.assertNotIn("job", result)

    def test_pause_fault_cap_and_running_are_distinct(self):
        self.assertEqual(self.status(mode="paused")["status"], "paused")
        self.assertEqual(self.status(phase="faulted")["status"], "faulted")
        self.assertEqual(self.status(auto_pause_reason="hourly_rate_limit")["status"], "rate_limited")
        self.assertEqual(self.status()["status"], "running")

    def test_missing_state_is_unknown(self):
        with patch.dict("os.environ", {"DASHBOARD_CDC_STATE_FILE": "/missing/state.json"}):
            self.assertEqual(producer_status()["status"], "unknown")
