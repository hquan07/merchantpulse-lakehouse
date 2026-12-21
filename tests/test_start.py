import unittest
from unittest.mock import patch

from tools import start


class StartTests(unittest.TestCase):
    def test_plan(self):
        self.assertEqual(start.plan("dashboard"), [])
        all_services = start.plan("all")
        self.assertEqual(len(set(all_services)), len(all_services))
        self.assertLess(all_services.index("minio"), all_services.index("trino"))
        self.assertFalse(
            {"source-seed", "airflow-init", "airflow-scheduler", "payment-txn-stream", "kafka-cdc-init", "mc"}
            & set(all_services)
        )

    def test_missing_container_prevents_partial_start(self):
        with patch.object(start, "docker") as docker, self.assertRaises(RuntimeError):
            start.resume(["postgres", "trino"], {"postgres": "one"})
        docker.assert_not_called()

    def test_never_restart_running_container(self):
        with patch.object(start, "state", return_value="running healthy"), patch.object(start, "docker") as docker:
            start.resume(["trino"], {"trino": "one"})
        docker.assert_not_called()

    def test_port_conflict_does_not_launch(self):
        with (
            patch.object(start, "listening", return_value=True),
            patch.object(start, "http", return_value=False),
            patch.object(start.subprocess, "Popen") as spawn,
            self.assertRaises(RuntimeError),
        ):
            start.dashboard(8090, 8092)
        spawn.assert_not_called()
