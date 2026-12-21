import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from tools import local_ops as ops


class LocalOperations(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        directory = patch.object(ops, "directory", return_value=self.root)
        directory.start()
        self.addCleanup(directory.stop)

    def test_stop_only_owned_in_reverse_order_and_repeat(self):
        docker = Mock(return_value="current")
        for key in ("a", "c"):
            ops.save(self.root / f"{key}.json", "current")
        for _ in range(2):
            ops.stop_services("abc", dict(a="a", b="b", c="c"), docker, lambda _: "running healthy")
        self.assertEqual([call.args[-1] for call in docker.call_args_list if call.args[0] == "stop"], ["c", "a"])

    def test_external_restart(self):
        ops.save(self.root / "abc.json", "old")
        docker = Mock(return_value="new")
        with self.assertRaises(RuntimeError):
            ops.stop_services(["trino"], {"trino": "abc"}, docker, lambda _: "running")
        self.assertEqual(docker.call_count, 1)

    def test_mismatched_pid_is_never_signalled(self):
        path = ops.record(29090, 29092)
        path.write_text(json.dumps(dict(pid=os.getpid(), identity=["foreign", "0"])))
        with patch.object(ops.signal, "pidfd_send_signal") as send, self.assertRaises(RuntimeError):
            ops.stop_dashboard(29090, 29092, Mock())
        send.assert_not_called()

    def test_concurrent_operation_fails(self):
        with ops.lock("containers"), self.assertRaises(RuntimeError), ops.lock("containers"):
            self.fail("unexpected concurrent access")
