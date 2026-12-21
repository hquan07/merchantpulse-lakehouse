"""Safety boundaries for the manual clean-clone acceptance runner (no Docker writes)."""
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "p6_runner", Path(__file__).resolve().parents[1] / "tools/acceptance/p6.py")
p6 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p6)


class IsolationGuards(unittest.TestCase):
    def test_invalid_memory_rejected_before_creating_session(self):
        for mib in (0, 1799, 8193):
            with self.assertRaisesRegex(ValueError, "MiB"):
                p6.initialize("mp_f3_demo", 33000, trino_memory_mib=mib)

    def test_explicit_subnets(self):
        self.assertEqual(p6.network_config(None), {})
        pools = ["10.231.121.0/24", "10.231.122.0/24"]
        networks = p6.network_config(pools)["networks"]
        self.assertEqual(networks["merchant_net"]["ipam"]["config"][0]["subnet"], pools[0])
        for invalid in (pools[:1], pools[:1] * 2, [pools[0], "8.8.8.0/24"], [pools[0], "127.0.0.0/24"]):
            with self.assertRaises(ValueError):
                p6.network_config(invalid)

    def test_existing_project_assets_are_refused(self):
        for existing in range(3):
            with self.subTest(asset=existing), patch.object(
                p6, "command", side_effect=["" for _ in range(existing)] + ["existing-asset\n"]
            ) as command:
                with self.assertRaisesRegex(RuntimeError, "already has Docker assets"):
                    p6.require_empty_project("p6-fixture")
                self.assertEqual(command.call_count, existing + 1)

    def test_existing_session_never_overwrites_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            secret = root / "runtime.env"
            secret.write_text("keep-existing-credentials")
            with patch.object(p6, "ROOT", root), patch.object(p6, "command") as command:
                with self.assertRaisesRegex(RuntimeError, "not empty"):
                    p6.initialize("p6-fixture", 20000)
                command.assert_not_called()
            self.assertEqual(secret.read_text(), "keep-existing-credentials")

    def test_dirty_checkout_is_refused_before_docker_access(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(p6, "ROOT", Path(tmp)), \
                patch.object(p6, "command", return_value=" M docs/local.md\n") as command:
            with self.assertRaisesRegex(RuntimeError, "clean committed checkout"):
                p6.initialize("p6-fixture", 20000)
            self.assertEqual(command.call_args.args[0], ["git", "status", "--porcelain"])
            self.assertEqual(command.call_count, 1)

    def test_session_inside_source_is_refused(self):
        with patch.object(p6, "ROOT", p6.CLONE / "docker/session"), patch.object(p6, "command") as command:
            with self.assertRaisesRegex(ValueError, "outside source"):
                p6.initialize("p6-fixture", 20000)
            command.assert_not_called()

    def test_session_cannot_cross_checkout_or_commit(self):
        with patch.object(p6, "SESSION", {"clone": "/different/checkout", "candidate": "abc"}):
            with self.assertRaisesRegex(RuntimeError, "different checkout"):
                p6.require_session()
        session = {"clone": str(p6.CLONE), "candidate": "abc"}
        with patch.object(p6, "SESSION", session), patch.object(p6, "command", return_value="def\n"):
            with self.assertRaisesRegex(RuntimeError, "commit changed"):
                p6.require_session()

    def test_generated_secrets_are_redacted(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = Path(tmp) / "runtime.env"
            env.write_text("CORE_PASSWORD=private-password\nPII_HASH_SALT=private-salt\n"
                           "AIRFLOW__CORE__FERNET_KEY=private-fernet\nCORE_USER=fixture-user\n")
            with patch.object(p6, "SESSION", {"env_file": str(env)}):
                self.assertEqual(p6.sanitize("private-password/private-salt/private-fernet/fixture-user"),
                                 "[REDACTED]/[REDACTED]/[REDACTED]/fixture-user")


if __name__ == "__main__":
    unittest.main()
