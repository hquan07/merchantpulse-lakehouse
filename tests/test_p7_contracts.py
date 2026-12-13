"""P7 isolation and cutover safety checks (no Docker daemon required)."""

import importlib.util
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("p7", ROOT / "tools/cdc/p7.py")
p7 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p7)


class P7Contracts(unittest.TestCase):
    def render(self, *files, profile="batch"):
        args = ["docker", "compose", "--env-file", str(ROOT / "docker/.env.example")]
        for f in files:
            args += ["-f", str(f)]
        args += ["--profile", "lakehouse", "--profile", profile, "config", "--format", "json"]
        return json.loads(subprocess.check_output(args, text=True, cwd=ROOT))

    def test_batch_services_match_release(self):
        baseline = subprocess.check_output(["git", "show", "v0.1.0:docker/docker-compose.yml"], cwd=ROOT, text=True)
        # Same parent so all bind/build paths resolve identically.
        with tempfile.NamedTemporaryFile(mode="w", dir=ROOT / "docker", suffix=".yml") as f:
            f.write(baseline)
            f.flush()
            before = self.render(f.name)
            after = self.render(ROOT / "docker/docker-compose.yml")
        # Release hardening adds immutable digests, without changing image tags or service behavior.
        for config in (before, after):
            for service in config["services"].values():
                if "image" in service:
                    service["image"] = service["image"].split("@sha256:")[0].removesuffix("-v0.2.0")
                    if service["image"] == "merchant-sftp:0.2.0":
                        service["image"] = "merchant-sftp:alpine"
                args = service.get("build", {}).get("args", {})
                if "BASE_IMAGE" in args:
                    args["BASE_IMAGE"] = args["BASE_IMAGE"].split("@sha256:")[0]
        # Only the source's explicitly required logical replication settings change.
        old_source = before["services"].pop("postgres-core")
        new_source = after["services"].pop("postgres-core")
        for field in ("command", "image", "profiles"):
            old_source.pop(field)
            new_source.pop(field)
        self.assertEqual(old_source, new_source)
        self.assertEqual(before["services"], after["services"])
        self.assertFalse({"kafka-cdc", "connect-cdc", "kafka-cdc-init"} & after["services"].keys())

    def test_streaming_is_small_pinned_and_durable(self):
        conf = self.render(ROOT / "docker/docker-compose.yml", profile="streaming")
        for name in ["kafka-cdc", "connect-cdc", "postgres-core"]:
            self.assertIn("@sha256:", conf["services"][name]["image"])
            self.assertIn("healthcheck", conf["services"][name])
        self.assertIn("wal_level=logical", conf["services"]["postgres-core"]["command"])
        broker = conf["services"]["kafka-cdc"]
        self.assertEqual(broker["environment"]["KAFKA_AUTO_CREATE_TOPICS_ENABLE"], "false")
        self.assertEqual(broker["environment"]["KAFKA_PROCESS_ROLES"], "broker,controller")
        self.assertEqual(broker["volumes"][0]["type"], "volume")
        for name in ["kafka-cdc", "connect-cdc"]:
            self.assertEqual(conf["services"][name]["ports"][0]["host_ip"], "127.0.0.1")

    def test_connector_scope_and_snapshot(self):
        conf = json.loads((ROOT / "docker/streaming/payment-txn.json").read_text())["config"]
        self.assertEqual(conf["snapshot.mode"], "no_data")
        self.assertEqual(conf["table.include.list"], r"core\.payment_txn")
        self.assertEqual(conf["publication.autocreate.mode"], "disabled")
        self.assertEqual(conf["slot.drop.on.stop"], "false")
        self.assertTrue(conf["database.password"].startswith("${file:"))

    def test_no_cutover_without_writer_freeze(self):
        with patch.object(p7, "api") as api:
            with self.assertRaises(SystemExit):
                p7.cutover(False)
            api.assert_not_called()

    def test_no_probe_before_sealed_cutover(self):
        with tempfile.TemporaryDirectory() as d, patch.object(p7, "STATE", Path(d)), patch.object(p7, "pg") as pg:
            with self.assertRaises(SystemExit):
                p7.probe("P7_test")
            pg.assert_not_called()

    def test_no_silent_reinitialization(self):
        with tempfile.TemporaryDirectory() as d, patch.object(p7, "STATE", Path(d)), patch.object(p7, "api") as api:
            (Path(d) / "cutover_pending.json").write_text("{}")
            with self.assertRaises(SystemExit):
                p7.cutover(True)
            api.assert_not_called()

    def test_stale_offsets_refuse_new_cutover(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.object(p7, "STATE", Path(d)),
            patch.object(p7, "api", return_value=[]),
            patch.object(p7, "pg", return_value="0"),
            patch.object(p7, "offsets", side_effect=[p7.TOPIC + ":0:0", "mp_connect_offsets:0:9"]),
            patch.object(p7, "snapshot") as snapshot,
        ):
            with self.assertRaises(SystemExit):
                p7.cutover(True)
            snapshot.assert_not_called()

    def test_worker_refuses_lost_offsets(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.object(p7, "STATE", Path(d)),
            patch.object(p7, "offsets", return_value="mp_connect_offsets:0:0"),
            patch.object(p7, "dc") as dc,
            patch("sys.argv", ["p7.py", "worker"]),
        ):
            (Path(d) / "cutover.json").write_text("{}")
            with self.assertRaises(SystemExit):
                p7.main()
            dc.assert_not_called()

    def test_worker_refuses_missing_slot(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.object(p7, "STATE", Path(d)),
            patch.object(p7, "offsets", return_value="mp_connect_offsets:0:9"),
            patch.object(p7, "slot", return_value=[]),
            patch.object(p7, "dc") as dc,
            patch("sys.argv", ["p7.py", "worker"]),
        ):
            (Path(d) / "cutover.json").write_text("{}")
            with self.assertRaises(SystemExit):
                p7.main()
            dc.assert_not_called()

    def test_probe_rejects_sql_injection(self):
        with tempfile.TemporaryDirectory() as d, patch.object(p7, "STATE", Path(d)), patch.object(p7, "pg") as pg:
            (Path(d) / "cutover.json").write_text("{}")
            with self.assertRaises(SystemExit):
                p7.probe("P7_x'); SELECT 1;--")
            pg.assert_not_called()


if __name__ == "__main__":
    unittest.main()
