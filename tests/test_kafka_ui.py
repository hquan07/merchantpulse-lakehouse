"""Kafka UI isolation, loopback/read-only configuration and P9 attachment guards."""

import hashlib
import json
import os
import socket
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tools.cdc import kafka_ui

ROOT = Path(__file__).resolve().parents[1]


def render(file, profiles, **values):
    command = ["docker", "compose", "--env-file", str(ROOT / "docker/.env.example"), "-f", str(file)]
    for profile in profiles:
        command += ["--profile", profile]
    return json.loads(
        subprocess.check_output(
            [*command, "config", "--format", "json"],
            cwd=ROOT,
            text=True,
            env=os.environ | {"COMPOSE_PROFILES": ",".join(profiles)} | values,
        )
    )


class KafkaUiIsolation(unittest.TestCase):
    def test_existing_profiles_are_identical(self):
        original = subprocess.check_output(["git", "show", "HEAD:docker/docker-compose.yml"], cwd=ROOT, text=True)
        with tempfile.NamedTemporaryFile(mode="w", dir=ROOT / "docker", suffix=".yml") as f:
            f.write(original)
            f.flush()
            for profiles in [("lakehouse", "batch"), ("streaming",)]:
                with self.subTest(profiles=profiles):
                    before = render(f.name, profiles)
                    after = render(ROOT / "docker/docker-compose.yml", profiles)
                    self.assertEqual(before, after)
                    self.assertNotIn("kafka-ui", after["services"])

    def test_optional_ui_is_read_only_pinned_local_and_has_no_start_dependencies(self):
        service = render(ROOT / "docker/docker-compose.yml", ("kafka-ui",), KAFKA_UI_PORT="18086")["services"][
            "kafka-ui"
        ]
        self.assertIn("v1.5.1@sha256:", service["image"])
        self.assertEqual(service["ports"][0]["host_ip"], "127.0.0.1")
        self.assertEqual(service["ports"][0]["published"], "18086")
        self.assertEqual(service["environment"]["KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS"], "kafka-cdc:9092")
        self.assertEqual(service["environment"]["KAFKA_CLUSTERS_0_READONLY"], "true")
        self.assertEqual(service["environment"]["DYNAMIC_CONFIG_ENABLED"], "false")
        self.assertEqual(service["environment"]["MCP_ENABLED"], "false")
        self.assertTrue(service["read_only"])
        self.assertFalse(service.get("depends_on"))
        self.assertFalse(service.get("volumes"))

    def test_demo_compose_contains_only_ui_and_existing_external_network(self):
        config = render(
            ROOT / "docker/streaming/kafka-ui-demo.yml",
            ("kafka-ui",),
            KAFKA_UI_DEMO_PROJECT="merchantpulse_p9_demo_test",
            KAFKA_UI_DEMO_TOKEN="a" * 32,
            KAFKA_UI_DEMO_NETWORK="merchantpulse_p9_demo_test_default",
        )
        self.assertEqual(set(config["services"]), {"kafka-ui"})
        self.assertFalse(config.get("volumes"))
        self.assertTrue(config["networks"]["merchant_net"]["external"])
        self.assertEqual(config["networks"]["merchant_net"]["name"], "merchantpulse_p9_demo_test_default")

    def test_occupied_port_is_refused(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            with self.assertRaisesRegex(ValueError, "occupied"):
                kafka_ui.check_port(listener.getsockname()[1], [])


class KafkaUiSessionGuards(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.checkout = Path(self.temp.name)
        self.folder = self.checkout / "artifacts/p9/demo"
        self.folder.mkdir(parents=True)
        self.path = self.folder / "session.json"
        self.project = "merchantpulse_p9_demo_test"
        self.config = {"networks": {"default": {"name": self.project + "_default"}}}
        raw = json.dumps(self.config).encode()
        (self.folder / "compose.json").write_bytes(raw)
        self.session = {
            "checkout": str(self.checkout),
            "project": self.project,
            "token": "a" * 32,
            "initialized": True,
            "compose_sha256": hashlib.sha256(raw).hexdigest(),
        }
        self.write()

    def write(self):
        self.path.write_text(json.dumps(self.session))

    def test_valid_other_clone_is_accepted_without_rewriting_session(self):
        before = self.path.read_bytes()
        session, network = kafka_ui.load_session(self.path)
        self.assertEqual(session["project"], self.project)
        self.assertEqual(network, self.project + "_default")
        self.assertEqual(before, self.path.read_bytes())

    def test_modified_compose_and_baseline_project_are_refused(self):
        (self.folder / "compose.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "Compose changed"):
            kafka_ui.load_session(self.path)
        self.session["project"] = "merchantpulse_lakehouse"
        self.write()
        with self.assertRaisesRegex(ValueError, "isolated P9"):
            kafka_ui.load_session(self.path)

    def test_uninitialized_or_destroyed_session_is_refused(self):
        for initialized, destroyed in [(False, False), (True, True)]:
            self.session.update(initialized=initialized, destroyed=destroyed)
            self.write()
            with self.assertRaisesRegex(ValueError, "Start the retained"):
                kafka_ui.load_session(self.path)

    def test_wrong_network_ownership_is_refused_before_broker_access(self):
        with patch.object(kafka_ui, "inspect", return_value={"Labels": {}}), patch.object(kafka_ui, "run") as run:
            with self.assertRaisesRegex(ValueError, "Network labels"):
                kafka_ui.check_demo(self.session, self.project + "_default")
            run.assert_not_called()

    def test_other_session_ui_is_never_adopted_or_stopped(self):
        with (
            patch.object(kafka_ui, "run", return_value="existing"),
            patch.object(kafka_ui, "inspect", return_value={"Config": {"Labels": {}}}),
        ):
            with self.assertRaisesRegex(ValueError, "collision"):
                kafka_ui.ui_containers("ui_test", self.session)


if __name__ == "__main__":
    unittest.main()
