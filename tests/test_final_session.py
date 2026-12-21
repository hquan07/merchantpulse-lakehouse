import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tools.insights.airflow_launcher import session_target


class IsolatedInsights(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / "evidence").mkdir()
        self.seal = self.root / "evidence/sealed_november.json"
        self.seal.write_text('{"passed":true}')
        self.session = self.root / "session.json"
        self.session.write_text(json.dumps(dict(
            project="mp_f3_demo", ports=dict(TRINO_PORT=41085, MINIO_API_PORT=42000, ICEBERG_REST_PORT=41181)
        )))

    @staticmethod
    def inspect(args):
        service = args[-1].removeprefix("mp_f3_demo-").removesuffix("-1")
        port, host = {"trino": (8080, 41085), "minio": (9000, 42000), "iceberg-rest": (8181, 41181)}[service]
        return json.dumps([{
            "State": {"Running": True},
            "Config": {"Labels": {"com.docker.compose.service": service, "com.docker.compose.project": "mp_f3_demo"}},
            "NetworkSettings": {"Ports": {f"{port}/tcp": [{"HostIp": "127.0.0.1", "HostPort": str(host)}]}},
        }])

    def test_project_and_endpoint_pairing(self):
        with patch("subprocess.check_output", side_effect=self.inspect):
            project, values = session_target(self.root)
            self.assertEqual(project, "mp_f3_demo")
            self.assertEqual(values["DASHBOARD_TRINO_URL"], "http://127.0.0.1:41085")
            self.assertEqual(len(values), 3)
            self.session.write_text(self.session.read_text().replace("41085", "8085"))
            with self.assertRaises(ValueError):
                session_target(self.root)

    def test_unsealed_history_and_baseline_rejected(self):
        self.seal.write_text('{"passed":false}')
        with self.assertRaises(ValueError):
            session_target(self.root)
        self.session.write_text('{"project":"merchantpulse_lakehouse"}')
        with self.assertRaises(ValueError):
            session_target(self.root)
