"""Trino default-deny rules, service accounts and the pinned SFTP host key."""

import json
import os
import re
import socket
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import paramiko

from code_etl.shared.utils import sftp

ROOT = Path(__file__).resolve().parents[1]


class TrinoRules(unittest.TestCase):
    """Static model of the first-match file rules; tools/acceptance/trino_roles.py checks the real server."""

    rules = json.loads((ROOT / "docker/trino/etc/dashboard-access.json").read_text())

    def match(self, section, **request):
        for rule in self.rules[section]:
            if all(re.fullmatch(rule.get(key, ".*"), value) for key, value in request.items()):
                return rule
        return {}

    def privileges(self, user, schema, table, catalog="lakehouse"):
        if self.match("catalogs", user=user, catalog=catalog).get("allow", "none") == "none":
            return []
        return self.match("tables", user=user, catalog=catalog, schema=schema, table=table).get("privileges", [])

    def test_unknown_users_get_nothing(self):
        for user in ("trino", "admin", "root", "analyst2", "xanalyst", ""):
            self.assertEqual(self.match("catalogs", user=user, catalog="lakehouse")["allow"], "none", user)
            self.assertEqual(self.privileges(user, "gold", "rpt_store_daily"), [])
            self.assertFalse(self.match("schemas", user=user, catalog="lakehouse", schema="serving")["owner"])
        self.assertFalse(self.match("impersonation", original_user="p4-quality", new_user="analyst")["allow"])

    def test_nobody_can_write_medallion_tables(self):
        users = {name for rule in self.rules["tables"] for name in rule.get("user", "").split("|") if name}
        self.assertGreaterEqual(len(users), 7)
        for user in users:
            for schema in ("bronze", "silver", "gold"):
                granted = set(self.privileges(user, schema, "any_table"))
                self.assertLessEqual(granted, {"SELECT", "GRANT_SELECT"}, (user, schema))

    def test_people_and_dashboard_do_not_reach_personal_data(self):
        self.assertEqual(self.privileges("merchantpulse_dashboard", "silver", "dim_merchant"), [])
        for schema, table in (("bronze", "core_merchant"), ("silver", "dim_merchant")):
            rule = self.match("tables", user="analyst", catalog="lakehouse", schema=schema, table=table)
            hidden = {column["name"] for column in rule["columns"] if not column["allow"]}
            self.assertEqual(hidden, {"owner_name", "owner_phone", "tax_code"})


class ServiceAccounts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        args = ["docker", "compose", "--env-file", str(ROOT / "docker/.env.example"), "-f",
                str(ROOT / "docker/docker-compose.yml"), "--profile", "*", "config", "--format", "json"]
        cls.services = json.loads(subprocess.check_output(args, text=True, cwd=ROOT))["services"]

    def test_administrator_credentials_stay_with_their_server_and_setup_job(self):
        allowed = {"MINIO_ROOT_PASSWORD": {"minio", "mc"}, "POSTGRES_PASSWORD": {"postgres", "postgres-accounts",
                   "postgres-core"}, "ORACLE_PASSWORD": {"oracle"}}
        for variable, owners in allowed.items():
            holders = {name for name, item in self.services.items() if variable in (item.get("environment") or {})}
            self.assertEqual(holders, owners, variable)
        for name, service in self.services.items():
            environment = service.get("environment") or {}
            self.assertNotEqual(environment.get("AWS_ACCESS_KEY_ID"), "minioadmin", name)
            self.assertNotIn("//postgres:", environment.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", ""), name)

    def test_fresh_checkout_lets_airflow_write_quality_reports(self):
        # artifacts/ is not in Git; Airflow (uid 50000) cannot create it inside the bind-mounted checkout.
        setup = self.services["sftp-data-init"]
        mounts = {volume["target"]: volume["source"] for volume in setup["volumes"]}
        self.assertEqual(Path(mounts.get("/artifacts", "")), ROOT / "artifacts")
        self.assertIn("chmod 1777 /artifacts", " ".join(setup["command"]))

    def test_services_do_not_share_an_account(self):
        environment = {name: service.get("environment") or {} for name, service in self.services.items()}
        storage = {environment["spark-worker"]["AWS_ACCESS_KEY_ID"], environment["catalog-setup"]["MINIO_CATALOG_USER"],
                   environment["trino"]["TRINO_S3_ACCESS_KEY"]}
        self.assertEqual(len(storage), 3)
        self.assertNotEqual(environment["iceberg-rest"]["LAKEKEEPER__PG_USER"], "postgres")
        self.assertIn("//airflow_app:", environment["airflow-scheduler"]["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"])


class Server(paramiko.ServerInterface):
    def __init__(self, attempts):
        self.attempts = attempts

    def check_auth_password(self, username, password):
        self.attempts.append(username)
        return paramiko.AUTH_SUCCESSFUL

    def check_channel_request(self, kind, chanid):
        return paramiko.OPEN_SUCCEEDED


class PinnedHostKey(unittest.TestCase):
    def serve(self, key):
        listener = socket.create_server(("127.0.0.1", 0))
        attempts, transports = [], []

        def accept():
            transport = paramiko.Transport(listener.accept()[0])
            transports.append(transport)
            transport.add_server_key(key)
            transport.set_subsystem_handler("sftp", paramiko.SFTPServer)
            try:
                transport.start_server(server=Server(attempts))
            except (paramiko.SSHException, EOFError):
                pass

        threading.Thread(target=accept, daemon=True).start()
        self.addCleanup(lambda: [t.close() for t in transports])
        self.addCleanup(listener.close)
        return listener.getsockname()[1], attempts

    def connect(self, server_key, pinned_key):
        port, attempts = self.serve(server_key)
        with tempfile.NamedTemporaryFile("w", suffix=".hosts") as known:
            if pinned_key:
                known.write(f"127.0.0.1 {pinned_key.get_name()} {pinned_key.get_base64()}\n")
                known.flush()
            env = {"SFTP_HOST": "127.0.0.1", "SFTP_PORT": str(port), "SFTP_USER": "u", "SFTP_PASSWORD": "p",
                   "SFTP_KNOWN_HOSTS": known.name}
            try:
                with patch.dict(os.environ, env), sftp.connect() as client:
                    self.assertIsNotNone(client)
            finally:
                self.attempts = attempts

    def test_only_the_pinned_server_receives_the_password(self):
        real, other = paramiko.ECDSAKey.generate(), paramiko.ECDSAKey.generate()
        self.connect(real, real)
        self.assertEqual(self.attempts, ["u"])
        with self.assertRaises(paramiko.SSHException):
            self.connect(other, real)
        self.assertEqual(self.attempts, [])
        with self.assertRaisesRegex(RuntimeError, "khóa ghim"):
            self.connect(real, None)


if __name__ == "__main__":
    unittest.main()
