"""Trino default-deny rules, service accounts."""

import json
import re
import subprocess
import unittest
from pathlib import Path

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

    def test_services_do_not_share_an_account(self):
        environment = {name: service.get("environment") or {} for name, service in self.services.items()}
        storage = {environment["spark-worker"]["AWS_ACCESS_KEY_ID"], environment["iceberg-rest"]["AWS_ACCESS_KEY_ID"],
                   environment["trino"]["TRINO_S3_ACCESS_KEY"]}
        self.assertEqual(len(storage), 3)
        self.assertNotEqual(environment["iceberg-rest"]["CATALOG_JDBC_USER"], "postgres")
        self.assertIn("//airflow_app:", environment["airflow-scheduler"]["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"])


if __name__ == "__main__":
    unittest.main()
