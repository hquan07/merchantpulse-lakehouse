"""Trino default-deny rules."""

import json
import re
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


if __name__ == "__main__":
    unittest.main()
