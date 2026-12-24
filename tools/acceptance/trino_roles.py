"""Check the default-deny role rules against a running Trino. Writes only a view it is expected to be refused."""

import sys

from dashboard.trino import QueryError, Trino

READ = "SELECT count(*) n FROM lakehouse."
CASES = [  # user, statement, allowed
    ("someone", READ + "gold.rpt_store_daily", False),
    ("someone", READ + "serving.v_batch_coverage", False),
    ("trino", "SELECT count(*) n FROM system.runtime.queries", False),
    ("merchantpulse_dashboard", READ + "serving.v_store_sales_daily", True),
    ("merchantpulse_dashboard", READ + "serving.v_gold_freshness", True),
    ("merchantpulse_dashboard", READ + "gold.rpt_store_daily", False),
    ("merchantpulse_dashboard", READ + "silver.dim_merchant", False),
    ("analyst", READ + "silver.dim_merchant", True),
    ("analyst", READ + "serving.v_merchant_360_latest", True),
    ("analyst", "SELECT owner_phone FROM lakehouse.silver.dim_merchant LIMIT 1", False),
    ("analyst", "SELECT owner_name FROM lakehouse.bronze.core_merchant LIMIT 1", False),
    ("ml_readiness_observer", READ + 'gold."rpt_store_daily$snapshots"', True),
    ("ml_readiness_observer", "SELECT count(*) n FROM system.runtime.queries", True),
    ("p4-quality", READ + "bronze.core_payment_txn", True),
]
WRITES = [
    ("someone", "CREATE VIEW lakehouse.serving.v_role_probe AS SELECT 1 x"),
    ("analyst", "CREATE VIEW lakehouse.serving.v_role_probe AS SELECT 1 x"),
    ("analyst", "DELETE FROM lakehouse.gold.rpt_store_daily WHERE false"),
    ("merchantpulse_dashboard", "DELETE FROM lakehouse.gold.rpt_store_daily WHERE false"),
    ("p4-quality", "DELETE FROM lakehouse.gold.rpt_store_daily WHERE false"),
    ("p4-quality", "CREATE TABLE lakehouse.silver.role_probe (x integer)"),
    ("ml_publisher", "CREATE TABLE lakehouse.gold.role_probe (x integer)"),
]


class AnyStatement(Trino):
    """The dashboard client refuses non-SELECT text itself; here the server must refuse it."""

    def query(self, sql, **_):
        import re
        from unittest.mock import patch

        with patch.object(re, "match", return_value=True):
            return super()._query(sql)


def outcome(client, sql):
    try:
        client.query(sql)
        return "allowed"
    except QueryError as exc:
        return "denied" if exc.code == "PERMISSION_DENIED" else exc.code


def main(url):
    failures = 0
    checks = [(user, sql, "allowed" if ok else "denied") for user, sql, ok in CASES]
    checks += [(user, sql, "denied") for user, sql in WRITES]
    for user, sql, expected in checks:
        actual = outcome(AnyStatement(url, user=user), sql)
        failures += actual != expected
        print("PASS" if actual == expected else f"FAIL ({actual})", user, "|", sql)
    return failures


if __name__ == "__main__":
    sys.exit(1 if main(sys.argv[1]) else 0)
