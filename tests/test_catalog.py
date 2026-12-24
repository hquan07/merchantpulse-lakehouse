"""Taking over the old Iceberg catalog, against an in-memory stand-in for Lakekeeper's API."""

import json
import unittest
from unittest.mock import MagicMock, patch

from code_etl.ops import catalog_setup as setup

ENV = dict(MINIO_WAREHOUSE_BUCKET="lakehouse", MINIO_CATALOG_USER="mp-catalog", MINIO_CATALOG_PASSWORD="first",
           ICEBERG_DB="iceberg", ICEBERG_DB_USER="iceberg_app", ICEBERG_DB_PASSWORD="x")  # fmt: skip
ROWS = [
    ("gold", "rpt_store_daily", "TABLE", "s3://lakehouse/gold/rpt_store_daily/metadata/2.metadata.json"),
    ("serving", "v_store_sales", "VIEW", "s3://lakehouse/serving/v_store_sales/metadata/1.gz.metadata.json"),
]

# Trino keeps old versions of a view; only the current one is carried over.
VIEW = {
    "current-version-id": 2,
    "versions": [
        {"version-id": 1, "schema-id": 0, "representations": [{"type": "sql", "dialect": "trino", "sql": "SELECT 1"}]},
        {"version-id": 2, "schema-id": 1, "representations": [{"type": "sql", "dialect": "trino", "sql": "SELECT 2"}]},
    ],
    "schemas": [{"schema-id": 0, "fields": []}, {"schema-id": 1, "fields": [{"id": 1, "name": "x"}]}],
    "properties": {"comment": "sales"},
}


class FakeCatalog:
    """Keeps what Lakekeeper 0.15.3 would keep, which has no register-view; `broken` makes one entry fail."""

    def __init__(self, broken=None):
        self.bootstrapped, self.warehouses, self.namespaces, self.entries = False, [], {}, {}
        self.writes, self.broken, self.secret = [], broken, None

    def call(self, method, path, body=None, missing=False):
        if method == "POST":
            self.writes.append(path.rsplit("/", 1)[1])
        if path.endswith("/info"):
            return {"bootstrapped": self.bootstrapped}
        if path.endswith("/bootstrap"):
            self.bootstrapped = True
        elif path.endswith("/storage-credential"):
            self.secret = body["new-storage-credential"]["secret-access-key"]
        elif path == "/management/v1/warehouse":
            if method == "GET":
                return {"warehouses": self.warehouses}
            self.warehouses.append({"name": body["warehouse-name"], "warehouse-id": "w1"})
            self.secret = body["storage-credential"]["secret-access-key"]
            return self.warehouses[-1]
        elif "/config?" in path:
            return {"defaults": {}, "overrides": {"prefix": "w1"}}
        elif path.endswith("/namespaces"):
            self.namespaces[body["namespace"][0]] = body["properties"]
        elif path.endswith(("/register", "/views")):
            if body["name"] == self.broken:
                raise setup.CatalogError("refused")
            if path.endswith("/register"):
                self.entries[f"{path.rsplit('/', 1)[0]}/tables/{body['name']}"] = {
                    "metadata-location": body["metadata-location"]
                }
            else:
                version = {**body["view-version"], "version-id": 1, "schema-id": 0}
                self.entries[f"{path}/{body['name']}"] = {"metadata-location": "s3://lakehouse/new", "metadata": {
                    "current-version-id": 1, "versions": [version],
                    "schemas": [{**body["schema"], "schema-id": 0}], "properties": body["properties"],
                }}  # fmt: skip
        elif path in self.entries:
            return self.entries[path]
        elif path.rsplit("/", 1)[1] in self.namespaces:
            return {}
        elif missing:
            return None
        else:
            raise AssertionError(f"unexpected call {method} {path}")
        return {}


class TakeOver(unittest.TestCase):
    def start(self, catalog, *, old=True, env=ENV):
        cursor = MagicMock()
        cursor.fetchone.return_value = (setup.OLD if old else None,)
        cursor.fetchall.side_effect = [ROWS, [("gold", "owner", "airflow")]]
        psycopg2 = MagicMock()
        psycopg2.connect.return_value.cursor.return_value.__enter__.return_value = cursor
        with patch.dict("sys.modules", psycopg2=psycopg2), patch.dict("os.environ", env, clear=True):
            with patch.object(setup, "Lakekeeper", return_value=catalog), patch("builtins.print"):
                with patch.object(setup, "read_object", return_value=json.dumps(VIEW).encode()):
                    code = setup.main()
        return code, any("RENAME" in call.args[0] for call in cursor.execute.call_args_list)

    def test_tables_keep_their_file_and_views_their_definition(self):
        catalog = FakeCatalog()
        self.assertEqual(self.start(catalog), (0, True))
        table, view = (next(v for k, v in catalog.entries.items() if f"/{kind}/" in k) for kind in ("tables", "views"))
        self.assertEqual(table["metadata-location"], ROWS[0][3])
        self.assertEqual(view["metadata"]["versions"][0]["representations"][0]["sql"], "SELECT 2")
        self.assertEqual(view["metadata"]["schemas"][0]["fields"], [{"id": 1, "name": "x"}])
        self.assertEqual(view["metadata"]["properties"], {"comment": "sales"})
        self.assertEqual(catalog.namespaces, {"gold": {"owner": "airflow"}, "serving": {}})

    def test_interrupted_take_over_is_completed_by_the_next_start(self):
        catalog = FakeCatalog(broken="v_store_sales")
        self.assertEqual(self.start(catalog), (1, False))
        catalog.broken = None
        self.assertEqual(self.start(catalog), (0, True))
        self.assertEqual(catalog.writes.count("register"), 1)
        self.assertEqual(len(catalog.entries), 2)

    def test_table_that_moved_on_is_never_overwritten(self):
        catalog = FakeCatalog()
        self.start(catalog)
        path = next(path for path in catalog.entries if "tables" in path)
        newer = {"metadata-location": "s3://lakehouse/gold/rpt_store_daily/metadata/3.metadata.json"}
        catalog.entries[path] = newer
        self.assertEqual(self.start(catalog), (1, False))
        self.assertEqual(catalog.entries[path], newer)

    def test_later_starts_only_refresh_the_storage_password(self):
        catalog = FakeCatalog()
        self.start(catalog)
        catalog.writes.clear()
        self.assertEqual(self.start(catalog, old=False, env={**ENV, "MINIO_CATALOG_PASSWORD": "second"}), (0, False))
        self.assertEqual((catalog.writes, catalog.secret), (["storage-credential"], "second"))


if __name__ == "__main__":
    unittest.main()
