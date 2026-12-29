"""Chuẩn bị catalog Lakekeeper mỗi lần `docker compose up`: khởi tạo, warehouse `lakehouse`, tiếp quản catalog cũ.

Catalog cũ (tabulario/iceberg-rest) giữ mỗi bảng, view một dòng trong `iceberg_tables`, trỏ tới file metadata trên
MinIO. Tiếp quản nghĩa là đăng ký đúng file đó của từng bảng với Lakekeeper: không chép, không ghi lại dữ liệu. View thì
tạo lại từ định nghĩa hiện hành trong file cũ, vì Lakekeeper chưa đăng ký được view có sẵn. Chỉ khi mọi bảng và view đã
đúng thì `iceberg_tables` mới đổi tên thành `iceberg_tables_migrated`, nên dừng giữa chừng thì lần sau làm tiếp.

Quay lại catalog cũ chỉ an toàn khi chưa có bảng nào được ghi qua Lakekeeper: xem docs/how_to_run.md.
"""
from __future__ import annotations

import gzip
import hashlib
import hmac
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from contextlib import closing
from datetime import UTC, datetime

WAREHOUSE = "lakehouse"
REGION = "us-east-1"
OLD, DONE = "iceberg_tables", "iceberg_tables_migrated"


class CatalogError(RuntimeError):
    """Lý do dừng, viết cho người vận hành."""


class Lakekeeper:
    def __init__(self, url: str):
        self.url = url.rstrip("/")

    def call(self, method: str, path: str, body: dict | None = None, missing: bool = False) -> dict | None:
        """Gọi API; `missing=True` thì 404 trả None. Lỗi chỉ nêu loại và thông điệp, không in nội dung đã gửi."""
        request = urllib.request.Request(self.url + path, method=method, headers={"Content-Type": "application/json"},
                                         data=None if body is None else json.dumps(body).encode())
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as error:
            if error.code == 404 and missing:
                return None
            try:
                detail = json.loads(error.read())["error"]
                detail = f"{detail.get('type')}: {detail.get('message')}"
            except (ValueError, KeyError, TypeError):
                detail = "không đọc được chi tiết"
            raise CatalogError(f"{method} {path}: HTTP {error.code}, {detail}") from None


def minio(env) -> str:
    return env.get("MINIO_ENDPOINT", "http://minio:9000").rstrip("/")


def storage(env) -> dict:
    return {
        "storage-profile": {
            "type": "s3", "flavor": "s3-compat", "bucket": env["MINIO_WAREHOUSE_BUCKET"], "region": REGION,
            "endpoint": minio(env), "path-style-access": True,
            # Spark và Trino có tài khoản MinIO riêng nên catalog không cấp khóa hay ký hộ
            "sts-enabled": False, "remote-signing-enabled": False,
            "storage-layout": {"type": "full-hierarchy", "namespace": "{name}", "tabular": "{name}-{uuid}"},
        },
        "storage-credential": {
            "type": "s3", "credential-type": "access-key",
            "access-key-id": env["MINIO_CATALOG_USER"], "secret-access-key": env["MINIO_CATALOG_PASSWORD"],
        },
    }


def ensure_warehouse(catalog: Lakekeeper, env) -> str:
    """Tạo warehouse nếu chưa có; có rồi thì ghi lại khóa MinIO để đổi mật khẩu trong docker/.env có tác dụng."""
    if not catalog.call("GET", "/management/v1/info")["bootstrapped"]:
        catalog.call("POST", "/management/v1/bootstrap", {"accept-terms-of-use": True})
    settings = storage(env)
    found = [w for w in catalog.call("GET", "/management/v1/warehouse")["warehouses"] if w["name"] == WAREHOUSE]
    if found:
        warehouse = found[0]["warehouse-id"]
        catalog.call("POST", f"/management/v1/warehouse/{warehouse}/storage-credential",
                     {"new-storage-credential": settings["storage-credential"]})
        return warehouse
    return catalog.call("POST", "/management/v1/warehouse",
                        {"warehouse-name": WAREHOUSE, "delete-profile": {"type": "hard"}, **settings})["warehouse-id"]


def read_object(location: str, env) -> bytes:
    """Đọc một file trên MinIO bằng chữ ký AWS v4; image này không có thư viện S3 cho Python."""
    moment = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = "/" + urllib.parse.quote(location.split("://", 1)[1])
    headers = {"host": urllib.parse.urlsplit(minio(env)).netloc,
               "x-amz-content-sha256": hashlib.sha256(b"").hexdigest(), "x-amz-date": moment}
    names = ";".join(headers)
    canonical = "\n".join(["GET", path, "", *(f"{k}:{v}" for k, v in headers.items()), "", names,
                           headers["x-amz-content-sha256"]])
    scope = [moment[:8], REGION, "s3", "aws4_request"]
    key = ("AWS4" + env["MINIO_CATALOG_PASSWORD"]).encode()
    for part in scope:
        key = hmac.digest(key, part.encode(), "sha256")
    text = "\n".join(["AWS4-HMAC-SHA256", moment, "/".join(scope), hashlib.sha256(canonical.encode()).hexdigest()])
    headers["Authorization"] = (f"AWS4-HMAC-SHA256 Credential={env['MINIO_CATALOG_USER']}/{'/'.join(scope)}, "
                                f"SignedHeaders={names}, Signature={hmac.digest(key, text.encode(), 'sha256').hex()}")
    try:
        with urllib.request.urlopen(urllib.request.Request(minio(env) + path, headers=headers), timeout=60) as r:
            data = r.read()
    except urllib.error.HTTPError as error:
        raise CatalogError(f"Không đọc được {location}: HTTP {error.code}") from None
    return gzip.decompress(data) if data[:2] == b"\x1f\x8b" else data


def definition(metadata: dict) -> dict:
    """Phần hiện hành của một view: câu SQL, schema, thuộc tính. Bỏ số hiệu phiên bản vì mỗi catalog tự đánh số."""
    version = next(v for v in metadata["versions"] if v["version-id"] == metadata["current-version-id"])
    schema = next(s for s in metadata["schemas"] if s["schema-id"] == version["schema-id"])
    return {"version": {k: v for k, v in version.items() if k not in ("version-id", "schema-id", "timestamp-ms")},
            "schema": {k: v for k, v in schema.items() if k != "schema-id"}, "properties": metadata["properties"]}


def create_view(name: str, view: dict) -> dict:
    now = int(datetime.now(UTC).timestamp() * 1000)
    return {"name": name, "properties": view["properties"], "schema": {**view["schema"], "schema-id": 0},
            "view-version": {**view["version"], "version-id": 1, "schema-id": 0, "timestamp-ms": now}}


def adopt(catalog: Lakekeeper, env, prefix: str, rows: list[tuple], properties: dict[str, dict]) -> int:
    """Đăng ký từng bảng, tạo lại từng view, rồi đọc lại để chắc chắn catalog mới giữ đúng nội dung."""
    base = f"/catalog/v1/{prefix}/namespaces"
    for namespace in sorted({row[0] for row in rows} | set(properties)):
        if "." in namespace:
            raise CatalogError(f"Namespace nhiều cấp chưa được hỗ trợ: {namespace}")
        if catalog.call("GET", f"{base}/{quote(namespace)}", missing=True) is None:
            catalog.call("POST", base, {"namespace": [namespace], "properties": properties.get(namespace, {})})
    for namespace, name, kind, location in rows:
        path = f"{base}/{quote(namespace)}"
        if kind == "VIEW":
            wanted = definition(json.loads(read_object(location, env)))
            entry, request = f"{path}/views/{quote(name)}", (f"{path}/views", create_view(name, wanted))
        else:
            wanted = location
            entry, request = f"{path}/tables/{quote(name)}", (f"{path}/register", {"name": name,
                                                                                  "metadata-location": location})
        loaded = catalog.call("GET", entry, missing=True)
        if loaded is None:
            catalog.call("POST", *request)
            loaded = catalog.call("GET", entry)
        if (definition(loaded["metadata"]) if kind == "VIEW" else loaded["metadata-location"]) != wanted:
            raise CatalogError(f"{namespace}.{name} ở catalog mới khác catalog cũ: dừng để kiểm tra")
    return len(rows)


def quote(name: str) -> str:
    return urllib.parse.quote(name, safe="")


def old_catalog(cursor) -> tuple[list[tuple], dict[str, dict]] | None:
    cursor.execute("SELECT to_regclass(%s)", ("public." + OLD,))
    if cursor.fetchone()[0] is None:
        return None
    # Giữ khóa tới khi đổi tên xong: hai lần `up` cùng lúc không tranh nhau
    cursor.execute(f"LOCK TABLE {OLD} IN ACCESS EXCLUSIVE MODE")
    # Catalog cũ tạo trước khi có view thì chưa có cột iceberg_type; to_jsonb đọc được cả hai dạng
    cursor.execute(f"SELECT table_namespace, table_name, coalesce(to_jsonb(t) ->> 'iceberg_type', 'TABLE'), "
                   f"metadata_location FROM {OLD} t ORDER BY 1, 2")
    rows = cursor.fetchall()
    cursor.execute("SELECT namespace, property_key, property_value FROM iceberg_namespace_properties "
                   "WHERE property_key <> 'exists' ORDER BY 1, 2")
    properties: dict[str, dict] = {}
    for namespace, key, value in cursor.fetchall():
        properties.setdefault(namespace, {})[key] = value
    return rows, properties


def main() -> int:
    import psycopg2

    env = os.environ
    catalog = Lakekeeper(env.get("CATALOG_URL", "http://iceberg-rest:8181"))
    try:
        warehouse = ensure_warehouse(catalog, env)
        prefix = catalog.call("GET", f"/catalog/v1/config?warehouse={WAREHOUSE}")
        prefix = {**prefix.get("defaults", {}), **prefix.get("overrides", {})}.get("prefix", warehouse)
        with closing(psycopg2.connect(host=env.get("ICEBERG_DB_HOST", "postgres"), dbname=env["ICEBERG_DB"],
                                      user=env["ICEBERG_DB_USER"], password=env["ICEBERG_DB_PASSWORD"])
                     ) as db, db, db.cursor() as cursor:
            old = old_catalog(cursor)
            if old is not None:
                count = adopt(catalog, env, prefix, *old)
                cursor.execute(f"ALTER TABLE {OLD} RENAME TO {DONE}")
                print(f"Đã tiếp quản {count} bảng và view từ catalog cũ")
    except CatalogError as error:
        print(f"LỖI: {error}", file=sys.stderr)
        return 1
    print(f"Catalog sẵn sàng, warehouse {WAREHOUSE}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
