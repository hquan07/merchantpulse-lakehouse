"""Read-only baseline master export, then verified isolated catalog/pool handoff."""

import argparse
import datetime as dt
import json
import re
import subprocess
import time
from pathlib import Path

from code_etl.streaming.catalog import validate as validate_public
from code_etl.streaming.contract import digest
from tools.cdc.p9_demo import run, save
from tools.cdc.p10_demo import verified
from tools.cdc.p10_merchants import operator_mode, source_identity
from tools.cdc.p10_progress import wait_trace
from tools.cdc.p10_service import alive, atomic, control, lock, read, start

BASELINE = "merchantpulse_lakehouse-postgres-core-1"
MERCHANT_FIELDS = {"merchant_id", "merchant_name", "mcc_code", "branch_code", "onboard_date", "stores"}
STORE_FIELDS = {
    "store_id",
    "store_name",
    "merchant_id",
    "mcc_code",
    "branch_code",
    "province_code",
    "district_code",
    "open_date",
}
EXPORT_SQL = """BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout='5s';
WITH selected AS (SELECT m.merchant_id FROM core.merchant m JOIN core.store s USING(merchant_id)
 WHERE m.status='ACTIVE' AND s.status='ACTIVE' GROUP BY m.merchant_id HAVING count(*)>=2
 ORDER BY m.merchant_id LIMIT 5)
SELECT coalesce(json_agg(t),'[]') FROM (SELECT m.merchant_id,m.merchant_name,m.mcc_code,m.branch_code,m.onboard_date,
 (SELECT json_agg(x) FROM (SELECT store_id,store_name,merchant_id,mcc_code,branch_code,
  province_code,district_code,open_date
  FROM core.store s WHERE s.merchant_id=m.merchant_id AND status='ACTIVE' ORDER BY store_id LIMIT 2) x) stores
 FROM core.merchant m JOIN selected USING(merchant_id) ORDER BY m.merchant_id) t;
COMMIT;"""


def validate_snapshot(rows):
    if not isinstance(rows, list) or len(rows) != 5:
        raise ValueError("Require exactly five baseline merchants")
    merchants, stores = set(), set()
    for m in rows:
        if set(m) != MERCHANT_FIELDS or len(m["stores"]) != 2 or m["merchant_id"] in merchants:
            raise ValueError("Invalid merchant snapshot")
        merchants.add(m["merchant_id"])
        for row, kind in [(m, "merchant"), *[(s, "store") for s in m["stores"]]]:
            fields = MERCHANT_FIELDS if kind == "merchant" else STORE_FIELDS
            if set(row) != fields:
                raise ValueError("Unexpected source field")
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,20}", row[kind + "_id"]):
                raise ValueError("Invalid source key")
            name = row[kind + "_name"]
            if not isinstance(name, str) or not 1 <= len(name) <= 200 or any(ord(c) < 32 for c in name):
                raise ValueError("Invalid source business name")
            if not re.fullmatch(r"\d{4}", row["mcc_code"]):
                raise ValueError("Invalid source MCC")
            for key in ("branch_code", "province_code", "district_code"):
                if key in row and not re.fullmatch(r"[A-Za-z0-9_-]{1,10}", row[key]):
                    raise ValueError("Invalid dimension key")
            dt.date.fromisoformat(row["onboard_date" if kind == "merchant" else "open_date"])
            if kind == "store":
                if row["store_id"] in stores or row["merchant_id"] != m["merchant_id"]:
                    raise ValueError("Duplicate store or incorrect parent")
                stores.add(row["store_id"])
    return rows


def capture():
    info = json.loads(run(["docker", "inspect", BASELINE]))[0]
    labels = info["Config"]["Labels"]
    assert labels["com.docker.compose.project"] == "merchantpulse_lakehouse"
    assert labels["com.docker.compose.service"] == "postgres-core"
    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            BASELINE,
            "sh",
            "-c",
            'exec psql -XqAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"',
        ],
        input=EXPORT_SQL,
        text=True,
        capture_output=True,
        check=True,
    )
    rows = validate_snapshot(json.loads(result.stdout.strip()))
    return dict(catalog_id=digest(rows), captured_at=dt.datetime.now(dt.UTC).isoformat(), merchants=rows)


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def master_sql(snapshot):
    rows = validate_snapshot(snapshot["merchants"])
    statements = [
        "ALTER TABLE p10.session_guard ADD COLUMN IF NOT EXISTS catalog_id text;",
        "CREATE TABLE IF NOT EXISTS p10.generator_pairs(catalog_id text NOT NULL,"
        "store_id varchar(20) NOT NULL,merchant_id varchar(20) NOT NULL,PRIMARY KEY(catalog_id,store_id));",
    ]
    for m in rows:
        values = [m[k] for k in ("merchant_id", "merchant_name", "mcc_code", "branch_code", "onboard_date")]
        statements.append(
            "INSERT INTO core.merchant(merchant_id,merchant_name,mcc_code,branch_code,onboard_date,"
            "owner_name,owner_phone,status,updated_at) VALUES ("
            + ",".join(map(literal, values))
            + ",'Isolated synthetic owner','0000000000','ACTIVE',now()) ON CONFLICT(merchant_id) DO NOTHING;"
        )
        for s in m["stores"]:
            fields = (
                "store_id",
                "merchant_id",
                "store_name",
                "mcc_code",
                "branch_code",
                "province_code",
                "district_code",
                "open_date",
            )
            statements.append(
                "INSERT INTO core.store("
                + ",".join(fields)
                + ",status,updated_at) VALUES ("
                + ",".join(literal(s[k]) for k in fields)
                + ",'ACTIVE',now()) ON CONFLICT(store_id) DO NOTHING;"
            )
            statements.append(
                "INSERT INTO p10.generator_pairs VALUES ("
                + ",".join(literal(v) for v in (snapshot["catalog_id"], s["store_id"], m["merchant_id"]))
                + ") ON CONFLICT(catalog_id,store_id) DO NOTHING;"
            )
    return "\n".join(statements)


def source_snapshot(d, snapshot):
    ids = ",".join(literal(m["merchant_id"]) for m in snapshot["merchants"])
    observed = json.loads(
        d.pg(f"""SELECT json_agg(t ORDER BY merchant_id) FROM (
      SELECT merchant_id,merchant_name,mcc_code,branch_code,onboard_date,
      (SELECT json_agg(x ORDER BY store_id) FROM (SELECT store_id,store_name,merchant_id,mcc_code,branch_code,
        province_code,district_code,open_date FROM core.store s
        WHERE s.merchant_id=m.merchant_id AND status='ACTIVE') x) stores
      FROM core.merchant m WHERE merchant_id IN ({ids}) AND status='ACTIVE') t""")
    )
    assert observed == snapshot["merchants"], "Copied IDs/names/attributes differ from captured baseline"


def public_catalog(d, snapshot):
    names = json.loads(
        d.pg("""SELECT json_build_object(
      'merchants',(SELECT json_agg(t ORDER BY merchant_id)
        FROM (SELECT merchant_id,merchant_name FROM core.merchant) t),
      'stores',(SELECT json_agg(t ORDER BY store_id)
        FROM (SELECT store_id,merchant_id,store_name FROM core.store) t))""")
    )
    selected = {m["merchant_id"] for m in snapshot["merchants"]}
    for kind in ("merchants", "stores"):
        for row in names[kind]:
            row["source_kind"] = "baseline_copy" if row["merchant_id"] in selected else "isolated_demo"
    result = dict(names, catalog_id=snapshot["catalog_id"], captured_at=snapshot["captured_at"])
    validate_public(result)
    return result


def install(d):
    with lock(d.out / "catalog-import.lock", True):
        return _install(d)


def _install(d):
    manifest = d.out / "original-catalog.json"
    if not manifest.exists():
        atomic(manifest, capture())
    snapshot = read(manifest)
    validate_snapshot(snapshot["merchants"])
    assert snapshot["catalog_id"] == digest(snapshot["merchants"])
    journal = d.out / "catalog-import.json"
    mode = operator_mode(read(d.out / "periodic-control.json")["mode"], read(journal) if journal.exists() else None)
    report = dict(catalog_id=snapshot["catalog_id"], captured_at=snapshot["captured_at"], prior_mode=mode)
    atomic(journal, dict(report, phase="prepared"))
    control(d, "stopped")
    deadline = time.monotonic() + 180
    while alive(d):
        if time.monotonic() >= deadline:
            raise RuntimeError("Periodic worker has not stopped")
        time.sleep(1)
    try:
        with lock(d.out / "periodic-worker.lock", True), lock(d.out / "p10-publisher.lock", True):
            assert d.pg("SELECT paused FROM p10.session_guard") == "t"
            assert d.pg("SELECT token FROM p10.session_guard") == d.s["token"]
            before = wait_trace(d)
            report.update(
                payment_before=source_identity(d),
                kafka_end=before["kafka_end"],
                query_id=before["checkpoint"]["query_id"],
            )
            atomic(journal, dict(report, phase="drained"))
            d.dc("stop", "--timeout", "60", "consumer")
            states = [
                json.loads(line) for line in d.dc("ps", "-a", "--format", "json", "consumer").splitlines() if line
            ]
            assert states and all(s["State"] != "running" for s in states)
            d.pg(
                "BEGIN; SELECT id FROM p10.session_guard WHERE id=1 FOR UPDATE;\n" + master_sql(snapshot) + "\nCOMMIT;"
            )
            source_snapshot(d, snapshot)
            public = public_catalog(d, snapshot)
            save(d.out / "catalog-dimensions.json", dict(snapshot, public=public, session_token=d.s["token"]))
            d.spark("original-catalog", "tools/cdc/p10_catalog_dimensions.py")
            assert source_identity(d) == report["payment_before"] and d.end() == report["kafka_end"]
            assert (
                d.pg("SELECT count(*) FROM p10.generator_pairs WHERE catalog_id=" + literal(snapshot["catalog_id"]))
                == "10"
            )
            d.pg(
                "UPDATE p10.session_guard SET catalog_id=" + literal(snapshot["catalog_id"]) + " WHERE id=1 AND paused"
            )
            report["activated_at"] = dt.datetime.now(dt.UTC).isoformat()
            d.dc("up", "-d", "--no-deps", "consumer")
            after = wait_trace(d)
            assert after["checkpoint"]["query_id"] == report["query_id"] and after["kafka_end"] == report["kafka_end"]
            report.update(
                passed=True,
                phase="reconciled",
                payment_after=source_identity(d),
                merchants=[m["merchant_id"] for m in snapshot["merchants"]],
                stores=[s["store_id"] for m in snapshot["merchants"] for s in m["stores"]],
            )
            atomic(journal, report)
        retained = read(d.out / "periodic-state.json")
        start(
            d,
            retained["job"],
            retained["count"],
            retained["interval"],
            retained["max_rows"],
            retained["max_minutes"],
            True,
            retained["hourly_limit"],
            initial_mode=mode,
        )
        print(json.dumps(report), flush=True)
        return report
    except Exception:
        atomic(journal, dict(report, phase="needs_reconciliation", passed=False))
        d.pg("UPDATE p10.session_guard SET paused=true")
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session", type=Path, required=True)
    install(verified(parser.parse_args().session))


if __name__ == "__main__":
    main()
