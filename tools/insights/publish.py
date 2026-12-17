"""I4 publish validated local results into separate ML tables and read-only serving views."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from dashboard.trino import Trino
from tools.insights.readiness import TABLES, snapshots


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def execute(sql, url):
    request = Request(url + "/v1/statement", data=sql.encode(), headers={"X-Trino-User": "ml_publisher"}, method="POST")
    deadline = time.monotonic() + 50
    while True:
        with urlopen(request, timeout=10) as response:
            body = json.load(response)
        if "error" in body:
            raise RuntimeError(body["error"]["message"])
        if not body.get("nextUri"):
            return
        if time.monotonic() > deadline:
            raise TimeoutError("ML publish statement timed out")
        part = urlsplit(body["nextUri"])
        request = Request(
            url + part.path + ("?" + part.query if part.query else ""), headers={"X-Trino-User": "ml_publisher"}
        )


SOURCE_MATCHES = " AND ".join(
    f"json_extract_scalar(r.manifest, '$.source_snapshots[\"{name}\"][0].snapshot_id')="
    f"(SELECT cast(snapshot_id AS varchar) FROM lakehouse.{name.split('.')[0]}."
    f'"{name.split(".")[1]}$snapshots" ORDER BY committed_at DESC LIMIT 1)'
    for name in TABLES
)

DDL = [
    "CREATE SCHEMA IF NOT EXISTS lakehouse.ml",
    """CREATE TABLE IF NOT EXISTS lakehouse.ml.insight_results (
      run_id varchar,kind varchar,merchant_id varchar,data_date date,mcc_code varchar,severity varchar,payload varchar)
      WITH (format='PARQUET')""",
    """CREATE TABLE IF NOT EXISTS lakehouse.ml.insight_runs (
      run_id varchar,manifest varchar,published_at timestamp(6) with time zone) WITH (format='PARQUET')""",
    """CREATE TABLE IF NOT EXISTS lakehouse.ml.insight_activations (
      run_id varchar,activated_at timestamp(6) with time zone) WITH (format='PARQUET')""",
    f"""CREATE OR REPLACE VIEW lakehouse.serving.v_insights_runs SECURITY DEFINER AS
      SELECT r.*,({SOURCE_MATCHES}) source_matches,a.run_id IS NOT NULL is_active
      FROM lakehouse.ml.insight_runs r LEFT JOIN
      (SELECT run_id FROM lakehouse.ml.insight_activations ORDER BY activated_at DESC LIMIT 1) a
      ON r.run_id=a.run_id""",
    """CREATE OR REPLACE VIEW lakehouse.serving.v_insights_results SECURITY DEFINER AS
      SELECT s.* FROM lakehouse.ml.insight_results s
      WHERE EXISTS (SELECT 1 FROM lakehouse.ml.insight_runs r WHERE r.run_id=s.run_id)""",
]


def records(root, features):
    for kind, filename in [("alerts", "alerts.json"), ("segments", "segments.json")]:
        for r in json.loads((root / filename).read_text()):
            yield kind, r
    series = defaultdict(list)
    with (features / "features.jsonl").open() as stream:
        for line in stream:
            r = json.loads(line)
            series[r["merchant_id"]].append(
                {k: r[k] for k in ("data_date", "revenue", "txn_count", "revenue_baseline", "eligibility", "mcc_code")}
            )
    for merchant, points in series.items():
        yield (
            "merchant",
            dict(
                merchant_id=merchant, data_date=points[-1]["data_date"], mcc_code=points[-1]["mcc_code"], series=points
            ),
        )


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--features", type=Path, required=True)
    parser.add_argument("--url", default="http://127.0.0.1:8085")
    args = parser.parse_args()
    report = json.loads((args.models / "run.json").read_text())
    feature = json.loads((args.features / "manifest.json").read_text())
    if report["status"] != "EVALUATED" or report["input_fingerprint"] != feature["input_fingerprint"]:
        raise ValueError("Unverified model run")
    if hashlib.sha256((args.features / "features.jsonl").read_bytes()).hexdigest() != feature["sha256"]:
        raise ValueError("Feature checksum mismatch")
    client = Trino(url=args.url, user="ml_readiness_observer")
    if snapshots(client) != feature["source_snapshots"]:
        raise ValueError("Source changed, create a new revision")
    checksums = {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in args.models.iterdir()
        if p.is_file() and p.name != "published.json"
    }
    run_id = hashlib.sha256(json.dumps(checksums, sort_keys=True).encode()).hexdigest()[:24]
    with (args.models.parent / "publish.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for sql in DDL:
            execute(sql, args.url)
        existing = client.query(f"SELECT run_id,manifest FROM lakehouse.ml.insight_runs WHERE run_id={literal(run_id)}")
        if existing:
            expected = json.loads(existing[0]["manifest"])["row_count"]
            actual = client.query(
                f"SELECT count(*) n FROM lakehouse.ml.insight_results WHERE run_id={literal(run_id)}"
            )[0]["n"]
            if expected != actual:
                raise ValueError("Published result count mismatch")
            activated = client.query(
                f"SELECT count(*) n FROM lakehouse.ml.insight_activations WHERE run_id={literal(run_id)}"
            )[0]["n"]
            if not activated:
                execute(
                    "INSERT INTO lakehouse.ml.insight_activations VALUES (" + literal(run_id) + ",current_timestamp)",
                    args.url,
                )
            print(json.dumps(dict(run_id=run_id, status="already_published")))
            return
        execute(f"DELETE FROM lakehouse.ml.insight_results WHERE run_id={literal(run_id)}", args.url)
        count = 0
        batch = []
        for kind, r in records(args.models, args.features):
            batch.append(
                "("
                + ",".join(
                    [
                        literal(run_id),
                        literal(kind),
                        literal(r["merchant_id"]),
                        "DATE " + literal(r["data_date"]),
                        literal(r["mcc_code"]),
                        literal(r.get("severity", "")),
                        literal(json.dumps(r, ensure_ascii=False, allow_nan=False)),
                    ]
                )
                + ")"
            )
            count += 1
            if len(batch) >= 100 or sum(len(item) for item in batch) > 150000:
                execute("INSERT INTO lakehouse.ml.insight_results VALUES " + ",".join(batch), args.url)
                batch = []
        if batch:
            execute("INSERT INTO lakehouse.ml.insight_results VALUES " + ",".join(batch), args.url)
        actual = client.query(f"SELECT count(*) n FROM lakehouse.ml.insight_results WHERE run_id={literal(run_id)}")[0][
            "n"
        ]
        if actual != count or snapshots(client) != feature["source_snapshots"]:
            raise ValueError("Publish count or snapshot verification failed")
        manifest = dict(
            report,
            run_id=run_id,
            status="PUBLISHED",
            artifact_checksums=checksums,
            source_snapshots=feature["source_snapshots"],
            data_date="2026-11-30",
            row_count=count,
            model_version="median_mad_v1+kmeans_v1",
            published_at=datetime.now(UTC).isoformat(),
        )
        execute(
            "INSERT INTO lakehouse.ml.insight_runs VALUES ("
            + literal(run_id)
            + ","
            + literal(json.dumps(manifest, ensure_ascii=False))
            + ",current_timestamp)",
            args.url,
        )
        execute(
            "INSERT INTO lakehouse.ml.insight_activations VALUES (" + literal(run_id) + ",current_timestamp)", args.url
        )
        (args.models / "published.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")
        print(json.dumps(dict(run_id=run_id, status="PUBLISHED", rows=count)))


if __name__ == "__main__":
    main()
