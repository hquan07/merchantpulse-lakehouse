"""I4 publish validated local results into separate ML tables and read-only serving views."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import subprocess
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from dashboard.trino import Trino
from tools.insights.readiness import TABLES, snapshots
from tools.quality.gate import require_quality


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def execute(sql, url):
    headers = {"X-Trino-User": "ml_publisher", "X-Trino-Session": "query_max_run_time=45s"}
    request = Request(url + "/v1/statement", data=sql.encode(), headers=headers, method="POST")
    deadline = time.monotonic() + 50
    continuation = None
    complete = False
    try:
        while True:
            with urlopen(request, timeout=min(10, max(0.1, deadline - time.monotonic()))) as response:
                body = json.load(response)
            if "error" in body:
                raise RuntimeError(body["error"]["message"])
            if not body.get("nextUri"):
                complete = True
                return
            part = urlsplit(body["nextUri"])
            continuation = url + part.path + ("?" + part.query if part.query else "")
            if time.monotonic() > deadline:
                raise TimeoutError("ML publish statement timed out")
            request = Request(continuation, headers=headers)
    finally:
        if continuation and not complete:
            try:
                urlopen(Request(continuation, headers=headers, method="DELETE"), timeout=3).close()
            except OSError:
                pass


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
    for kind, filename in [
        ("alerts", "alerts.json"),
        ("anomalies", "daily_signals.json"),
        ("segments", "segments.json"),
        ("forecasts", "forecasts.json"),
    ]:
        for r in json.loads((root / filename).read_text()):
            yield kind, r
    series = defaultdict(list)
    daily = json.loads((root / "daily_signals.json").read_text())
    anomalies = defaultdict(list)
    for signal in daily:
        anomalies[(signal["merchant_id"], signal["data_date"])].append(signal["reason"])
    segments = {r["merchant_id"]: r for r in json.loads((root / "segments.json").read_text())}
    with (features / "features.jsonl").open() as stream:
        for line in stream:
            r = json.loads(line)
            point = {
                k: r[k] for k in ("data_date", "revenue", "txn_count", "revenue_baseline", "eligibility", "mcc_code")
            }
            reasons = anomalies.get((r["merchant_id"], r["data_date"]), [])
            point["anomaly_revenue"] = r["revenue"] if any(reason.startswith("REVENUE") for reason in reasons) else None
            point["signal_reasons"] = ",".join(reasons)
            series[r["merchant_id"]].append(point)
    for merchant, points in series.items():
        yield (
            "merchant",
            dict(
                merchant_id=merchant,
                data_date=points[-1]["data_date"],
                mcc_code=points[-1]["mcc_code"],
                series=points,
                segment=segments.get(merchant),
                eligible_status=points[-1]["eligibility"],
                anomaly_days=sum(bool(p["signal_reasons"]) for p in points),
            ),
        )


def bulk_write(models, features, run_id):
    staging = models.parent / (run_id + "-staging.jsonl")
    count = 0
    with staging.open("w") as output:
        for kind, record in records(models, features):
            row = dict(
                run_id=run_id,
                kind=kind,
                merchant_id=record["merchant_id"],
                data_date=record["data_date"],
                mcc_code=record["mcc_code"],
                severity=record.get("severity", ""),
                payload=json.dumps(record, ensure_ascii=False, allow_nan=False),
            )
            output.write(json.dumps(row, ensure_ascii=False) + "\n")
            count += 1
    spark = Path(os.getenv("SPARK_HOME", "/opt/spark")) / "bin/spark-submit"
    if not spark.exists():
        raise RuntimeError("Run ML publication through tools/insights/run_airflow.sh with bundled Spark")
    try:
        subprocess.run(
            [
                str(spark),
                "--master",
                "local[2]",
                "--driver-memory",
                "512m",
                "--conf",
                "spark.executor.memory=512m",
                "tools/insights/bulk_writer.py",
                "--input",
                str(staging),
                "--run-id",
                run_id,
                "--rows",
                str(count),
            ],
            check=True,
            timeout=600,
            env=dict(
                os.environ,
                PYSPARK_PYTHON=os.getenv("INSIGHTS_PYTHON", "/opt/insights-venv/bin/python"),
                PYSPARK_DRIVER_PYTHON=os.getenv("INSIGHTS_PYTHON", "/opt/insights-venv/bin/python"),
            ),
        )
    finally:
        staging.unlink(missing_ok=True)
    return count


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
    for name, expected in report.get("score_checksums", {}).items():
        if hashlib.sha256((args.models / name).read_bytes()).hexdigest() != expected:
            raise ValueError("Scored artifact checksum mismatch")
    client = Trino(url=args.url, user="ml_readiness_observer")
    if snapshots(client) != feature["source_snapshots"]:
        raise ValueError("Source changed, create a new revision")
    checksums = {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in args.models.iterdir()
        if p.is_file() and p.name != "published.json"
    }
    run_id = hashlib.sha256(json.dumps(checksums, sort_keys=True).encode()).hexdigest()[:24]
    lock_path = Path(os.getenv("INSIGHTS_LOCK_PATH", ".insights-local/publish.lock"))
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        attempt = require_quality(client, feature, run_id, lock_path.parent / "quality")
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
            if snapshots(client) != feature["source_snapshots"]:
                raise ValueError("Source changed before activation")
            if not activated:
                execute(
                    "INSERT INTO lakehouse.ml.insight_activations VALUES (" + literal(run_id) + ",current_timestamp)",
                    args.url,
                )
            (args.models / "published.json").write_text(
                json.dumps(json.loads(existing[0]["manifest"]), indent=2) + "\n"
            )
            print(json.dumps(dict(run_id=run_id, status="already_published")))
            return
        count = bulk_write(args.models, args.features, run_id)
        actual = client.query(f"SELECT count(*) n FROM lakehouse.ml.insight_results WHERE run_id={literal(run_id)}")[0][
            "n"
        ]
        if actual != count or snapshots(client) != feature["source_snapshots"]:
            raise ValueError("Publish count or snapshot verification failed")
        manifest = dict(
            report,
            run_id=run_id,
            status="PUBLISHED",
            quality_attempt=attempt,
            artifact_checksums=checksums,
            source_snapshots=feature["source_snapshots"],
            data_date=feature["data_end"],
            data_start=feature["data_start"],
            row_count=count,
            model_version="median_mad_v1+pos_recon_v1+kmeans_v2+forecast_v1",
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
