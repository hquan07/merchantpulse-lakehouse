"""Read-only Insights publication gate with one immutable local report per attempt."""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from dashboard.trino import Trino
from tools.insights.readiness import TABLES, snapshots
from tools.quality.rules import CONTRACT, SCHEMA, compatible, rules


def schema_ok(rows):
    columns = {r["column_name"]: r["data_type"] for r in rows}
    nullable = CONTRACT["nullable"] + [
        r["column_name"] for r in rows if r["column_name"] not in CONTRACT["columns"] and r["is_nullable"] == "YES"
    ]
    return compatible(dict(CONTRACT, columns=columns, nullable=nullable))


def event(report):
    return dict(
        eventType="COMPLETE" if report["allowed"] else "FAIL",
        eventTime=report["checked_at"],
        run=dict(runId=report["attempt"]),
        job=dict(namespace="merchantpulse", name="insights.quality"),
        producer="https://github.com/hquan07/merchantpulse-lakehouse",
        schemaURL="https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent",
        inputs=[dict(namespace="iceberg://lakehouse", name=name) for name in report["snapshots"]],
        outputs=[dict(namespace="file://merchantpulse", name="quality/" + report["attempt"] + ".json")],
    )


def assess(client, feature, run_id, directory):
    start, end = feature["data_start"], feature["data_end"]
    expected = feature["source_snapshots"]
    report = dict(
        attempt=str(uuid4()),
        run_id=run_id,
        contract=CONTRACT["version"],
        start=start,
        end=end,
        snapshots={name: rows[0]["snapshot_id"] for name, rows in expected.items() if rows and name in TABLES},
        checks={},
        allowed=False,
    )
    checks = report["checks"]
    current = "SCHEMA"
    try:
        if not schema_ok(client.query(SCHEMA)):
            checks[current] = dict(level="BLOCK", counts={"schema": 1})
        else:
            for current, (level, _, sql) in rules(start, end, bool(feature.get("requested_end"))).items():
                rows = client.query(sql)
                checks[current] = dict(level=level, counts={str(r["day_key"]): r["n"] for r in rows})
        current = "SNAPSHOT"
        if set(report["snapshots"]) != set(TABLES) or snapshots(client) != expected:
            checks[current] = dict(level="BLOCK", counts={"source": 1})
        report["allowed"] = not any(c["level"] != "WARN" and c["counts"] for c in checks.values())
    except Exception:
        checks[current] = dict(level="BLOCK", counts={"query_error": 1})
        raise
    finally:
        report["quarantined_partitions"] = sorted(
            {day for check in checks.values() if check["level"] == "QUARANTINE" for day in check["counts"]}
        )
        report["checked_at"] = datetime.now(UTC).isoformat()
        report["lineage"] = event(report)
        directory.mkdir(parents=True, exist_ok=True)
        with (directory / (report["attempt"] + ".json")).open("x") as out:
            json.dump(report, out, indent=2, sort_keys=True)
            out.write("\n")
    return report


def require_quality(client, feature, run_id, directory):
    report = assess(client, feature, run_id, directory)
    if not report["allowed"]:
        failed = [k for k, c in report["checks"].items() if c["counts"] and c["level"] != "WARN"]
        raise ValueError(f"Quality gate {report['attempt']} rejected publication: {failed}")
    return report["attempt"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start")
    parser.add_argument("end")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    client = Trino(user="ml_readiness_observer")
    feature = dict(data_start=args.start, data_end=args.end, source_snapshots=snapshots(client))
    print(require_quality(client, feature, "read-only", args.output))
