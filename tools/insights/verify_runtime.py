"""Bounded runtime checks. Optional rollback probe touches only ML activations."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from dashboard.trino import QueryError, Trino
from tools.dashboard_api import open_api
from tools.insights.publish import execute, literal
from tools.insights.readiness import snapshots


def main():
    parser = argparse.ArgumentParser(__doc__)
    parser.add_argument("--rollback-probe", action="store_true")
    parser.add_argument("--readiness", type=Path, default=Path("tools/insights/evidence/i0-complete.json"))
    parser.add_argument("--output", type=Path, default=Path("tools/insights/evidence/completion-runtime.json"))
    args = parser.parse_args()
    q = Trino(user="ml_readiness_observer")
    expected = json.loads(args.readiness.read_text())["source_snapshots"]
    assert snapshots(q) == expected

    def fetch(path):
        with open_api("http://127.0.0.1:8096" + path, timeout=50) as response:
            return dict(status_code=response.status, body=json.load(response))

    def metadata():
        return fetch("/api/insights/metadata")["body"]

    def wait_active(expected):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if metadata()["run_id"] == expected:
                return
            time.sleep(0.25)
        raise AssertionError("Serving active run did not change within cache bound")

    current = metadata()["run_id"]
    assert current and metadata()["status"] == "historical"
    if args.rollback_probe:
        old = q.query("SELECT run_id FROM lakehouse.ml.insight_runs WHERE run_id<>" + literal(current) + " LIMIT 1")[0][
            "run_id"
        ]
        try:
            execute(
                "INSERT INTO lakehouse.ml.insight_activations VALUES (" + literal(old) + ",current_timestamp)", q.url
            )
            wait_active(old)
        finally:
            execute(
                "INSERT INTO lakehouse.ml.insight_activations VALUES (" + literal(current) + ",current_timestamp)",
                q.url,
            )
        wait_active(current)
    result = dict(rollback_and_restore=args.rollback_probe, source_snapshots_unchanged=True, active=metadata())
    previous = json.loads(Path("tools/insights/evidence/i4-runtime.json").read_text())
    for path in [
        "/api/insights/alerts?severity=high",
        "/api/insights/segments",
        "/api/insights/forecasts",
        "/api/insights/heatmap",
        "/api/dashboard/overview?start=2026-11-01&end=2026-11-30",
    ]:
        result[path] = fetch(path)
    path = "/api/dashboard/overview?start=2026-11-01&end=2026-11-30"
    assert result[path]["body"]["summary"] == previous[path]["body"]["summary"]
    result["batch_summary_unchanged"] = True
    for table in [
        "serving.v_insights_runs",
        "serving.v_insights_results",
        "ml.insight_results",
        "silver.fact_payment_txn",
    ]:
        try:
            result[table] = Trino().query("SELECT count(*) n FROM lakehouse." + table)
            assert table.startswith("serving.")
        except QueryError as exc:
            assert str(exc) == "PERMISSION_DENIED" and not table.startswith("serving.")
            result[table] = str(exc)
    args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps({k: v for k, v in result.items() if isinstance(v, bool)}))


if __name__ == "__main__":
    main()
