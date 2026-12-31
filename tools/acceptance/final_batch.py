"""Finish a sealed, isolated 61-day batch and run Insights against the same catalog."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from tools.insights.airflow_launcher import session_target


def run(folder):
    folder = folder.resolve(strict=True)
    evidence = folder / "evidence"
    session = json.loads((folder / "session.json").read_text())
    project, endpoints = session_target(folder)
    seal = json.loads((evidence / "sealed_november.json").read_text())
    if (seal["history_start"], seal["as_of"], seal["event_days"]) != ("2026-10-01", "2026-11-30", 61):
        raise ValueError("Unexpected event range")
    root = Path(session["clone"]).resolve(strict=True)
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if revision != session["candidate"]:
        raise ValueError("Batch candidate changed")
    env = dict(os.environ, MP_PROJECT=project, INSIGHTS_P6_SESSION=str(folder), **endpoints)
    env["INSIGHTS_AIRFLOW_IMAGE"] = session["images"]["airflow"]
    subprocess.run(
        ["docker", "exec", "-i", f"{project}-trino-1", "trino", "--user", "p4-quality"],
        input=subprocess.check_output(["git", "show", "HEAD:ddl/trino/dashboard_views.sql"], cwd=root),
        check=True,
    )

    def module(name, *args, target=None):
        result = subprocess.run([sys.executable, "-m", name, *args], env=env, check=True, text=True,
                                stdout=subprocess.PIPE if target else None)
        if target:
            report = json.loads(result.stdout)
            (evidence / target).write_text(json.dumps(report, indent=2) + "\n")
            return report

    daily = module("tools.acceptance.check_daily_totals", target="daily.json")
    module("tools.acceptance.check_dashboard", "--output", evidence / "parity.json")
    if not json.loads((evidence / "parity.json").read_text())["passed"]:
        raise ValueError("Dashboard mismatch")
    module("tools.insights.airflow_launcher")
    trace = module("tools.quality.trace", target="trace.json")
    if not trace["source_matches"] or not trace["quality_attempt"]:
        raise ValueError("Run is not linked to the validated input")
    after = module("tools.acceptance.check_daily_totals", target="after-ml.json")
    if daily["daily_control_sha256"] != after["daily_control_sha256"]:
        raise ValueError("Daily controls changed during publication")
    print("PASS isolated batch, dashboard, Insights and lineage", trace["run_id"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path)
    run(parser.parse_args().session)
