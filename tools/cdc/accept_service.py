"""Verify real periodic cycles, acknowledged pause and resume on the isolated service."""

import argparse
import datetime as dt
import json
import time
from pathlib import Path

from tools.cdc.realtime import verified
from tools.cdc.realtime_service import control, read, status
from tools.cdc.sandbox import save
from tools.dashboard_api import open_api


def wait(d, predicate, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = read(d.out / "periodic-state.json")
        if state["phase"] in ("faulted", "runtime_limit", "stopped"):
            raise RuntimeError(state)
        if predicate(state):
            return state
        time.sleep(2)
    raise RuntimeError("Timed out waiting for periodic service progress; inspect retained logs")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--session", type=Path, required=True)
    a = p.parse_args()
    d = verified(a.session)
    evidence = {}
    passed = False
    try:
        first = wait(d, lambda s: s["next_cycle"] >= 1)
        evidence["first_cycle"] = first
        evidence["paused"] = control(d, "paused")
        before = d.pg("SELECT count(*) FROM core.payment_txn")
        published = first.get("last_published_at")
        paused_cycle = wait(d, lambda s: s.get("last_published_at") != published and s["phase"] == "waiting")
        after = d.pg("SELECT count(*) FROM core.payment_txn")
        assert before == after, "Payments appeared after pause acknowledgement"
        evidence["pause_source_rows_before"] = int(before)
        evidence["pause_source_rows_after"] = int(after)
        evidence["pause_heartbeat"] = paused_cycle["last_published_at"]
        print(
            json.dumps(
                {"pause_verified": True, "source_rows": int(after), "heartbeat": paused_cycle["last_published_at"]}
            ),
            flush=True,
        )
        control(d, "running")
        resumed = wait(
            d, lambda s: s["next_cycle"] > paused_cycle["next_cycle"] and s["job_rows"] > paused_cycle["job_rows"]
        )
        evidence["resumed_cycle"] = resumed
        with open_api("http://127.0.0.1:8092/api/dashboard/realtime?window_minutes=15", timeout=10) as r:
            evidence["api"] = json.load(r)
        assert evidence["api"]["status"] == "fresh", evidence["api"]
        with open_api("http://127.0.0.1:8092/api/dashboard/overview?start=2026-11-01&end=2026-11-30", timeout=60) as r:
            batch = json.load(r)
        assert batch["summary"][0]["revenue"] == "165520930000.00"
        evidence["batch_revenue"] = batch["summary"][0]["revenue"]
        evidence["final_status"] = status(d)
        evidence["passed"] = True
        evidence["checked_at"] = dt.datetime.now(dt.UTC).isoformat()
        save(d.out / "periodic-acceptance.json", evidence)
        passed = True
        print(
            json.dumps(
                {"passed": True, "job_rows": resumed["job_rows"], "evidence": str(d.out / "periodic-acceptance.json")}
            ),
            flush=True,
        )
    finally:
        if not passed:
            control(d, "paused")


if __name__ == "__main__":
    main()
