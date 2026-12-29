"""Finite latency/projection recovery checks on a verified test session."""

import argparse
import datetime as dt
import json
import time
from pathlib import Path

from tools.cdc.realtime import generate, publish, verified
from tools.cdc.sandbox import save
from tools.dashboard_api import open_api

p = argparse.ArgumentParser()
p.add_argument("--session", type=Path, required=True)
a = p.parse_args()
d = verified(a.session)
started = time.monotonic()
result = generate(d, "p10_latency_" + str(time.time_ns()), 2)
created = dt.datetime.fromisoformat(
    d.pg(
        "SELECT min(created_at)::text FROM core.payment_txn WHERE txn_id IN ("
        + ",".join("'" + x + "'" for x in result["ids"])
        + ")"
    )
)
proof = publish(d)
with open_api("http://127.0.0.1:28090/api/dashboard/realtime?window_minutes=15", timeout=10) as response:
    api = json.load(response)
assert api["status"] == "fresh" and api["data"]["transaction_count"] >= 2, api
latency = (dt.datetime.now(dt.UTC) - created).total_seconds()
# The rows must exist in the reconciled Silver snapshot bound to this publication.
assert proof["checkpoint"]["end_offset"] == proof["kafka_end"]
try:
    d.spark(
        "projection-fail-after-commit",
        "tools/cdc/realtime_projection_job.py",
        "/evidence/progress-proof.json",
        "--fail-after-commit",
    )
except RuntimeError:
    assert (d.out / "p10-projection-failure-fired").exists(), "Unexpected Spark failure"
else:
    raise AssertionError("Failpoint did not fire")
d.spark("projection-recover", "tools/cdc/realtime_projection_job.py", "/evidence/progress-proof.json")
with open_api("http://127.0.0.1:28090/api/dashboard/realtime?window_minutes=15", timeout=10) as response:
    after = json.load(response)
assert api["data"] == after["data"]
evidence = {
    "passed": True,
    "probe_ids": result["ids"],
    "source_to_api_seconds": round(latency, 3),
    "scope": "one finite sample; not P95/SLA",
    "api": api,
    "projection_commit_failure_recovered": True,
    "checkpoint_query_id": proof["checkpoint"]["query_id"],
}
save(d.out / "p10-final-checks.json", evidence)
print(json.dumps(evidence))
