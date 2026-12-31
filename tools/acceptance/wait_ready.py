"""Observe only the isolated project's services and require completed initial seed."""

import datetime
import json
import subprocess
import time

from isolated_stack import ROOT, SESSION, require_session

require_session()

project = SESSION["project"]
expected = [
    "postgres",
    "postgres-core",
    "minio",
    "iceberg-rest",
    "oracle",
    "sftp",
    "spark-master",
    "spark-worker",
    "airflow-webserver",
    "airflow-scheduler",
    "airflow-dag-processor",
    "trino",
]
oneshot = ["postgres-accounts", "mc", "catalog-migrate", "catalog-setup"]
oneshot += ["sftp-data-init", "airflow-init", "source-seed"]
deadline = time.monotonic() + 900
while time.monotonic() < deadline:
    ids = subprocess.check_output(
        ["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + project], text=True
    ).split()
    containers = json.loads(subprocess.check_output(["docker", "inspect", *ids], text=True)) if ids else []
    states = {
        c["Config"]["Labels"]["com.docker.compose.service"]: {
            "status": c["State"]["Status"],
            "health": c["State"].get("Health", {}).get("Status"),
            "exit_code": c["State"]["ExitCode"],
            "oom": c["State"]["OOMKilled"],
        }
        for c in containers
    }
    ready = all(states.get(n, {}).get("health") == "healthy" for n in expected) and all(
        states.get(n, {}).get("status") == "exited" and states[n]["exit_code"] == 0 for n in oneshot
    )
    (ROOT / "evidence/readiness.json").write_text(
        json.dumps(
            {
                "observed_at": datetime.datetime.now(datetime.UTC).isoformat(),
                "ready": ready,
                "services": states,
            },
            indent=2,
        )
        + "\n"
    )
    bad = [n for n, s in states.items() if s["oom"] or s["status"] == "exited" and s["exit_code"] != 0]
    if bad:
        raise RuntimeError("Failed initialization services: " + ",".join(bad))
    if ready:
        print("PASS all 11 services healthy; all four initialization/seed services exited 0", flush=True)
        break
    time.sleep(15)
else:
    raise TimeoutError("P6 startup/seed did not become ready in 15 minutes")
