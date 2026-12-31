"""Collect final isolated-stack state after all business and dashboard gates pass."""

import json
import subprocess
import sys

from isolated_stack import CLONE, ROOT, SESSION, require_session

require_session()
from pipeline import sql  # noqa: E402 - pipeline reads the session validated above


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


for name in ["sealed_november", "sealed_november_retry", "dashboard_sql_parity", "dashboard_http_acl"]:
    assert json.loads((ROOT / "evidence" / f"{name}.json").read_text())["passed"], name
ids = docker("ps", "-aq", "--filter", "label=com.docker.compose.project=" + SESSION["project"]).split()
containers = json.loads(docker("inspect", *ids))
states = []
for c in containers:
    labels = c["Config"]["Labels"]
    name = labels["com.docker.compose.service"]
    s = c["State"]
    row = {
        "service": name,
        "id": c["Id"],
        "image_id": c["Image"],
        "image_tag": c["Config"]["Image"],
        "status": s["Status"],
        "exit_code": s["ExitCode"],
        "oom_killed": s["OOMKilled"],
        "health": s.get("Health", {}).get("Status"),
        "memory_limit": c["HostConfig"]["Memory"],
        "mounts": [{k: m.get(k) for k in ["Type", "Name", "Source", "Destination"]} for m in c["Mounts"]],
    }
    for m in c["Mounts"]:
        if m["Type"] == "volume":
            assert m["Name"].startswith(SESSION["project"] + "_")
        if m["Type"] == "bind":
            assert m["Source"].startswith(str(CLONE))
    if s["Running"]:
        value = docker("exec", c["Id"], "sh", "-c", "cat /sys/fs/cgroup/memory.peak; cat /sys/fs/cgroup/memory.events")
        lines = value.splitlines()
        row["memory_peak_bytes"] = int(lines[0])
        row["memory_events"] = {k: int(v) for k, v in (line.split() for line in lines[1:])}
        assert row["memory_events"].get("oom_kill", 0) == 0, name
        assert row["health"] == "healthy", name
    else:
        assert s["ExitCode"] == 0, name
    states.append(row)
(ROOT / "evidence/final_containers.json").write_text(json.dumps(states, indent=2) + "\n")
volumes = docker("volume", "ls", "-q", "--filter", "label=com.docker.compose.project=" + SESSION["project"]).split()
(ROOT / "evidence/final_volumes.json").write_text(
    json.dumps(json.loads(docker("volume", "inspect", *volumes)), indent=2) + "\n"
)
runs = json.loads(
    sql(
        "airflow",
        "SELECT json_agg(t) FROM (SELECT dag_id,run_id,state,start_date,end_date FROM dag_run ORDER BY start_date) t;",
    )
)
tasks = json.loads(
    sql(
        "airflow",
        (
            "SELECT json_agg(t) FROM (SELECT dag_id,run_id,task_id,state,try_number,start_date,end_date FROM "
            "task_instance ORDER BY dag_id,run_id,task_id) t;"
        ),
    )
)
assert all(r["state"] == "success" for r in runs)
assert all(t["state"] == "success" and t["try_number"] == 1 for t in tasks)
assert sql("airflow", "SELECT count(*) FROM dag WHERE NOT is_stale AND NOT is_paused;") == "0"
assert sql("airflow", "SELECT slots FROM slot_pool WHERE pool='spark_pool';") == "1"
(ROOT / "evidence/final_airflow.json").write_text(
    json.dumps({"runs": runs, "tasks": tasks, "all_dags_paused": True, "spark_pool_slots": 1}, indent=2) + "\n"
)
sys.path.insert(0, str(CLONE))
from dashboard.trino import Trino  # noqa: E402 - only importable from the validated clone

tr = Trino(url="http://127.0.0.1:" + str(SESSION["ports"]["TRINO_PORT"]), user="p4-quality")
coverage = tr.query(
    "SELECT cast(min(txn_date) AS varchar) first_day,cast(max(txn_date) AS varchar) last_day,count(DISTINCT "
    "txn_date) days FROM lakehouse.gold.rpt_store_daily"
)
assert coverage == [{"first_day": "2026-10-01", "last_day": "2026-11-30", "days": 61}]
(ROOT / "evidence/gold_coverage.json").write_text(json.dumps(coverage, indent=2) + "\n")
source = json.loads((ROOT / "evidence/source_seed_baseline.json").read_text())
after = json.loads((ROOT / "evidence/source_after.json").read_text())
pres = {
    k: source[k] == after[k]
    for k in ["source_totals", "source_daily", "source_flags", "sftp_sha256", "sftp_file_count"]
}
assert all(pres.values())
(ROOT / "evidence/p6_source_preservation.json").write_text(
    json.dumps({"passed": True, "checks": pres}, indent=2) + "\n"
)
assert not subprocess.check_output(["git", "-C", str(CLONE), "status", "--porcelain"], text=True)
print(
    "PASS isolated mounts/volumes, no cgroup OOM kills, all DAG tasks first-attempt success, 61-day coverage "
    "and source preservation"
)
